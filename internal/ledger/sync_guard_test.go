package ledger

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type quotaLedger interface {
	managedLedger
	SubmittedHoldMarker
	HealthRecorder
	QuotaSnapshot(context.Context) ([]domain.AccountState, map[string]uint64, error)
	UpsertAccountIfEpoch(context.Context, domain.AccountState, uint64) (bool, error)
}

func TestQuotaWindowAndHealthVersion(t *testing.T) {
	t.Parallel()
	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC()
			l := fac.open(t, newFakeClock(now)).(quotaLedger)
			acc := sampleAccount("studio", now.Add(time.Hour))
			acc.Buckets[0].DailyUsed = 3
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatal(err)
			}
			apply := func(change func() error, want bool) {
				t.Helper()
				rows, epochs, err := l.QuotaSnapshot(ctx)
				if err != nil {
					t.Fatal(err)
				}
				if change != nil {
					if err := change(); err != nil {
						t.Fatal(err)
					}
				}
				reset := now.Add(25 * time.Hour)
				rows[0].Buckets = []domain.CreditBucket{{Kind: domain.BucketDailyFree, ResetsAt: &reset}}
				if ok, err := l.UpsertAccountIfEpoch(ctx, rows[0], epochs[acc.ID]); ok != want || err != nil {
					t.Fatalf("应用结果 %t，预期 %t，错误 %v", ok, want, err)
				}
			}
			apply(func() error { return l.RecordOutcome(ctx, acc.ID, false, time.Second) }, false)
			apply(func() error { return l.MarkCooldown(ctx, acc.ID, time.Minute, "busy") }, false)
			apply(nil, true)
			rows, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			got := rows[0]
			b := got.Buckets[0]
			if !got.Health.RequiresProbe || b.DailyUsed != 0 || b.DailySoftLimit != 3 ||
				b.ResetsAt == nil || !b.ResetsAt.Equal(now.Add(25*time.Hour)) {
				t.Fatalf("跨日计数或冷却状态错误 %+v", got)
			}
		})
	}
}

func TestQuotaSyncMixedHoldsAndPartialResults(t *testing.T) {
	t.Parallel()
	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC()
			l := fac.open(t, newFakeClock(now)).(quotaLedger)
			acc := sampleAccount("studio", now.Add(time.Hour))
			acc.MaxConcurrency = 3
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatal(err)
			}
			acquire := func(kind domain.BucketKind, cost float64) Reservation {
				t.Helper()
				r, err := l.AcquireSlot(ctx, acc.ID, kind, cost, time.Hour)
				if err != nil {
					t.Fatal(err)
				}
				return r
			}
			first := acquire(domain.BucketDailyFree, 20)
			video := acquire(domain.BucketDailyFree, 1)
			monthly := acquire(domain.BucketMonthlySub, 25)
			if err := l.MarkReservationSubmitted(ctx, video.ID, 10); err != nil {
				t.Fatal(err)
			}
			// 重启后重新登记不能把回执中的实扣 10 分改回预估 1 分。
			if err := l.MarkReservationSubmitted(ctx, video.ID, 1); err != nil {
				t.Fatal(err)
			}
			rows, epochs, err := l.QuotaSnapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got := rows[0].Buckets[0].Remaining; got != 30 {
				t.Fatalf("预估 1 分、实际 10 分，扣费后可用余额应为 30，实际 %v", got)
			}
			// 上游只返回每日额度，且其他渠道消费后只剩 3 分。
			state := rows[0]
			state.Buckets = []domain.CreditBucket{{Kind: domain.BucketDailyFree, Remaining: 3, KnownExact: true}}
			if ok, err := l.UpsertAccountIfEpoch(ctx, state, epochs[acc.ID]); !ok || err != nil {
				t.Fatalf("同步失败 %t %v", ok, err)
			}
			if err := l.Commit(ctx, video.ID, 10); err != nil {
				t.Fatal(err)
			}
			if err := l.Release(ctx, first.ID); err != nil {
				t.Fatal(err)
			}
			if err := l.Release(ctx, monthly.ID); err != nil {
				t.Fatal(err)
			}
			rows, err = l.Snapshot(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if got := rows[0]; got.ActiveSlots != 0 || len(got.Buckets) != 3 ||
				got.Buckets[0].Remaining != 3 || got.Buckets[1].Remaining != 500 {
				t.Fatalf("混合预扣后余额错误 %+v", got)
			}
			free := acquire(domain.BucketMonthlySub, 10)
			if err := l.MarkReservationSubmitted(ctx, free.ID, 0); err != nil {
				t.Fatal(err)
			}
			if err := l.Commit(ctx, free.ID, 0); err != nil {
				t.Fatal(err)
			}
			rows, err = l.Snapshot(ctx)
			if err != nil || rows[0].Buckets[1].Remaining != 500 {
				t.Fatalf("零积分任务结算失败 %v %v", rows, err)
			}
		})
	}
}

func TestInFlightSubmittedHoldSyncGuardAndEpochTOCTOU(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)
	resetTime := baseTime.Add(16 * time.Hour)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			marker, ok := any(l).(SubmittedHoldMarker)
			if !ok {
				t.Fatalf("%s must implement SubmittedHoldMarker", fac.name)
			}
			condUpserter, ok := any(l).(interface {
				UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error)
			})
			if !ok {
				t.Fatalf("%s must implement UpsertAccountIfEpoch", fac.name)
			}
			holdInspector, ok := any(l).(interface {
				ActivePreDeducted(ctx context.Context) (map[string]map[domain.BucketKind]float64, error)
			})
			if !ok {
				t.Fatalf("%s must implement ActivePreDeducted", fac.name)
			}

			seed := domain.AccountState{
				ID:             "kling-acc-1",
				Provider:       "kling",
				Alias:          "kling-pro",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				Priority:       1,
				MaxConcurrency: 3,
				Capabilities: domain.CapabilitySet{
					MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				},
				Buckets: []domain.CreditBucket{
					{
						Kind:           domain.BucketMonthlySub,
						Remaining:      100,
						KnownExact:     true,
						DailySoftLimit: 25,
						DailyUsed:      4,
						ResetsAt:       &resetTime,
					},
				},
			}
			if err := l.UpsertAccount(ctx, seed); err != nil {
				t.Fatalf("UpsertAccount seed: %v", err)
			}

			ep0, err := marker.AccountMutationEpoch(ctx, "kling-acc-1")
			if err != nil || ep0 == 0 {
				t.Fatalf("AccountMutationEpoch initial = (%d, %v), want >0", ep0, err)
			}

			resVideo, err := l.AcquireSlot(ctx, "kling-acc-1", domain.BucketMonthlySub, 10, 20*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot 10: %v", err)
			}
			ep1, _ := marker.AccountMutationEpoch(ctx, "kling-acc-1")
			if ep1 <= ep0 {
				t.Fatalf("expected epoch to advance after AcquireSlot: %d -> %d", ep0, ep1)
			}

			if err := marker.MarkReservationSubmitted(ctx, resVideo.ID, 10); err != nil {
				t.Fatalf("MarkReservationSubmitted: %v", err)
			}
			ep2, _ := marker.AccountMutationEpoch(ctx, "kling-acc-1")
			if ep2 <= ep1 {
				t.Fatalf("expected epoch to advance after MarkReservationSubmitted: %d -> %d", ep1, ep2)
			}

			// 模拟重启/配置重载利用 ActivePreDeducted 从快照还原上游余额基线。
			snapMid, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot mid-flight: %v", err)
			}
			holdsMid, err := holdInspector.ActivePreDeducted(ctx)
			if err != nil {
				t.Fatalf("ActivePreDeducted: %v", err)
			}
			reconstructed := snapMid[0].Buckets[0].Remaining + holdsMid["kling-acc-1"][domain.BucketMonthlySub]
			if math.Abs(reconstructed-90.0) > 1e-9 {
				t.Fatalf("reconstructed upstream baseline = %v, want 90.0", reconstructed)
			}

			// 模拟在途 SyncQuotas：上游已实扣 10 分返回 90 分，且上游未携带本地路由烧卡元数据。
			liveQuotaWriteback := seed
			liveQuotaWriteback.Buckets = []domain.CreditBucket{
				{
					Kind:       domain.BucketMonthlySub,
					Remaining:  90,
					KnownExact: true,
				},
			}
			applied, err := condUpserter.UpsertAccountIfEpoch(ctx, liveQuotaWriteback, ep2)
			if err != nil || !applied {
				t.Fatalf("UpsertAccountIfEpoch(valid epoch) = (%v, %v), want (true, nil)", applied, err)
			}

			if err := l.Commit(ctx, resVideo.ID, 10); err != nil {
				t.Fatalf("Commit(10): %v", err)
			}

			snapAfterCommit, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot after Commit: %v", err)
			}
			gotBucket := snapAfterCommit[0].Buckets[0]
			if math.Abs(gotBucket.Remaining-90.0) > 1e-9 {
				t.Fatalf("in-flight SyncQuotas caused drift: Remaining = %v, want exact 90.0", gotBucket.Remaining)
			}
			if gotBucket.DailySoftLimit != 25 || gotBucket.DailyUsed != 5 {
				t.Fatalf("bucket burn metadata lost: DailySoftLimit=%d DailyUsed=%d, want 25 and 5", gotBucket.DailySoftLimit, gotBucket.DailyUsed)
			}
			if gotBucket.ResetsAt == nil || !gotBucket.ResetsAt.Equal(resetTime) {
				t.Fatalf("bucket ResetsAt lost: got %v, want %v", gotBucket.ResetsAt, resetTime)
			}

			// 模拟并发 TOCTOU：拉取 Quota 前记录 staleEpoch，随后发生新扣费结算至 80，旧 90 快照写回必须被安全丢弃。
			staleEpoch, err := marker.AccountMutationEpoch(ctx, "kling-acc-1")
			if err != nil {
				t.Fatalf("AccountMutationEpoch before race: %v", err)
			}
			resConcurrent, err := l.AcquireSlot(ctx, "kling-acc-1", domain.BucketMonthlySub, 10, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot concurrent: %v", err)
			}
			if err := l.Commit(ctx, resConcurrent.ID, 10); err != nil {
				t.Fatalf("Commit concurrent: %v", err)
			}

			appliedStale, err := condUpserter.UpsertAccountIfEpoch(ctx, liveQuotaWriteback, staleEpoch)
			if err != nil {
				t.Fatalf("UpsertAccountIfEpoch(stale): %v", err)
			}
			if appliedStale {
				t.Fatal("expected stale epoch quota snapshot to be rejected")
			}

			snapFinal, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot final: %v", err)
			}
			if math.Abs(snapFinal[0].Buckets[0].Remaining-80.0) > 1e-9 {
				t.Fatalf("stale quota snapshot overwrote concurrent commit: Remaining = %v, want 80.0", snapFinal[0].Buckets[0].Remaining)
			}
		})
	}
}
