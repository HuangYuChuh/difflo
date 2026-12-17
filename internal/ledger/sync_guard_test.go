package ledger

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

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
