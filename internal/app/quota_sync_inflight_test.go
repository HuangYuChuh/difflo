package app

import (
	"context"
	"math"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestSyncQuotasInFlightSubmittedVideoZeroDriftMetadataPreservedAndTOCTOUGuard(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dbPath := filepath.Join(t.TempDir(), "inflight-sync.db")
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}

	resetsAt := time.Now().UTC().Add(24 * time.Hour)
	if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
		ID:             "kling-main",
		Provider:       "kling",
		Alias:          "Kling Studio",
		Channel:        domain.ChannelOfficialMCP,
		Enabled:        true,
		Priority:       1,
		MaxConcurrency: 2,
		Capabilities: domain.CapabilitySet{
			MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		},
		Buckets: []domain.CreditBucket{
			{
				Kind:           domain.BucketMonthlySub,
				Remaining:      100.0,
				KnownExact:     true,
				DailySoftLimit: 30,
				DailyUsed:      2,
				ResetsAt:       &resetsAt,
			},
		},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	var (
		mu              sync.Mutex
		upstreamBalance = 100.0
		pollEntered     = make(chan struct{})
		pollOnce        sync.Once
		releasePoll     = make(chan struct{})
		quotaHook       func()
	)

	klingAdp := &quotaControllableAdapter{
		controllableAdapter: controllableAdapter{
			name: "kling",
			prepareFn: func(_ context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
				return adapter.PreparedPayload{Provider: "kling", AccountID: accountID}, nil
			},
			submitFn: func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
				mu.Lock()
				upstreamBalance -= 10.0
				mu.Unlock()
				return adapter.UpstreamReceipt{
					Provider:        "kling",
					AccountID:       prepared.AccountID,
					UpstreamJobID:   "kling-vid-001",
					CreditCost:      10,
					CreditCostKnown: true,
				}, nil
			},
			pollFn: func(pCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
				pollOnce.Do(func() { close(pollEntered) })
				select {
				case <-releasePoll:
					return adapter.UpstreamStatus{
						Phase:           domain.PhaseSucceeded,
						Progress:        100,
						MediaURLs:       []string{"data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="},
						CreditCost:      10.0,
						CreditCostKnown: true,
					}, nil
				case <-pCtx.Done():
					return adapter.UpstreamStatus{}, pCtx.Err()
				}
			},
		},
		quotaFn: func(_ context.Context, accountID string) (adapter.QuotaSnapshot, error) {
			mu.Lock()
			bal := upstreamBalance
			hook := quotaHook
			mu.Unlock()
			if hook != nil {
				hook()
			}
			return adapter.QuotaSnapshot{
				AccountID: accountID,
				Buckets: []domain.CreditBucket{
					{
						Kind:       domain.BucketMonthlySub,
						Remaining:  bal,
						KnownExact: true,
					},
				},
			}, nil
		},
	}

	rt, err := Build(Config{
		Ledger:   sqlLedger,
		Adapters: map[string]adapter.ProviderAdapter{"kling": klingAdp},
		EngineConfig: engine.Config{
			PollInterval:         5 * time.Millisecond,
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	job, err := rt.Engine.Submit(ctx, domain.JobSpec{
		Kind:   domain.MediaVideo,
		Prompt: "cinematic drone shot over neon harbor",
	})
	if err != nil {
		t.Fatalf("Engine.Submit: %v", err)
	}

	select {
	case <-pollEntered:
	case <-ctx.Done():
		t.Fatal("等待任务进入轮询超时", ctx.Err())
	}

	syncRes := rt.SyncQuotas(ctx)
	if len(syncRes) != 1 || syncRes[0].Status != "synced" {
		t.Fatalf("expected SyncQuotas status=synced during in-flight poll, got %+v", syncRes)
	}

	ch, unsub, err := rt.Engine.Subscribe(job.ID)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	close(releasePoll)
	for range ch {
	}
	unsub()

	finalJob, err := rt.Engine.Get(job.ID)
	if err != nil || finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected job PhaseSucceeded, got %+v err=%v", finalJob, err)
	}

	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil || len(snaps) != 1 {
		t.Fatalf("Snapshot: %v", err)
	}
	b := snaps[0].Buckets[0]
	if math.Abs(b.Remaining-90.0) > 1e-9 {
		t.Fatalf("expected exact post-commit Remaining=90.0 without double deduction, got %v", b.Remaining)
	}
	if b.DailySoftLimit != 30 || b.DailyUsed != 3 {
		t.Fatalf("expected preserved DailySoftLimit=30 and DailyUsed=3 (2+1), got soft=%d used=%d", b.DailySoftLimit, b.DailyUsed)
	}
	if b.ResetsAt == nil || !b.ResetsAt.Equal(resetsAt) {
		t.Fatalf("expected preserved ResetsAt=%v, got %v", resetsAt, b.ResetsAt)
	}

	// 验证并发提交期间的旧 Quota 快照被 AccountMutationEpoch 安全丢弃。
	mu.Lock()
	quotaHook = func() {
		resRace, acqErr := sqlLedger.AcquireSlot(ctx, "kling-main", domain.BucketMonthlySub, 10.0, time.Minute)
		if acqErr != nil {
			t.Errorf("concurrent AcquireSlot: %v", acqErr)
			return
		}
		if cErr := sqlLedger.Commit(ctx, resRace.ID, 10.0); cErr != nil {
			t.Errorf("concurrent Commit: %v", cErr)
			return
		}
		mu.Lock()
		upstreamBalance = 80.0
		mu.Unlock()
	}
	mu.Unlock()

	staleRes := rt.SyncQuotas(ctx)
	if len(staleRes) != 1 || staleRes[0].Status != "skipped_stale" {
		t.Fatalf("expected concurrent stale Quota snapshot skipped_stale, got %+v", staleRes)
	}

	snapsAfterRace, err := sqlLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after race: %v", err)
	}
	if math.Abs(snapsAfterRace[0].Buckets[0].Remaining-80.0) > 1e-9 {
		t.Fatalf("stale Quota(90) overwrote concurrent Commit(80): Remaining=%v", snapsAfterRace[0].Buckets[0].Remaining)
	}
}
