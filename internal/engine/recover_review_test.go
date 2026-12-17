package engine_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestEngineRecover_ReconcileMissFallsBackToPollWhenReceiptExists(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "reconcile-fallback-poll.db")

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()
	if err := sqlLedger.UpsertAccount(ctx, makeTestAccount("acc-payg", "payg", 1, domain.BucketPaygCash, 25.0)); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	res, err := sqlLedger.AcquireSlot(ctx, "acc-payg", domain.BucketPaygCash, 2.0, 10*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot: %v", err)
	}

	store, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 17, 8, 0, 0, 0, time.UTC)
	if err := store.Save(ctx, engine.Job{
		ID: "job-payg-receipt-fallback",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-payg-1",
			Kind:           domain.MediaImage,
			Prompt:         "fallback to poll when in-memory reconcile misses after restart",
		},
		Phase:           domain.PhaseCommitted,
		Provider:        "payg",
		AccountID:       "acc-payg",
		BucketKind:      domain.BucketPaygCash,
		ReservationID:   res.ID,
		SubmitAttempted: true,
		Receipt: &adapter.UpstreamReceipt{
			Provider:      "payg",
			AccountID:     "acc-payg",
			UpstreamJobID: "task-payg-99",
		},
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("Save job: %v", err)
	}

	adp := newScriptedAdapter("payg")
	adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
		holds, err := sqlLedger.ActivePreDeducted(ctx)
		if err != nil || holds["acc-payg"][domain.BucketPaygCash] != 0 {
			t.Errorf("收到回执的任务必须先登记预扣，再开始对账 %v %v", holds, err)
		}
		return adapter.UpstreamStatus{}, errors.New("payg: in-memory idempotency cache empty after restart")
	}
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		if receipt.AccountID != "acc-payg" || receipt.UpstreamJobID != "task-payg-99" {
			t.Errorf("unexpected Poll receipt: %+v", receipt)
		}
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/task-payg-99.png"},
			CreditCost: 2.0,
		}, nil
	}

	cfg := fastTestConfig()
	cfg.Store = store
	eng := engine.New(sqlLedger, map[string]adapter.ProviderAdapter{"payg": adp}, cfg)
	defer func() { _ = eng.Close(ctx) }()

	if err := eng.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, "job-payg-receipt-fallback")
	if finalJob.Phase != domain.PhaseSucceeded || !slices.Equal(finalJob.MediaURLs, []string{"/v1/media/files/task-payg-99.png"}) {
		t.Fatalf("expected Poll fallback to converge to PhaseSucceeded, got %+v", finalJob)
	}
	calls := adp.callsFor("acc-payg")
	if calls.Submit != 0 || calls.Reconcile != 1 || calls.Poll != 1 {
		t.Fatalf("expected 0 Submit, 1 Reconcile, 1 Poll; got %+v", calls)
	}

	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 23.0 {
		t.Fatalf("expected ActiveSlots=0 Remaining=23.0, got %+v (err=%v)", snaps, err)
	}
}

func TestEngineRecover_EmptyIdempotencyKeyWithAndWithoutReceipt(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "empty-idem.db")

	store, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 17, 8, 30, 0, 0, time.UTC)
	if err := store.Save(ctx, engine.Job{
		ID:              "job-no-idem-with-receipt",
		Spec:            domain.JobSpec{Kind: domain.MediaImage, Prompt: "has receipt"},
		Phase:           domain.PhaseCommitted,
		Provider:        "dreamina",
		AccountID:       "acc-1",
		BucketKind:      domain.BucketDailyFree,
		SubmitAttempted: true,
		Receipt:         &adapter.UpstreamReceipt{Provider: "dreamina", AccountID: "acc-1", UpstreamJobID: "sub-direct-1"},
		CreatedAt:       now,
		UpdatedAt:       now,
	}); err != nil {
		t.Fatalf("Save with receipt: %v", err)
	}
	if err := store.Save(ctx, engine.Job{
		ID:              "job-no-idem-no-receipt",
		Spec:            domain.JobSpec{Kind: domain.MediaImage, Prompt: "no receipt"},
		Phase:           domain.PhasePreparing,
		Provider:        "dreamina",
		AccountID:       "acc-1",
		BucketKind:      domain.BucketDailyFree,
		SubmitAttempted: true,
		CreatedAt:       now.Add(time.Millisecond),
		UpdatedAt:       now.Add(time.Millisecond),
	}); err != nil {
		t.Fatalf("Save without receipt: %v", err)
	}

	cfg := fastTestConfig()
	cfg.Store = store
	led := newMemoryTestLedger(cfg.Clock, makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 50))
	adp := newScriptedAdapter("dreamina")

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
	defer func() { _ = eng.Close(ctx) }()

	if err := eng.Recover(ctx); err != nil {
		t.Fatalf("Recover: %v", err)
	}

	withReceipt := waitTerminalJob(t, eng, "job-no-idem-with-receipt")
	if withReceipt.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected job with receipt to succeed via Poll, got %+v", withReceipt)
	}
	withoutReceipt := waitTerminalJob(t, eng, "job-no-idem-no-receipt")
	if withoutReceipt.Phase != domain.PhaseFailed || withoutReceipt.ErrorCode != "reconcile_missing_idempotency_key" {
		t.Fatalf("expected reconcile_missing_idempotency_key failure, got %+v", withoutReceipt)
	}
	if adp.callsFor("acc-1").Reconcile != 0 || adp.callsFor("acc-1").Submit != 0 {
		t.Fatalf("must not fabricate random idemKey for Reconcile or call Submit: %+v", adp.callsFor("acc-1"))
	}
}

func TestEngineUnhydratedCancelAndConcurrentShutdownSafety(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "unhydrated-cancel.db")

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()
	if err := sqlLedger.UpsertAccount(ctx, makeTestAccount("acc-1", "kling", 1, domain.BucketMonthlySub, 100)); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	res, err := sqlLedger.AcquireSlot(ctx, "acc-1", domain.BucketMonthlySub, 5.0, 10*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot: %v", err)
	}

	store, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	now := time.Date(2026, 12, 17, 9, 0, 0, 0, time.UTC)
	if err := store.Save(ctx, engine.Job{
		ID:            "job-unhydrated-cancel",
		Spec:          domain.JobSpec{IdempotencyKey: "idem-unhydrated", Kind: domain.MediaImage, Prompt: "cancel before recover"},
		Phase:         domain.PhasePreparing,
		Provider:      "kling",
		AccountID:     "acc-1",
		BucketKind:    domain.BucketMonthlySub,
		ReservationID: res.ID,
		CreatedAt:     now,
		UpdatedAt:     now,
	}); err != nil {
		t.Fatalf("Save: %v", err)
	}

	cfg := fastTestConfig()
	cfg.Store = store
	adp := newScriptedAdapter("kling")
	adp.pollFn = func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		<-pollCtx.Done()
		return adapter.UpstreamStatus{}, pollCtx.Err()
	}

	eng := engine.New(sqlLedger, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)

	// Cancel persisted non-terminal job BEFORE Recover runs: must cancel in Store and release active SQLite slot!
	if err := eng.Cancel(ctx, "job-unhydrated-cancel"); err != nil {
		t.Fatalf("Cancel unhydrated job: %v", err)
	}
	canceledJob, err := eng.Get("job-unhydrated-cancel")
	if err != nil || canceledJob.Phase != domain.PhaseCanceled {
		t.Fatalf("expected PhaseCanceled, got job=%+v err=%v", canceledJob, err)
	}
	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 100.0 {
		t.Fatalf("expected unhydrated Cancel to release slot and refund 5.0 -> 100.0, got %+v", snaps)
	}

	// Hammer Submit + Close concurrently: any Submit returning ErrEngineClosed must NEVER leave a phantom job in Store!
	var wg sync.WaitGroup
	var rejectedIdemKeys sync.Map
	gate := make(chan struct{})
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-gate
			key := "idem-race-close-" + string(rune('A'+idx))
			_, sErr := eng.Submit(ctx, domain.JobSpec{
				IdempotencyKey: key,
				Kind:           domain.MediaImage,
				Prompt:         "race submit against close",
			})
			if errors.Is(sErr, engine.ErrEngineClosed) {
				rejectedIdemKeys.Store(key, true)
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-gate
		if cErr := eng.Close(ctx); cErr != nil {
			t.Errorf("eng.Close failed: %v", cErr)
		}
	}()
	close(gate)
	wg.Wait()

	rejectedIdemKeys.Range(func(k, _ any) bool {
		key := k.(string)
		if ghost, gErr := store.GetByIdempotencyKey(ctx, key); !errors.Is(gErr, engine.ErrJobNotFound) {
			t.Fatalf("phantom job persisted after Submit returned ErrEngineClosed for key %q: job=%+v err=%v", key, ghost, gErr)
		}
		return true
	})
}
