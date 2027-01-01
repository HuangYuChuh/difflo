package engine_test

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestEngineRecover_CommittedAndRunningJobsReconcileAndPollWithoutDoubleSubmit(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "difflo.db")

	ledger1, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger(1): %v", err)
	}
	if err := ledger1.UpsertAccount(ctx, makeTestAccount("acc-1", "dreamina", 1, domain.BucketMonthlySub, 100)); err != nil {
		t.Fatalf("UpsertAccount acc-1: %v", err)
	}
	if err := ledger1.UpsertAccount(ctx, makeTestAccount("acc-2", "dreamina", 2, domain.BucketMonthlySub, 100)); err != nil {
		t.Fatalf("UpsertAccount acc-2: %v", err)
	}

	store1, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(1): %v", err)
	}

	adp1 := newScriptedAdapter("dreamina")
	jobACommitted := make(chan struct{})
	jobBRunning := make(chan struct{})
	var jobAOnce, jobBOnce sync.Once

	adp1.pollFn = func(pollCtx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		switch receipt.UpstreamJobID {
		case "up-job-a":
			jobAOnce.Do(func() { close(jobACommitted) })
			<-pollCtx.Done()
			return adapter.UpstreamStatus{}, pollCtx.Err()
		case "up-job-b":
			select {
			case <-jobBRunning:
				<-pollCtx.Done()
				return adapter.UpstreamStatus{}, pollCtx.Err()
			default:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 40}, nil
			}
		default:
			return adapter.UpstreamStatus{}, errors.New("unexpected upstream job id")
		}
	}

	var submitSeq atomic.Int32
	adp1.submitFn = func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		if submitSeq.Add(1) == 1 {
			return adapter.UpstreamReceipt{
				Provider:      "dreamina",
				AccountID:     prepared.AccountID,
				UpstreamJobID: "up-job-a",
			}, nil
		}
		return adapter.UpstreamReceipt{
			Provider:      "dreamina",
			AccountID:     prepared.AccountID,
			UpstreamJobID: "up-job-b",
		}, nil
	}

	cfg1 := fastTestConfig()
	cfg1.Store = store1
	cfg1.PollInterval = 2 * time.Millisecond
	cfg1.PollTimeout = 5 * time.Second
	cfg1.DefaultEstimatedCost = 5.0

	eng1 := engine.New(ledger1, map[string]adapter.ProviderAdapter{"dreamina": adp1}, cfg1)

	jobA, err := eng1.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-recover-committed",
		Kind:           domain.MediaImage,
		Prompt:         "committed crash recovery",
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit jobA: %v", err)
	}
	<-jobACommitted

	jobB, err := eng1.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-recover-running",
		Kind:           domain.MediaVideo,
		Prompt:         "running crash recovery with poll continuation",
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit jobB: %v", err)
	}

	subB1, unsubB1, err := eng1.Subscribe(jobB.ID)
	if err != nil {
		t.Fatalf("Subscribe jobB on eng1: %v", err)
	}
	for ev := range subB1 {
		if ev.Phase == domain.PhaseRunning && ev.Progress == 40 {
			jobBOnce.Do(func() { close(jobBRunning) })
			break
		}
	}
	unsubB1()

	if adp1.totalSubmits() != 2 {
		t.Fatalf("expected 2 initial submits in eng1, got %d", adp1.totalSubmits())
	}

	// Simulate process stop: shutdown eng1, close store1 and ledger1.
	if err := eng1.Close(ctx); err != nil {
		t.Fatalf("eng1.Close: %v", err)
	}
	if err := store1.Close(); err != nil {
		t.Fatalf("store1.Close: %v", err)
	}
	if err := ledger1.Close(); err != nil {
		t.Fatalf("ledger1.Close: %v", err)
	}

	// Reopen SQLite ledger + store in a fresh Engine instance.
	ledger2, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger(2): %v", err)
	}
	defer func() { _ = ledger2.Close() }()

	store2, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(2): %v", err)
	}
	defer func() { _ = store2.Close() }()

	persistedNonTerm, err := store2.ListNonTerminal(ctx)
	if err != nil {
		t.Fatalf("store2.ListNonTerminal: %v", err)
	}
	if len(persistedNonTerm) != 2 {
		t.Fatalf("expected 2 non-terminal jobs persisted across shutdown, got %d: %+v", len(persistedNonTerm), persistedNonTerm)
	}

	adp2 := newScriptedAdapter("dreamina")
	adp2.reconcileFn = func(_ context.Context, accountID string, idemKey string) (adapter.UpstreamStatus, error) {
		if accountID != "acc-1" {
			t.Errorf("Reconcile called on wrong account %q, want acc-1", accountID)
		}
		switch idemKey {
		case "idem-recover-committed":
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://upstream.example/job-a.png"},
				CreditCost: 6.0,
			}, nil
		case "idem-recover-running":
			// Still in progress upstream; Engine must hand off to Poll using persisted Receipt!
			return adapter.UpstreamStatus{
				Phase:    domain.PhaseRunning,
				Progress: 75,
			}, nil
		default:
			return adapter.UpstreamStatus{}, errors.New("unexpected idempotency key: " + idemKey)
		}
	}

	var pollBCount atomic.Int32
	adp2.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		if receipt.AccountID != "acc-1" || receipt.UpstreamJobID != "up-job-b" {
			t.Errorf("Poll after Reconcile got unexpected receipt: %+v", receipt)
		}
		if pollBCount.Add(1) == 1 {
			return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 90}, nil
		}
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"https://upstream.example/job-b.mp4"},
			CreditCost: 9.0,
		}, nil
	}

	cfg2 := fastTestConfig()
	cfg2.Store = store2
	cfg2.PollInterval = 2 * time.Millisecond
	cfg2.DefaultEstimatedCost = 5.0
	cfg2.MediaPersister = func(_ context.Context, _ domain.MediaKind, urls []string) ([]string, error) {
		out := make([]string, len(urls))
		for i, u := range urls {
			out[i] = "/v1/media/assets/persisted-" + filepath.Base(u)
		}
		return out, nil
	}

	eng2 := engine.New(ledger2, map[string]adapter.ProviderAdapter{"dreamina": adp2}, cfg2)
	defer func() { _ = eng2.Close(ctx) }()

	if err := eng2.Recover(ctx); err != nil {
		t.Fatalf("eng2.Recover(1): %v", err)
	}
	// Idempotent second Recover call must not duplicate execution.
	if err := eng2.Recover(ctx); err != nil {
		t.Fatalf("eng2.Recover(2): %v", err)
	}

	finalA := waitTerminalJob(t, eng2, jobA.ID)
	finalB := waitTerminalJob(t, eng2, jobB.ID)

	if finalA.Phase != domain.PhaseSucceeded || finalA.AccountID != "acc-1" || finalA.CreditCost != 6.0 {
		t.Fatalf("unexpected finalA: %+v", finalA)
	}
	if !slices.Equal(finalA.MediaURLs, []string{"/v1/media/assets/persisted-job-a.png"}) {
		t.Fatalf("MediaPersister not applied to recovered jobA: %+v", finalA.MediaURLs)
	}

	if finalB.Phase != domain.PhaseSucceeded || finalB.AccountID != "acc-1" || finalB.CreditCost != 9.0 {
		t.Fatalf("unexpected finalB: %+v", finalB)
	}
	if !slices.Equal(finalB.MediaURLs, []string{"/v1/media/assets/persisted-job-b.mp4"}) {
		t.Fatalf("MediaPersister not applied to recovered jobB: %+v", finalB.MediaURLs)
	}

	// Strict zero-double-deduction assertions: 0 Submit and 0 Prepare in eng2, 0 calls to acc-2!
	if adp2.totalSubmits() != 0 {
		t.Fatalf("eng2 must perform 0 Submit calls on recovery, got %d", adp2.totalSubmits())
	}
	acc1Calls := adp2.callsFor("acc-1")
	if acc1Calls.Prepare != 0 || acc1Calls.Submit != 0 || acc1Calls.Reconcile != 2 || acc1Calls.Poll < 2 {
		t.Fatalf("unexpected acc-1 recovery calls: %+v", acc1Calls)
	}
	if adp2.callsFor("acc-2") != (accountCallCounts{}) {
		t.Fatalf("acc-2 must never be touched during committed recovery: %+v", adp2.callsFor("acc-2"))
	}

	// Verify SQLiteLedger settled exact credits (100 - 6 - 9 = 85) and released all active slots.
	snaps, err := ledger2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger2.Snapshot: %v", err)
	}
	if snaps[0].ID != "acc-1" || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 85.0 || snaps[0].Buckets[0].DailyUsed != 2 {
		t.Fatalf("unexpected acc-1 ledger state after recovery settlement: %+v", snaps[0])
	}
	if snaps[1].ID != "acc-2" || snaps[1].ActiveSlots != 0 || snaps[1].Buckets[0].Remaining != 100.0 {
		t.Fatalf("unexpected acc-2 ledger state: %+v", snaps[1])
	}

	// Wait for recovered job runners to finish persisting terminal states before inspecting SQLiteJobStore.
	if err := eng2.Close(ctx); err != nil {
		t.Fatalf("eng2.Close: %v", err)
	}

	// Verify terminal states were durably persisted to SQLiteJobStore.
	remNonTerm, err := store2.ListNonTerminal(ctx)
	if err != nil || len(remNonTerm) != 0 {
		t.Fatalf("expected 0 non-terminal jobs remaining in SQLiteJobStore, got len=%d err=%v", len(remNonTerm), err)
	}
}

type freezeAfterPreSubmitStore struct {
	engine.JobStore
	mu             sync.Mutex
	frozen         bool
	sawPreSubmitCh chan engine.Job
	once           sync.Once
}

func (f *freezeAfterPreSubmitStore) Save(ctx context.Context, job engine.Job) error {
	f.mu.Lock()
	if f.frozen {
		f.mu.Unlock()
		return errors.New("simulated process crash power cut")
	}
	if job.SubmitAttempted && job.Receipt == nil {
		err := f.JobStore.Save(ctx, job)
		f.frozen = true
		f.mu.Unlock()
		if err == nil {
			f.once.Do(func() {
				f.sawPreSubmitCh <- job
				close(f.sawPreSubmitCh)
			})
		}
		return err
	}
	f.mu.Unlock()
	return f.JobStore.Save(ctx, job)
}

func TestEngineRecover_UncertainSubmitAttemptedWithoutReceiptReconcilesAndToleratesExpiredLease(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "uncertain-crash.db")

	baseTime := time.Date(2026, 12, 17, 6, 0, 0, 0, time.UTC)
	var clockMu sync.Mutex
	curTime := baseTime
	clockFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		curTime = curTime.Add(time.Millisecond)
		return curTime
	}

	ledger1, err := ledger.NewSQLiteLedger(dbPath, ledger.WithClock(clockFn))
	if err != nil {
		t.Fatalf("NewSQLiteLedger(1): %v", err)
	}
	if err := ledger1.UpsertAccount(ctx, makeTestAccount("acc-1", "libtv", 1, domain.BucketDailyFree, 80)); err != nil {
		t.Fatalf("UpsertAccount acc-1: %v", err)
	}
	if err := ledger1.UpsertAccount(ctx, makeTestAccount("acc-2", "libtv", 2, domain.BucketDailyFree, 80)); err != nil {
		t.Fatalf("UpsertAccount acc-2: %v", err)
	}

	rawStore1, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(1): %v", err)
	}
	crashStore := &freezeAfterPreSubmitStore{
		JobStore:       rawStore1,
		sawPreSubmitCh: make(chan engine.Job, 1),
	}

	adp1 := newScriptedAdapter("libtv")
	adp1.submitFn = func(submitCtx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		// Verify SubmitAttempted == true was already durably flushed to SQLite BEFORE adapter.Submit runs!
		onDisk, gErr := rawStore1.GetByIdempotencyKey(ctx, "idem-uncertain-submit")
		if gErr != nil {
			t.Errorf("expected job persisted before Submit, got err: %v", gErr)
		} else if !onDisk.SubmitAttempted || onDisk.Receipt != nil || onDisk.AccountID != "acc-1" || onDisk.ReservationID == "" {
			t.Errorf("expected SubmitAttempted=true, Receipt=nil, AccountID=acc-1, ReservationID!='' before Submit; got %+v", onDisk)
		}
		<-submitCtx.Done()
		return adapter.UpstreamReceipt{}, submitCtx.Err()
	}

	cfg1 := fastTestConfig()
	cfg1.Clock = clockFn
	cfg1.Store = crashStore
	cfg1.SubmitTimeout = 5 * time.Second

	eng1 := engine.New(ledger1, map[string]adapter.ProviderAdapter{"libtv": adp1}, cfg1)

	submitted, err := eng1.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-uncertain-submit",
		Kind:           domain.MediaImage,
		Prompt:         "crash mid submit before receipt",
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	preSubmitSnap := <-crashStore.sawPreSubmitCh
	if !preSubmitSnap.SubmitAttempted || preSubmitSnap.Receipt != nil {
		t.Fatalf("unexpected pre-submit checkpoint: %+v", preSubmitSnap)
	}

	_ = eng1.Close(ctx)
	_ = rawStore1.Close()

	// Simulate long downtime during which lease expired and was reclaimed (or missing in a fresh ledger).
	clockMu.Lock()
	curTime = curTime.Add(2 * time.Hour)
	reclaimNow := curTime
	clockMu.Unlock()
	reclaimed, err := ledger1.ReclaimExpired(ctx, reclaimNow)
	if err != nil || reclaimed != 1 {
		t.Fatalf("ReclaimExpired = (%d, %v), want (1, nil)", reclaimed, err)
	}
	_ = ledger1.Close()

	// Also test with a fresh MemoryLedger where ReservationID does not exist at all (ErrReservationNotFound)!
	freshLedger := newMemoryTestLedger(
		clockFn,
		makeTestAccount("acc-1", "libtv", 1, domain.BucketDailyFree, 80),
		makeTestAccount("acc-2", "libtv", 2, domain.BucketDailyFree, 80),
	)

	store2, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(2): %v", err)
	}
	defer func() { _ = store2.Close() }()

	diskJob, err := store2.Get(ctx, submitted.ID)
	if err != nil {
		t.Fatalf("store2.Get: %v", err)
	}
	if !diskJob.SubmitAttempted || diskJob.Receipt != nil || diskJob.Phase != domain.PhasePreparing {
		t.Fatalf("expected persisted preparing job with SubmitAttempted=true and Receipt=nil, got %+v", diskJob)
	}

	adp2 := newScriptedAdapter("libtv")
	var recTicks atomic.Int32
	adp2.reconcileFn = func(_ context.Context, accountID string, idemKey string) (adapter.UpstreamStatus, error) {
		if accountID != "acc-1" || idemKey != "idem-uncertain-submit" {
			t.Errorf("unexpected Reconcile(%q, %q)", accountID, idemKey)
		}
		if recTicks.Add(1) == 1 {
			return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 50}, nil
		}
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/uncertain-recovered.png"},
			CreditCost: 10.0,
		}, nil
	}

	cfg2 := fastTestConfig()
	cfg2.Clock = clockFn
	cfg2.Store = store2
	cfg2.PollInterval = 2 * time.Millisecond

	eng2 := engine.New(freshLedger, map[string]adapter.ProviderAdapter{"libtv": adp2}, cfg2)
	defer func() { _ = eng2.Close(ctx) }()

	if err := eng2.Recover(ctx); err != nil {
		t.Fatalf("eng2.Recover: %v", err)
	}

	finalJob := waitTerminalJob(t, eng2, submitted.ID)
	if finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected PhaseSucceeded despite missing reservation in fresh ledger, got %s (%s: %s)",
			finalJob.Phase, finalJob.ErrorCode, finalJob.ErrorText)
	}
	if !slices.Equal(finalJob.MediaURLs, []string{"/v1/media/files/uncertain-recovered.png"}) {
		t.Fatalf("unexpected MediaURLs: %+v", finalJob.MediaURLs)
	}
	if adp2.totalSubmits() != 0 || adp2.callsFor("acc-1").Prepare != 0 {
		t.Fatalf("must never Prepare or Submit on uncertain pre-receipt recovery: acc1=%+v", adp2.callsFor("acc-1"))
	}
	if adp2.callsFor("acc-2") != (accountCallCounts{}) {
		t.Fatalf("acc-2 must remain untouched: %+v", adp2.callsFor("acc-2"))
	}
}

func TestEngineRecover_IdempotencyDedupAndHistoricalLookupAfterRestart(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "idem-history.db")

	store1, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(1): %v", err)
	}

	cfg1 := fastTestConfig()
	cfg1.Store = store1
	led1 := newMemoryTestLedger(cfg1.Clock, makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 100))

	adp1 := newScriptedAdapter("kling")
	inFlightEntered := make(chan struct{})
	var inFlightOnce sync.Once
	adp1.pollFn = func(pollCtx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		if receipt.UpstreamJobID == "up-acc-1-2" {
			inFlightOnce.Do(func() { close(inFlightEntered) })
			<-pollCtx.Done()
			return adapter.UpstreamStatus{}, pollCtx.Err()
		}
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/historical-done.png"},
			CreditCost: 4.0,
		}, nil
	}

	eng1 := engine.New(led1, map[string]adapter.ProviderAdapter{"kling": adp1}, cfg1)

	doneJob, err := eng1.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-historical-done",
		Kind:           domain.MediaImage,
		Prompt:         "historical completed job",
	})
	if err != nil {
		t.Fatalf("Submit doneJob: %v", err)
	}
	waitTerminalJob(t, eng1, doneJob.ID)

	inFlightJob, err := eng1.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-inflight-dedup",
		Kind:           domain.MediaImage,
		Prompt:         "inflight job across restart",
	})
	if err != nil {
		t.Fatalf("Submit inFlightJob: %v", err)
	}
	<-inFlightEntered

	_ = eng1.Close(ctx)
	_ = store1.Close()

	// Restart in new Engine instance mounting same SQLite file.
	store2, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(2): %v", err)
	}
	defer func() { _ = store2.Close() }()

	cfg2 := fastTestConfig()
	cfg2.Store = store2
	led2 := newMemoryTestLedger(cfg2.Clock, makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 100))

	releaseReconcile := make(chan struct{})
	adp2 := newScriptedAdapter("kling")
	adp2.reconcileFn = func(recCtx context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
		select {
		case <-releaseReconcile:
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/inflight-recovered.png"},
				CreditCost: 4.0,
			}, nil
		case <-recCtx.Done():
			return adapter.UpstreamStatus{}, recCtx.Err()
		}
	}

	eng2 := engine.New(led2, map[string]adapter.ProviderAdapter{"kling": adp2}, cfg2)
	defer func() { _ = eng2.Close(ctx) }()

	// Even before Recover, historical Get and completed IdempotencyKey Submit work via Store fallback!
	gotHist, err := eng2.Get(doneJob.ID)
	if err != nil {
		t.Fatalf("eng2.Get(doneJob.ID): %v", err)
	}
	if gotHist.ID != doneJob.ID || gotHist.Phase != domain.PhaseSucceeded || len(gotHist.MediaURLs) != 1 {
		t.Fatalf("unexpected historical job from eng2.Get: %+v", gotHist)
	}

	// Historical terminal job Subscribe replays terminal event and closes channel; Cancel returns ErrJobAlreadyTerminal.
	histCh, histUnsub, err := eng2.Subscribe(doneJob.ID)
	if err != nil {
		t.Fatalf("eng2.Subscribe(doneJob.ID): %v", err)
	}
	defer histUnsub()
	var histEvents []engine.Event
	for ev := range histCh {
		histEvents = append(histEvents, ev)
	}
	if len(histEvents) != 1 || histEvents[0].Phase != domain.PhaseSucceeded {
		t.Fatalf("unexpected historical Subscribe replay: %+v", histEvents)
	}
	if err := eng2.Cancel(ctx, doneJob.ID); !errors.Is(err, engine.ErrJobAlreadyTerminal) {
		t.Fatalf("Cancel on historical terminal job err = %v, want ErrJobAlreadyTerminal", err)
	}

	dedupDone, err := eng2.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-historical-done",
		Kind:           domain.MediaImage,
		Prompt:         "duplicate submit after restart",
	})
	if err != nil {
		t.Fatalf("duplicate Submit(idem-historical-done): %v", err)
	}
	if dedupDone.ID != doneJob.ID || dedupDone.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected original completed job snapshot, got %+v", dedupDone)
	}

	// Now run Recover and submit duplicate IdempotencyKey for the recovering in-flight job.
	if err := eng2.Recover(ctx); err != nil {
		t.Fatalf("eng2.Recover: %v", err)
	}

	dedupInFlight, err := eng2.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-inflight-dedup",
		Kind:           domain.MediaImage,
		Prompt:         "duplicate submit while recovering",
	})
	if err != nil {
		t.Fatalf("duplicate Submit(idem-inflight-dedup): %v", err)
	}
	if dedupInFlight.ID != inFlightJob.ID {
		t.Fatalf("expected original inFlightJob ID %q, got %q", inFlightJob.ID, dedupInFlight.ID)
	}

	close(releaseReconcile)
	finalRecovered := waitTerminalJob(t, eng2, inFlightJob.ID)
	if finalRecovered.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected PhaseSucceeded for recovered inFlightJob, got %+v", finalRecovered)
	}
	if adp2.totalSubmits() != 0 || adp2.callsFor("acc-1").Prepare != 0 {
		t.Fatalf("duplicate Submits after restart must trigger 0 upstream Prepare/Submit, got %+v", adp2.callsFor("acc-1"))
	}
}

func TestEngineRecover_UnsubmittedQueuedAndPreparingReleasesSlotAndRerunsPhase1(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "unsubmitted-crash.db")

	ledger1, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger(1): %v", err)
	}
	singleSlotAcc := makeTestAccount("acc-single", "dreamina", 1, domain.BucketDailyFree, 50)
	singleSlotAcc.MaxConcurrency = 1
	if err := ledger1.UpsertAccount(ctx, singleSlotAcc); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	// Simulate an unclean SIGKILL crash during PhasePreparing AFTER AcquireSlot succeeded (ActiveSlots=1, Remaining=40),
	// plus a second job still in PhaseQueued waiting for the slot, neither having set SubmitAttempted!
	leakedRes, err := ledger1.AcquireSlot(ctx, "acc-single", domain.BucketDailyFree, 10, 10*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot leakedRes: %v", err)
	}

	store1, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(1): %v", err)
	}
	now := time.Date(2026, 12, 17, 7, 0, 0, 0, time.UTC)

	preparingJob := engine.Job{
		ID: "job-crashed-preparing",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-crashed-preparing",
			Kind:           domain.MediaImage,
			Prompt:         "crashed during asset upload in prepare",
		},
		Phase:           domain.PhasePreparing,
		Provider:        "dreamina",
		AccountID:       "acc-single",
		BucketKind:      domain.BucketDailyFree,
		ReservationID:   leakedRes.ID,
		SubmitAttempted: false,
		Attempts: []engine.Attempt{
			{
				Provider:      "dreamina",
				AccountID:     "acc-single",
				BucketKind:    domain.BucketDailyFree,
				ReservationID: leakedRes.ID,
				Stage:         "prepare",
				StartedAt:     now,
			},
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	queuedJob := engine.Job{
		ID: "job-crashed-queued",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-crashed-queued",
			Kind:           domain.MediaImage,
			Prompt:         "crashed right after Submit queued",
		},
		Phase:           domain.PhaseQueued,
		SubmitAttempted: false,
		CreatedAt:       now.Add(time.Millisecond),
		UpdatedAt:       now.Add(time.Millisecond),
	}
	if err := store1.Save(ctx, preparingJob); err != nil {
		t.Fatalf("Save preparingJob: %v", err)
	}
	if err := store1.Save(ctx, queuedJob); err != nil {
		t.Fatalf("Save queuedJob: %v", err)
	}
	_ = store1.Close()
	_ = ledger1.Close()

	// Reopen SQLite ledger + store in new process.
	// Note: acc-single has MaxConcurrency=1 and ActiveSlots=1 in SQLite right now!
	// If Recover did not release leakedRes.ID first, Phase 1 AcquireSlot would fail with slot_acquire_failed!
	ledger2, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger(2): %v", err)
	}
	defer func() { _ = ledger2.Close() }()

	store2, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore(2): %v", err)
	}
	defer func() { _ = store2.Close() }()

	// Serialize adapter calls slightly via channel gate only when needed? No! MaxConcurrency=1 means
	// if both jobs run simultaneously, one could hit concurrency full while the other holds the 1 slot.
	// Raise MaxConcurrency to 2 only if testing parallel, OR keep MaxConcurrency=1 for preparingJob first?
	// Wait: let's check! With MaxConcurrency=1, router.Plan filters out accounts where ActiveSlots >= MaxConcurrency!
	// Let's verify how preparingJob alone proves MaxConcurrency=1 slot release, and test queuedJob in its own sub-check or with MaxConcurrency=2!
	// Wait: let's check! If MaxConcurrency=1 and TWO jobs run concurrently, job 2's router.Plan while job 1 holds the 1 slot sees ActiveSlots=1 == MaxConcurrency=1 (`no_eligible_account`).
	// Keeping MaxConcurrency=2 while pre-occupying BOTH slots (or 1 leaked slot + 2 recovered jobs!) tests BOTH:
	// - If leakedRes was NOT released before Recover launched the 2 jobs, ActiveSlots would be 1 + 2 = 3 > MaxConcurrency(2), so one of the 2 jobs would FAIL!
	// - Because Recover synchronously releases leakedRes FIRST (ActiveSlots: 1 -> 0, Remaining: 40 -> 50), BOTH jobs acquire a slot (2/2), complete Phase 1 -> Submit -> Poll -> Succeeded, and settle to ActiveSlots=0, Remaining=30!
	twoSlotAcc := singleSlotAcc
	twoSlotAcc.MaxConcurrency = 2
	twoSlotAcc.Buckets[0].Remaining = 50 // pre-hold gross baseline; UpsertAccount subtracts active leakedRes(10) -> 40!
	if err := ledger2.UpsertAccount(ctx, twoSlotAcc); err != nil {
		t.Fatalf("UpsertAccount(2): %v", err)
	}
	snapBefore, err := ledger2.Snapshot(ctx)
	if err != nil || snapBefore[0].ActiveSlots != 1 || snapBefore[0].Buckets[0].Remaining != 40 {
		t.Fatalf("expected 1 leaked active slot and remaining=40 before Recover, got %+v (err=%v)", snapBefore, err)
	}

	adp2 := newScriptedAdapter("dreamina")
	adp2.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
			CreditCost: 10.0,
		}, nil
	}

	cfg2 := fastTestConfig()
	cfg2.Store = store2
	cfg2.DefaultEstimatedCost = 10.0

	eng2 := engine.New(ledger2, map[string]adapter.ProviderAdapter{"dreamina": adp2}, cfg2)
	defer func() { _ = eng2.Close(ctx) }()

	if err := eng2.Recover(ctx); err != nil {
		t.Fatalf("eng2.Recover: %v", err)
	}

	finalPrep := waitTerminalJob(t, eng2, preparingJob.ID)
	finalQueued := waitTerminalJob(t, eng2, queuedJob.ID)

	if finalPrep.Phase != domain.PhaseSucceeded {
		t.Fatalf("preparingJob failed to recover through Phase 1: %+v", finalPrep)
	}
	if finalQueued.Phase != domain.PhaseSucceeded {
		t.Fatalf("queuedJob failed to recover through Phase 1: %+v", finalQueued)
	}

	calls := adp2.callsFor("acc-single")
	if calls.Prepare != 2 || calls.Submit != 2 || calls.Reconcile != 0 {
		t.Fatalf("expected 2 Prepare, 2 Submit, 0 Reconcile for unsubmitted jobs, got %+v", calls)
	}

	snapAfter, err := ledger2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger2.Snapshot after: %v", err)
	}
	// Initial 50, leakedRes refunded (+10 back to 50), then 2 jobs committed at 10 each -> 30 remaining, 0 active slots!
	if snapAfter[0].ActiveSlots != 0 || snapAfter[0].Buckets[0].Remaining != 30.0 || snapAfter[0].Buckets[0].DailyUsed != 2 {
		t.Fatalf("expected ActiveSlots=0, Remaining=30.0, DailyUsed=2; got %+v", snapAfter[0])
	}
}
