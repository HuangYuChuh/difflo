package engine_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

func fastTestConfig() engine.Config {
	baseTime := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	var tick atomic.Int64
	return engine.Config{
		LeaseTTL:             2 * time.Minute,
		PollInterval:         2 * time.Millisecond,
		PollTimeout:          200 * time.Millisecond,
		SubmitTimeout:        200 * time.Millisecond,
		ReconcileTimeout:     200 * time.Millisecond,
		PrepareCooldown:      45 * time.Second,
		SettleTimeout:        time.Second,
		DefaultEstimatedCost: 10.0,
		SubscriberBufferSize: 32,
		Clock: func() time.Time {
			return baseTime.Add(time.Duration(tick.Add(1)) * time.Millisecond)
		},
	}
}

func makeTestAccount(id, provider string, priority int, kind domain.BucketKind, remaining float64) domain.AccountState {
	return domain.AccountState{
		ID:             id,
		Provider:       provider,
		Channel:        domain.ChannelOfficialMCP,
		Enabled:        true,
		Priority:       priority,
		MaxConcurrency: 2,
		Capabilities: domain.CapabilitySet{
			MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		},
		Buckets: []domain.CreditBucket{
			{
				Kind:       kind,
				Remaining:  remaining,
				KnownExact: true,
			},
		},
	}
}

func waitTerminalJob(t *testing.T, eng *engine.Engine, jobID string) engine.Job {
	t.Helper()
	ch, unsub, err := eng.Subscribe(jobID)
	if err != nil {
		t.Fatalf("Subscribe(%s) failed: %v", jobID, err)
	}
	defer unsub()

	timeout := time.NewTimer(3 * time.Second)
	defer timeout.Stop()

	for {
		select {
		case _, ok := <-ch:
			if !ok {
				job, err := eng.Get(jobID)
				if err != nil {
					t.Fatalf("Get(%s) failed: %v", jobID, err)
				}
				return job
			}
		case <-timeout.C:
			job, _ := eng.Get(jobID)
			t.Fatalf("timed out waiting for job %s to reach terminal phase (current=%s)", jobID, job.Phase)
		}
	}
}

// 场景 1：Prepare 失败释放槽位、触发冷却（含敏感 Bearer 脱敏）并自动故障转移到下一候选账号，最终成功且扣费准确。
func TestPrepareFailoverReleasesSlotMarksCooldownAndCommitsExactCost(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-primary", "kling", 1, domain.BucketDailyFree, 100),
		makeTestAccount("acc-backup", "kling", 2, domain.BucketMonthlySub, 100),
	)

	adp := newScriptedAdapter("kling")
	adp.prepareFn = func(_ context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
		if accountID == "acc-primary" {
			return adapter.PreparedPayload{}, errors.New("asset upload 503 (Authorization: Bearer secret-live-token-123)")
		}
		return adapter.PreparedPayload{
			Provider:  "kling",
			AccountID: accountID,
			Params:    map[string]any{"prompt": spec.Prompt},
		}, nil
	}
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/backup-win.png"},
			CreditCost: 15.5,
		}, nil
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() {
		if err := eng.Close(context.Background()); err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	}()

	submitted, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:      domain.MediaImage,
		Prompt:    "sunrise over Victoria Harbour",
		RouteMode: domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, submitted.ID)
	if finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("want PhaseSucceeded, got %s (err=%s: %s)", finalJob.Phase, finalJob.ErrorCode, finalJob.ErrorText)
	}
	if finalJob.AccountID != "acc-backup" {
		t.Fatalf("want failover to acc-backup, got %s", finalJob.AccountID)
	}
	if finalJob.CreditCost != 15.5 {
		t.Fatalf("want CreditCost=15.5, got %v", finalJob.CreditCost)
	}
	if len(finalJob.MediaURLs) != 1 || finalJob.MediaURLs[0] != "/v1/media/files/backup-win.png" {
		t.Fatalf("unexpected MediaURLs: %+v", finalJob.MediaURLs)
	}
	if len(finalJob.Attempts) != 2 {
		t.Fatalf("want 2 attempts recorded, got %d: %+v", len(finalJob.Attempts), finalJob.Attempts)
	}
	if strings.Contains(finalJob.Attempts[0].Error, "secret-live-token-123") {
		t.Fatalf("raw bearer token leaked into attempt error: %s", finalJob.Attempts[0].Error)
	}

	primaryCalls := adp.callsFor("acc-primary")
	if primaryCalls.Prepare != 1 || primaryCalls.Submit != 0 {
		t.Fatalf("primary account unexpected calls: %+v", primaryCalls)
	}
	backupCalls := adp.callsFor("acc-backup")
	if backupCalls.Prepare != 1 || backupCalls.Submit != 1 || backupCalls.Poll != 1 {
		t.Fatalf("backup account unexpected calls: %+v", backupCalls)
	}

	cooldowns := led.cooldownHistory()
	if len(cooldowns) != 1 || cooldowns[0].AccountID != "acc-primary" || cooldowns[0].Duration != cfg.PrepareCooldown {
		t.Fatalf("expected cooldown on acc-primary for %v, got %+v", cfg.PrepareCooldown, cooldowns)
	}
	if strings.Contains(cooldowns[0].Reason, "secret-live-token-123") {
		t.Fatalf("raw bearer token leaked into cooldown reason: %s", cooldowns[0].Reason)
	}

	if got := led.accountRemaining("acc-primary", domain.BucketDailyFree); got != 100 {
		t.Fatalf("acc-primary credits were not refunded on Release: want 100, got %v", got)
	}
	if got := led.accountRemaining("acc-backup", domain.BucketMonthlySub); got != 84.5 {
		t.Fatalf("acc-backup credits inaccurate after Commit(15.5): want 84.5, got %v", got)
	}
	if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 {
		t.Fatalf("leaked active reservation or slot")
	}
	if led.doubleSettleCount() != 0 {
		t.Fatalf("detected duplicate reservation settlement: %d", led.doubleSettleCount())
	}
}

// 场景 1 补充：status.CreditCost 为 0 时，Commit 回退使用 Reservation.Estimated 结算。
func TestCommitFallsBackToEstimatedCostWhenUpstreamCreditCostUnset(t *testing.T) {
	cfg := fastTestConfig()
	cfg.DefaultEstimatedCost = 12.0
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-1", "libtv", 1, domain.BucketMonthlySub, 50),
	)
	adp := newScriptedAdapter("libtv")
	adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			MediaURLs:  []string{"/v1/media/files/est.png"},
			CreditCost: 0,
		}, nil
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"libtv": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "estimated cost check",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.CreditCost != 12.0 {
		t.Fatalf("want PhaseSucceeded with CreditCost=12.0, got phase=%s cost=%v", finalJob.Phase, finalJob.CreditCost)
	}
	if got := led.accountRemaining("acc-1", domain.BucketMonthlySub); got != 38.0 {
		t.Fatalf("want remaining=38.0, got %v", got)
	}
}

// 场景 2：Committed 后 Poll 遇网络错误与轮询超时进入 PhaseReconciling，在原账号调用 Reconcile 收敛成功，绝无第二次 Submit 或跨账号重试。
func TestCommittedPollNetworkErrorAndTimeoutReconcileOnSameAccount(t *testing.T) {
	t.Run("poll_network_error_triggers_same_account_reconcile", func(t *testing.T) {
		cfg := fastTestConfig()
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 80),
			makeTestAccount("acc-2", "dreamina", 2, domain.BucketDailyFree, 80),
		)

		adp := newScriptedAdapter("dreamina")
		var pollCount atomic.Int32
		adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if pollCount.Add(1) == 1 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 35}, nil
			}
			return adapter.UpstreamStatus{}, errors.New("read tcp connection reset by peer")
		}
		var reconciledKey string
		var mu sync.Mutex
		adp.reconcileFn = func(_ context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
			mu.Lock()
			reconciledKey = idempotencyKey
			mu.Unlock()
			if accountID != "acc-1" {
				t.Errorf("Reconcile called on wrong account: %s", accountID)
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/reconciled-after-neterr.mp4"},
				CreditCost: 20,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		submitted, err := eng.Submit(context.Background(), domain.JobSpec{
			IdempotencyKey: "idem-poll-neterr",
			Kind:           domain.MediaVideo,
			Prompt:         "cyberpunk neon tram",
			RouteMode:      domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		ch, unsub, err := eng.Subscribe(submitted.ID)
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer unsub()

		var phases []domain.JobPhase
		for ev := range ch {
			if len(phases) == 0 || phases[len(phases)-1] != ev.Phase {
				phases = append(phases, ev.Phase)
			}
		}

		finalJob, err := eng.Get(submitted.ID)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("want PhaseSucceeded, got %s (%s)", finalJob.Phase, finalJob.ErrorText)
		}
		if finalJob.AccountID != "acc-1" {
			t.Fatalf("want sticky acc-1, got %s", finalJob.AccountID)
		}
		if !slices.Contains(phases, domain.PhaseReconciling) {
			t.Fatalf("expected PhaseReconciling in observed phases %v", phases)
		}

		mu.Lock()
		gotKey := reconciledKey
		mu.Unlock()
		if gotKey != "idem-poll-neterr" {
			t.Fatalf("want Reconcile idempotencyKey=idem-poll-neterr, got %q", gotKey)
		}

		if adp.totalSubmits() != 1 {
			t.Fatalf("strict no-double-deduction violated: totalSubmits=%d", adp.totalSubmits())
		}
		acc2Calls := adp.callsFor("acc-2")
		if acc2Calls != (accountCallCounts{}) {
			t.Fatalf("acc-2 must never be touched after acc-1 committed, got %+v", acc2Calls)
		}
		if got := led.accountRemaining("acc-1", domain.BucketDailyFree); got != 60 {
			t.Fatalf("want acc-1 remaining=60, got %v", got)
		}
		if got := led.accountRemaining("acc-2", domain.BucketDailyFree); got != 80 {
			t.Fatalf("want acc-2 remaining=80, got %v", got)
		}
	})

	t.Run("poll_total_timeout_triggers_same_account_reconcile", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.PollInterval = 2 * time.Millisecond
		cfg.PollTimeout = 12 * time.Millisecond
		cfg.ReconcileTimeout = 200 * time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "vidu", 1, domain.BucketMonthlySub, 100),
			makeTestAccount("acc-2", "vidu", 2, domain.BucketMonthlySub, 100),
		)

		adp := newScriptedAdapter("vidu")
		adp.pollFn = func(ctx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			select {
			case <-ctx.Done():
				return adapter.UpstreamStatus{}, ctx.Err()
			default:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 50}, nil
			}
		}
		adp.reconcileFn = func(_ context.Context, accountID string, _ string) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/reconciled-after-timeout.mp4"},
				CreditCost: 25,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaVideo,
			Prompt:    "ocean waves slow motion",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("want PhaseSucceeded after PollTimeout reconcile, got %s (%s)", finalJob.Phase, finalJob.ErrorText)
		}
		if adp.totalSubmits() != 1 {
			t.Fatalf("want exactly 1 Submit, got %d", adp.totalSubmits())
		}
		if adp.callsFor("acc-1").Reconcile != 1 {
			t.Fatalf("want Reconcile=1 on acc-1, got %+v", adp.callsFor("acc-1"))
		}
		if adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("acc-2 must remain untouched, got %+v", adp.callsFor("acc-2"))
		}
		if got := led.accountRemaining("acc-1", domain.BucketMonthlySub); got != 75 {
			t.Fatalf("want acc-1 remaining=75, got %v", got)
		}
	})

	t.Run("poll_single_attempt_timeout_triggers_same_account_reconcile", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.PollAttemptTimeout = 10 * time.Millisecond
		cfg.PollTimeout = 500 * time.Millisecond
		cfg.ReconcileTimeout = 200 * time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "vidu", 1, domain.BucketMonthlySub, 100),
			makeTestAccount("acc-2", "vidu", 2, domain.BucketMonthlySub, 100),
		)

		adp := newScriptedAdapter("vidu")
		adp.pollFn = func(ctx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			<-ctx.Done()
			return adapter.UpstreamStatus{}, ctx.Err()
		}
		adp.reconcileFn = func(_ context.Context, accountID string, _ string) (adapter.UpstreamStatus, error) {
			if accountID != "acc-1" {
				t.Errorf("want Reconcile on acc-1, got %s", accountID)
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/reconciled-single-timeout.mp4"},
				CreditCost: 18,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaVideo,
			Prompt:    "single poll attempt timeout",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded || finalJob.CreditCost != 18 {
			t.Fatalf("want PhaseSucceeded cost=18, got phase=%s cost=%v", finalJob.Phase, finalJob.CreditCost)
		}
		if adp.totalSubmits() != 1 || adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("must not resubmit or cross accounts: submits=%d acc2=%+v", adp.totalSubmits(), adp.callsFor("acc-2"))
		}
	})
}

// 场景 3：Submit 自身超时或不确定网络错误时进入 PhaseReconciling 在原账号对账，严禁换号重发。
func TestSubmitAmbiguousTimeoutReconcilesOnOriginalAccount(t *testing.T) {
	t.Run("submit_timeout_recovered_by_reconcile", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.SubmitTimeout = 15 * time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 90),
			makeTestAccount("acc-2", "kling", 2, domain.BucketDailyFree, 90),
		)

		adp := newScriptedAdapter("kling")
		adp.submitFn = func(ctx context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			<-ctx.Done()
			return adapter.UpstreamReceipt{}, ctx.Err()
		}
		adp.reconcileFn = func(_ context.Context, accountID string, idemKey string) (adapter.UpstreamStatus, error) {
			if accountID != "acc-1" {
				t.Errorf("expected Reconcile on acc-1, got %s", accountID)
			}
			if idemKey == "" {
				t.Errorf("expected non-empty auto-generated idempotency key")
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/recovered-from-submit-timeout.png"},
				CreditCost: 10,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaImage,
			Prompt:    "ink wash mountain",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("want PhaseSucceeded via Reconcile, got %s (%s)", finalJob.Phase, finalJob.ErrorText)
		}
		if adp.totalSubmits() != 1 {
			t.Fatalf("Submit must be called once, got %d", adp.totalSubmits())
		}
		if adp.callsFor("acc-1").Reconcile != 1 {
			t.Fatalf("expected 1 Reconcile on acc-1, got %+v", adp.callsFor("acc-1"))
		}
		if adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("fallback acc-2 must never be called after Submit entered Phase 2, got %+v", adp.callsFor("acc-2"))
		}
		if got := led.accountRemaining("acc-1", domain.BucketDailyFree); got != 80 {
			t.Fatalf("want acc-1 remaining=80, got %v", got)
		}
	})

	t.Run("submit_network_error_confirmed_not_accepted_releases_slot_without_failover", func(t *testing.T) {
		cfg := fastTestConfig()
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 90),
			makeTestAccount("acc-2", "kling", 2, domain.BucketDailyFree, 90),
		)

		adp := newScriptedAdapter("kling")
		adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			return adapter.UpstreamReceipt{}, errors.New("unexpected EOF reading upstream HTTP response")
		}
		adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{
				Phase:     domain.PhaseFailed,
				ErrorCode: "not_found_upstream",
				ErrorText: "upstream found no task matching idempotency key",
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaImage,
			Prompt:    "lantern festival",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseFailed || finalJob.ErrorCode != "not_found_upstream" {
			t.Fatalf("want PhaseFailed/not_found_upstream, got %s/%s", finalJob.Phase, finalJob.ErrorCode)
		}
		if adp.totalSubmits() != 1 || adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("must not failover after Submit error: totalSubmits=%d acc2=%+v", adp.totalSubmits(), adp.callsFor("acc-2"))
		}
		if got := led.accountRemaining("acc-1", domain.BucketDailyFree); got != 90 {
			t.Fatalf("slot release must restore acc-1 credits to 90, got %v", got)
		}
		if led.activeReservationCount() != 0 || led.doubleSettleCount() != 0 {
			t.Fatalf("reservation accounting mismatch: active=%d double=%d", led.activeReservationCount(), led.doubleSettleCount())
		}
	})
}

// 场景 4：IdempotencyKey 高并发去重（只创建并执行一个任务）与空 IdempotencyKey 自动生成唯一键。
func TestSubmitIdempotencyKeyConcurrentDeduplication(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-1", "libtv", 1, domain.BucketMonthlySub, 500),
	)

	adp := newScriptedAdapter("libtv")
	releasePoll := make(chan struct{})
	adp.pollFn = func(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		select {
		case <-releasePoll:
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
				CreditCost: 5,
			}, nil
		case <-ctx.Done():
			return adapter.UpstreamStatus{}, ctx.Err()
		}
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"libtv": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	const workers = 64
	startGate := make(chan struct{})
	results := make([]engine.Job, workers)
	errs := make([]error, workers)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func(idx int) {
			defer wg.Done()
			<-startGate
			results[idx], errs[idx] = eng.Submit(context.Background(), domain.JobSpec{
				IdempotencyKey: "same-request-key-001",
				Kind:           domain.MediaImage,
				Prompt:         "concurrent dedup test",
				Extra:          map[string]string{"caller": "worker"},
			})
		}(i)
	}
	close(startGate)
	wg.Wait()
	close(releasePoll)

	canonicalID := results[0].ID
	if canonicalID == "" {
		t.Fatal("expected non-empty job ID")
	}
	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d returned error: %v", i, errs[i])
		}
		if results[i].ID != canonicalID {
			t.Fatalf("worker %d got distinct job ID %s, want %s", i, results[i].ID, canonicalID)
		}
		results[i].Spec.Extra["caller"] = "mutated"
	}

	finalJob := waitTerminalJob(t, eng, canonicalID)
	if finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("want PhaseSucceeded, got %s", finalJob.Phase)
	}
	calls := adp.callsFor("acc-1")
	if calls.Prepare != 1 || calls.Submit != 1 {
		t.Fatalf("expected exactly 1 Prepare and 1 Submit across %d concurrent callers, got %+v", workers, calls)
	}
	if got := led.accountRemaining("acc-1", domain.BucketMonthlySub); got != 495 {
		t.Fatalf("expected single 5-credit deduction (495 remaining), got %v", got)
	}

	// 空 IdempotencyKey 必须生成互不冲突的独立任务
	jobA, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "auto-key-a"})
	if err != nil {
		t.Fatalf("Submit auto-key-a failed: %v", err)
	}
	jobB, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "auto-key-b"})
	if err != nil {
		t.Fatalf("Submit auto-key-b failed: %v", err)
	}
	if jobA.ID == jobB.ID || jobA.Spec.IdempotencyKey == "" || jobB.Spec.IdempotencyKey == "" || jobA.Spec.IdempotencyKey == jobB.Spec.IdempotencyKey {
		t.Fatalf("empty IdempotencyKey did not produce distinct non-empty keys: A=(%s,%s) B=(%s,%s)",
			jobA.ID, jobA.Spec.IdempotencyKey, jobB.ID, jobB.Spec.IdempotencyKey)
	}
	waitTerminalJob(t, eng, jobA.ID)
	waitTerminalJob(t, eng, jobB.ID)
}

// 场景 5：Cancel 覆盖 Preparing 与 Running 阶段取消，正确释放槽位、拒绝终态重复取消且无 goroutine 泄漏。
func TestCancelInPreparingAndRunningReleasesSlotsCleanly(t *testing.T) {
	baselineGoroutines := runtime.NumGoroutine()

	t.Run("cancel_during_preparing", func(t *testing.T) {
		cfg := fastTestConfig()
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 100),
			makeTestAccount("acc-2", "kling", 2, domain.BucketDailyFree, 100),
		)

		enteredPrepare := make(chan struct{})
		adp := newScriptedAdapter("kling")
		adp.prepareFn = func(ctx context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			close(enteredPrepare)
			<-ctx.Done()
			return adapter.PreparedPayload{}, ctx.Err()
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaImage,
			Prompt:    "cancel in preparing",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		<-enteredPrepare
		if err := eng.Cancel(context.Background(), job.ID); err != nil {
			t.Fatalf("Cancel during preparing failed: %v", err)
		}

		snap, err := eng.Get(job.ID)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if snap.Phase != domain.PhaseCanceled {
			t.Fatalf("want PhaseCanceled, got %s", snap.Phase)
		}
		if len(led.cooldownHistory()) != 0 {
			t.Fatalf("user cancellation must not mark account cooldown: %+v", led.cooldownHistory())
		}
		if adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("canceled job in Prepare must not failover to acc-2: %+v", adp.callsFor("acc-2"))
		}
		if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 || led.accountRemaining("acc-1", domain.BucketDailyFree) != 100 {
			t.Fatalf("slot or credits leaked after preparing cancel")
		}
		if err := eng.Cancel(context.Background(), job.ID); !errors.Is(err, engine.ErrJobAlreadyTerminal) {
			t.Fatalf("second Cancel on terminal job want ErrJobAlreadyTerminal, got %v", err)
		}
	})

	t.Run("cancel_during_running_poll", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.PollInterval = 50 * time.Millisecond
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "vidu", 1, domain.BucketMonthlySub, 100),
		)

		enteredRunning := make(chan struct{})
		var once sync.Once
		adp := newScriptedAdapter("vidu")
		adp.pollFn = func(ctx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			once.Do(func() { close(enteredRunning) })
			return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 40}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaVideo,
			Prompt: "cancel in running",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		ch, unsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer unsub()

		<-enteredRunning
		for ev := range ch {
			if ev.Phase == domain.PhaseRunning {
				break
			}
		}

		if err := eng.Cancel(context.Background(), job.ID); err != nil {
			t.Fatalf("Cancel during running failed: %v", err)
		}

		var sawCanceledEvent bool
		for ev := range ch {
			if ev.Phase == domain.PhaseCanceled {
				sawCanceledEvent = true
			}
		}
		if !sawCanceledEvent {
			t.Fatal("expected PhaseCanceled event broadcast before channel close")
		}

		snap, err := eng.Get(job.ID)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if snap.Phase != domain.PhaseCanceled {
			t.Fatalf("want PhaseCanceled, got %s", snap.Phase)
		}
		if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 || led.accountRemaining("acc-1", domain.BucketMonthlySub) != 100 {
			t.Fatalf("slot or credits not released on running cancel")
		}
		if led.doubleSettleCount() != 0 {
			t.Fatalf("double settlement detected: %d", led.doubleSettleCount())
		}
	})

	runtime.GC()
	if current := runtime.NumGoroutine(); current > baselineGoroutines+4 {
		t.Fatalf("potential goroutine leak: baseline=%d current=%d", baselineGoroutines, current)
	}
}

// 场景 6：Subscribe 事件流完整阶段顺序、进度推进、终态自动关通道、慢消费者不阻塞、退订清理幂等。
func TestSubscribePhaseSequenceSlowConsumerAndUnsubscribe(t *testing.T) {
	t.Run("full_phase_order_progress_unsubscribe_and_terminal_close", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.SubscriberBufferSize = 32
		cfg.PollInterval = time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 100),
		)

		subscribersAttached := make(chan struct{})
		adp := newScriptedAdapter("dreamina")
		adp.prepareFn = func(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
			select {
			case <-subscribersAttached:
			case <-ctx.Done():
				return adapter.PreparedPayload{}, ctx.Err()
			}
			return adapter.PreparedPayload{
				Provider:  "dreamina",
				AccountID: accountID,
				Params:    map[string]any{"prompt": spec.Prompt},
			}, nil
		}

		var pollStep atomic.Int32
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			switch pollStep.Add(1) {
			case 1:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 20}, nil
			case 2:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 55}, nil
			case 3:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 85}, nil
			default:
				return adapter.UpstreamStatus{
					Phase:      domain.PhaseSucceeded,
					Progress:   100,
					MediaURLs:  []string{"/v1/media/files/stream-done.png"},
					CreditCost: 8,
				}, nil
			}
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "event stream lifecycle",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		unsubCh, earlyUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("early Subscribe failed: %v", err)
		}
		earlyUnsub()
		earlyUnsub()
		for range unsubCh {
		}

		fastCh, fastUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("fast Subscribe failed: %v", err)
		}
		defer fastUnsub()

		close(subscribersAttached)

		var received []engine.Event
		for ev := range fastCh {
			received = append(received, ev)
		}

		var distinctPhases []domain.JobPhase
		var runningProgress []int
		for _, ev := range received {
			if len(distinctPhases) == 0 || distinctPhases[len(distinctPhases)-1] != ev.Phase {
				distinctPhases = append(distinctPhases, ev.Phase)
			}
			if ev.Phase == domain.PhaseRunning {
				runningProgress = append(runningProgress, ev.Progress)
			}
		}

		wantPhases := []domain.JobPhase{
			domain.PhaseQueued,
			domain.PhasePreparing,
			domain.PhaseCommitted,
			domain.PhaseRunning,
			domain.PhaseSucceeded,
		}
		if !slices.Equal(distinctPhases, wantPhases) {
			t.Fatalf("phase order mismatch: got %v, want %v", distinctPhases, wantPhases)
		}
		if !slices.Equal(runningProgress, []int{20, 55, 85}) {
			t.Fatalf("unexpected running progress events: %v", runningProgress)
		}

		lateCh, lateUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("late Subscribe failed: %v", err)
		}
		defer lateUnsub()
		var lateEvents []engine.Event
		for ev := range lateCh {
			lateEvents = append(lateEvents, ev)
		}
		if len(lateEvents) == 0 || lateEvents[len(lateEvents)-1].Phase != domain.PhaseSucceeded {
			t.Fatalf("expected late subscriber to receive terminal event and closed channel, got %+v", lateEvents)
		}
	})

	t.Run("stalled_slow_consumer_never_blocks_state_machine", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.SubscriberBufferSize = 2
		cfg.PollInterval = 200 * time.Microsecond
		cfg.PollTimeout = 2 * time.Second

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 100),
		)

		subscribersAttached := make(chan struct{})
		adp := newScriptedAdapter("dreamina")
		adp.prepareFn = func(ctx context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			select {
			case <-subscribersAttached:
			case <-ctx.Done():
				return adapter.PreparedPayload{}, ctx.Err()
			}
			return adapter.PreparedPayload{Provider: "dreamina", AccountID: accountID}, nil
		}

		var step atomic.Int32
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			n := int(step.Add(1))
			if n <= 20 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: n * 4}, nil
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/nonblocking.png"},
				CreditCost: 6,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "slow consumer pressure test",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		slowCh, slowUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("slow Subscribe failed: %v", err)
		}
		defer slowUnsub()

		close(subscribersAttached)

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("want PhaseSucceeded despite stalled subscriber, got %s", finalJob.Phase)
		}

		var buffered []engine.Event
		for ev := range slowCh {
			buffered = append(buffered, ev)
		}
		if len(buffered) == 0 || buffered[len(buffered)-1].Phase != domain.PhaseSucceeded {
			t.Fatalf("expected closed slowCh ending in PhaseSucceeded, got %+v", buffered)
		}
	})
}

// 边界与错误分支：非法参数、未知 JobID、所有候选耗尽、Engine 关闭后拒绝新提交与在途收敛。
func TestValidationNotFoundExhaustedCandidatesAndEngineShutdown(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-1", "unregistered-provider", 1, domain.BucketDailyFree, 50),
	)
	eng := engine.New(led, nil, cfg)

	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "   "}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("empty prompt want ErrInvalidJobSpec, got %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: "unknown", Prompt: "hello"}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("invalid kind want ErrInvalidJobSpec, got %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaVideo, Prompt: "clip", DurationSec: -3}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("negative duration want ErrInvalidJobSpec, got %v", err)
	}

	if _, err := eng.Get("missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Get missing want ErrJobNotFound, got %v", err)
	}
	if err := eng.Cancel(context.Background(), "missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Cancel missing want ErrJobNotFound, got %v", err)
	}
	if _, _, err := eng.Subscribe("missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Subscribe missing want ErrJobNotFound, got %v", err)
	}

	// 候选账号对应的 Adapter 未注册 -> 所有候选失败 -> PhaseFailed + 结构化错误码
	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "missing adapter test",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseFailed || finalJob.ErrorCode != "adapter_not_found" {
		t.Fatalf("want PhaseFailed/adapter_not_found, got %s/%s (%s)", finalJob.Phase, finalJob.ErrorCode, finalJob.ErrorText)
	}

	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "after close"}); !errors.Is(err, engine.ErrEngineClosed) {
		t.Fatalf("Submit after Shutdown want ErrEngineClosed, got %v", err)
	}
}
