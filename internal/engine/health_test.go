package engine_test

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/router"
)

type manualClock struct {
	mu  sync.Mutex
	now time.Time
}

func newManualClock(initial time.Time) *manualClock {
	return &manualClock{now: initial.UTC()}
}

func (c *manualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *manualClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

func deterministicHealthConfig(clock *manualClock) engine.Config {
	return engine.Config{
		LeaseTTL:             10 * time.Minute,
		PrepareTimeout:       time.Second,
		PollInterval:         2 * time.Millisecond,
		PollTimeout:          500 * time.Millisecond,
		SubmitTimeout:        500 * time.Millisecond,
		ReconcileTimeout:     500 * time.Millisecond,
		PrepareCooldown:      45 * time.Second,
		SettleTimeout:        time.Second,
		DefaultEstimatedCost: 10.0,
		SubscriberBufferSize: 32,
		Clock:                clock.Now,
	}
}

func findAccountSnapshot(t *testing.T, l ledger.Ledger, accountID string) domain.AccountState {
	t.Helper()
	snap, err := l.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("Snapshot failed: %v", err)
	}
	for _, acc := range snap {
		if acc.ID == accountID {
			return acc
		}
	}
	t.Fatalf("account %q not found in snapshot", accountID)
	return domain.AccountState{}
}

func assertNear(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %.12f, want %.12f", name, got, want)
	}
}

// 1. 任务成功按 Config.Clock 确定性回写 SuccessRate 与 EWMALatency，并清除半开探针标记恢复正常路由。
func TestEngineHealthWriteback_SucceededUpdatesEWMAAndRecoversHalfOpenProbe(t *testing.T) {
	baseTime := time.Date(2026, 12, 16, 15, 0, 0, 0, time.UTC)
	clock := newManualClock(baseTime)
	ctx := context.Background()

	led := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
	defer func() { _ = led.Close() }()

	acc := makeTestAccount("acc-fast", "kling", 1, domain.BucketMonthlySub, 200)
	if err := led.UpsertAccount(ctx, acc); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}
	if err := led.MarkCooldown(ctx, "acc-fast", 30*time.Second, "upstream_429"); err != nil {
		t.Fatalf("MarkCooldown: %v", err)
	}
	clock.Advance(30 * time.Second)

	var simulatedDuration time.Duration
	var durMu sync.Mutex
	setDuration := func(d time.Duration) {
		durMu.Lock()
		simulatedDuration = d
		durMu.Unlock()
	}

	adp := newScriptedAdapter("kling")
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		durMu.Lock()
		d := simulatedDuration
		durMu.Unlock()
		clock.Advance(d)
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
			CreditCost: 10,
		}, nil
	}

	cfg := deterministicHealthConfig(clock)
	cfg.ProbeGranter = func(_ time.Time, accounts []domain.AccountState) map[string]bool {
		granted := make(map[string]bool)
		for _, a := range accounts {
			if a.Health.RequiresProbe {
				granted[a.ID] = true
			}
		}
		return granted
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(ctx) }()

	// 第 1 单：半开探活成功，模拟耗时 10s
	setDuration(10 * time.Second)
	job1, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "probe 1"})
	if err != nil {
		t.Fatalf("Submit job1: %v", err)
	}
	final1 := waitTerminalJob(t, eng, job1.ID)
	if final1.Phase != domain.PhaseSucceeded {
		t.Fatalf("job1 phase = %s, want PhaseSucceeded", final1.Phase)
	}

	state1 := findAccountSnapshot(t, led, "acc-fast")
	assertNear(t, "1st SuccessRate", state1.Health.SuccessRate, 1.0)
	if state1.Health.EWMALatency != 10*time.Second {
		t.Fatalf("1st EWMALatency = %v, want 10s", state1.Health.EWMALatency)
	}
	if state1.Health.RequiresProbe {
		t.Fatalf("RequiresProbe was not cleared after succeeded probe job")
	}

	// 验证无需 ProbeGranter 即可直接被 router.Plan 正常路由
	snap, _ := led.Snapshot(ctx)
	decisions := router.Plan(clock.Now(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "normal", RouteMode: domain.RouteSmartFast}, snap, nil)
	if len(decisions) != 1 || decisions[0].AccountID != "acc-fast" || decisions[0].IsProbe {
		t.Fatalf("expected acc-fast to route normally without probe grant, got %+v", decisions)
	}

	// 第 2 单：模拟耗时 20s -> EWMALatency = 0.8*10s + 0.2*20s = 12s
	setDuration(20 * time.Second)
	job2, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "job 2"})
	if err != nil {
		t.Fatalf("Submit job2: %v", err)
	}
	final2 := waitTerminalJob(t, eng, job2.ID)
	if final2.Phase != domain.PhaseSucceeded {
		t.Fatalf("job2 phase = %s, want PhaseSucceeded", final2.Phase)
	}

	state2 := findAccountSnapshot(t, led, "acc-fast")
	assertNear(t, "2nd SuccessRate", state2.Health.SuccessRate, 1.0)
	if state2.Health.EWMALatency != 12*time.Second {
		t.Fatalf("2nd EWMALatency = %v, want 12s", state2.Health.EWMALatency)
	}
}

// 2. Prepare 上游报错故障转移、Poll 失败、Reconcile 失败均降低 SuccessRate 且绝不污染 EWMALatency；本地 context.Canceled 不记为上游失败。
func TestEngineHealthWriteback_FailuresLowerSuccessRateWithoutPoisoningLatency(t *testing.T) {
	baseTime := time.Date(2026, 12, 16, 16, 0, 0, 0, time.UTC)
	clock := newManualClock(baseTime)
	ctx := context.Background()

	led := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
	defer func() { _ = led.Close() }()

	accPrimary := makeTestAccount("acc-primary", "kling", 1, domain.BucketMonthlySub, 300)
	accBackup := makeTestAccount("acc-backup", "kling", 2, domain.BucketMonthlySub, 300)
	if err := led.UpsertAccount(ctx, accPrimary); err != nil {
		t.Fatalf("UpsertAccount primary: %v", err)
	}
	if err := led.UpsertAccount(ctx, accBackup); err != nil {
		t.Fatalf("UpsertAccount backup: %v", err)
	}

	// 先在两账号各记录一次成功基线：acc-primary=10s, acc-backup=15s
	if err := led.RecordOutcome(ctx, "acc-primary", true, 10*time.Second); err != nil {
		t.Fatalf("seed primary health: %v", err)
	}
	if err := led.RecordOutcome(ctx, "acc-backup", true, 15*time.Second); err != nil {
		t.Fatalf("seed backup health: %v", err)
	}

	var modeMu sync.Mutex
	mode := "prepare_failover"
	setMode := func(m string) {
		modeMu.Lock()
		mode = m
		modeMu.Unlock()
	}
	getMode := func() string {
		modeMu.Lock()
		defer modeMu.Unlock()
		return mode
	}

	adp := newScriptedAdapter("kling")
	adp.prepareFn = func(_ context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
		switch getMode() {
		case "prepare_failover":
			if accountID == "acc-primary" {
				clock.Advance(45 * time.Millisecond)
				return adapter.PreparedPayload{}, errors.New("upstream 503 service unavailable")
			}
		case "prepare_local_ctx_canceled":
			if accountID == "acc-backup" {
				clock.Advance(10 * time.Millisecond)
				return adapter.PreparedPayload{}, context.Canceled
			}
		}
		return adapter.PreparedPayload{Provider: "kling", AccountID: accountID, Params: map[string]any{"prompt": spec.Prompt}}, nil
	}
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		switch getMode() {
		case "prepare_failover":
			clock.Advance(20 * time.Second)
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
				CreditCost: 5,
			}, nil
		case "poll_upstream_failed":
			clock.Advance(50 * time.Millisecond)
			return adapter.UpstreamStatus{
				Phase:     domain.PhaseFailed,
				ErrorCode: "content_filtered",
				ErrorText: "blocked by safety filter",
			}, nil
		case "reconcile_failed":
			clock.Advance(30 * time.Millisecond)
			return adapter.UpstreamStatus{}, errors.New("poll transport broken")
		default:
			clock.Advance(15 * time.Second)
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/ok.png"},
				CreditCost: 5,
			}, nil
		}
	}
	adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
		clock.Advance(25 * time.Millisecond)
		return adapter.UpstreamStatus{}, errors.New("upstream reconcile 502")
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, deterministicHealthConfig(clock))
	defer func() { _ = eng.Close(ctx) }()

	// 场景 A：acc-primary Prepare 上游 503（耗时 45ms）触发故障转移至 acc-backup 成功（耗时 20s）
	j1, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "failover", RouteMode: domain.RouteOrder})
	if err != nil {
		t.Fatalf("Submit j1: %v", err)
	}
	f1 := waitTerminalJob(t, eng, j1.ID)
	if f1.Phase != domain.PhaseSucceeded || f1.AccountID != "acc-backup" {
		t.Fatalf("j1 unexpected outcome: phase=%s account=%s", f1.Phase, f1.AccountID)
	}

	pState := findAccountSnapshot(t, led, "acc-primary")
	assertNear(t, "acc-primary SuccessRate after Prepare failure", pState.Health.SuccessRate, 0.8)
	if pState.Health.EWMALatency != 10*time.Second {
		t.Fatalf("acc-primary EWMALatency poisoned by 45ms Prepare failure: got %v, want 10s", pState.Health.EWMALatency)
	}

	bState := findAccountSnapshot(t, led, "acc-backup")
	assertNear(t, "acc-backup SuccessRate after failover win", bState.Health.SuccessRate, 1.0)
	if bState.Health.EWMALatency != 16*time.Second {
		t.Fatalf("acc-backup EWMALatency = %v, want 16s (0.8*15s + 0.2*20s)", bState.Health.EWMALatency)
	}

	// 场景 B：acc-primary 仍在冷却期内，acc-backup Poll 返回 PhaseFailed（耗时 50ms）
	setMode("poll_upstream_failed")
	j2, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "poll fail", RouteMode: domain.RouteOrder})
	if err != nil {
		t.Fatalf("Submit j2: %v", err)
	}
	f2 := waitTerminalJob(t, eng, j2.ID)
	if f2.Phase != domain.PhaseFailed {
		t.Fatalf("j2 phase = %s, want PhaseFailed", f2.Phase)
	}
	bState = findAccountSnapshot(t, led, "acc-backup")
	assertNear(t, "acc-backup SuccessRate after Poll failure", bState.Health.SuccessRate, 0.8)
	if bState.Health.EWMALatency != 16*time.Second {
		t.Fatalf("acc-backup EWMALatency poisoned by Poll failure: got %v, want 16s", bState.Health.EWMALatency)
	}

	// 场景 C：acc-backup Poll 网络报错 + Reconcile 报错收敛为 PhaseFailed
	setMode("reconcile_failed")
	j3, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "reconcile fail", RouteMode: domain.RouteOrder})
	if err != nil {
		t.Fatalf("Submit j3: %v", err)
	}
	f3 := waitTerminalJob(t, eng, j3.ID)
	if f3.Phase != domain.PhaseFailed {
		t.Fatalf("j3 phase = %s, want PhaseFailed", f3.Phase)
	}
	bState = findAccountSnapshot(t, led, "acc-backup")
	assertNear(t, "acc-backup SuccessRate after Reconcile failure", bState.Health.SuccessRate, 0.64)
	if bState.Health.EWMALatency != 16*time.Second {
		t.Fatalf("acc-backup EWMALatency poisoned by Reconcile failure: got %v, want 16s", bState.Health.EWMALatency)
	}

	// 场景 D：Prepare 返回本地 context.Canceled 不得计入上游失败
	setMode("prepare_local_ctx_canceled")
	j4, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "local ctx canceled", RouteMode: domain.RouteOrder})
	if err != nil {
		t.Fatalf("Submit j4: %v", err)
	}
	_ = waitTerminalJob(t, eng, j4.ID)
	bStateAfterLocalCancel := findAccountSnapshot(t, led, "acc-backup")
	assertNear(t, "acc-backup SuccessRate unchanged on Prepare context.Canceled", bStateAfterLocalCancel.Health.SuccessRate, 0.64)
	if bStateAfterLocalCancel.Health.EWMALatency != 16*time.Second {
		t.Fatalf("acc-backup EWMALatency changed on Prepare context.Canceled: got %v", bStateAfterLocalCancel.Health.EWMALatency)
	}
}

// 3. 用户主动 Cancel（Preparing 与 Running 阶段）绝不污染账号成功率或延迟指标。
func TestEngineHealthWriteback_UserCancelDoesNotPolluteHealth(t *testing.T) {
	baseTime := time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC)
	clock := newManualClock(baseTime)
	ctx := context.Background()

	led := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
	defer func() { _ = led.Close() }()

	acc := makeTestAccount("acc-clean", "vidu", 1, domain.BucketMonthlySub, 200)
	if err := led.UpsertAccount(ctx, acc); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}
	if err := led.RecordOutcome(ctx, "acc-clean", true, 12*time.Second); err != nil {
		t.Fatalf("seed RecordOutcome: %v", err)
	}

	t.Run("cancel_during_preparing", func(t *testing.T) {
		inPrepare := make(chan struct{})
		adp := newScriptedAdapter("vidu")
		adp.prepareFn = func(pCtx context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			close(inPrepare)
			<-pCtx.Done()
			clock.Advance(200 * time.Millisecond)
			return adapter.PreparedPayload{}, pCtx.Err()
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, deterministicHealthConfig(clock))
		defer func() { _ = eng.Close(ctx) }()

		job, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "cancel preparing"})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		<-inPrepare
		if err := eng.Cancel(ctx, job.ID); err != nil {
			t.Fatalf("Cancel: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseCanceled {
			t.Fatalf("phase = %s, want PhaseCanceled", finalJob.Phase)
		}
		state := findAccountSnapshot(t, led, "acc-clean")
		assertNear(t, "SuccessRate after Prepare cancel", state.Health.SuccessRate, 1.0)
		if state.Health.EWMALatency != 12*time.Second {
			t.Fatalf("EWMALatency after Prepare cancel = %v, want 12s", state.Health.EWMALatency)
		}
	})

	t.Run("cancel_during_running_poll", func(t *testing.T) {
		inPoll := make(chan struct{})
		var once sync.Once
		adp := newScriptedAdapter("vidu")
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			once.Do(func() { close(inPoll) })
			clock.Advance(500 * time.Millisecond)
			return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 40}, nil
		}

		cfg := deterministicHealthConfig(clock)
		cfg.PollInterval = 50 * time.Millisecond
		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, cfg)
		defer func() { _ = eng.Close(ctx) }()

		job, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaVideo, Prompt: "cancel running"})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		<-inPoll
		if err := eng.Cancel(ctx, job.ID); err != nil {
			t.Fatalf("Cancel: %v", err)
		}

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseCanceled {
			t.Fatalf("phase = %s, want PhaseCanceled", finalJob.Phase)
		}
		state := findAccountSnapshot(t, led, "acc-clean")
		assertNear(t, "SuccessRate after Running cancel", state.Health.SuccessRate, 1.0)
		if state.Health.EWMALatency != 12*time.Second {
			t.Fatalf("EWMALatency after Running cancel = %v, want 12s", state.Health.EWMALatency)
		}
	})
}

type failingHealthRecorderLedger struct {
	*ledger.MemoryLedger
	recordErr error
}

func (f *failingHealthRecorderLedger) RecordOutcome(_ context.Context, _ string, _ bool, _ time.Duration) error {
	return f.recordErr
}

// 4. 健康度回写失败时：暴露脱敏错误，绝不改判已成功的任务为失败，也绝不丢失积分结算。
func TestEngineHealthWriteback_RecorderFailureRedactsSecretsAndPreservesSucceededJob(t *testing.T) {
	baseTime := time.Date(2026, 12, 16, 18, 0, 0, 0, time.UTC)
	clock := newManualClock(baseTime)
	ctx := context.Background()

	inner := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
	defer func() { _ = inner.Close() }()
	if err := inner.UpsertAccount(ctx, makeTestAccount("acc-1", "libtv", 1, domain.BucketMonthlySub, 100)); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	rawToken := "ya29.superSecretHealthWritebackToken999"
	wrapped := &failingHealthRecorderLedger{
		MemoryLedger: inner,
		recordErr:    errors.New("sqlite disk full while writing Authorization: Bearer " + rawToken),
	}

	var (
		errMu       sync.Mutex
		observedErr string
		observedAcc string
	)
	cfg := deterministicHealthConfig(clock)
	cfg.OnHealthRecordError = func(_ string, accountID string, err error) {
		errMu.Lock()
		observedAcc = accountID
		observedErr = err.Error()
		errMu.Unlock()
	}

	adp := newScriptedAdapter("libtv")
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		clock.Advance(9 * time.Second)
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
			CreditCost: 12.5,
		}, nil
	}

	eng := engine.New(wrapped, map[string]adapter.ProviderAdapter{"libtv": adp}, cfg)
	defer func() { _ = eng.Close(ctx) }()

	job, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "resilient health writeback"})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("succeeded job downgraded on health writeback error: phase=%s err=%s", finalJob.Phase, finalJob.ErrorText)
	}

	state := findAccountSnapshot(t, inner, "acc-1")
	if state.ActiveSlots != 0 || state.Buckets[0].Remaining != 87.5 {
		t.Fatalf("credit settlement or slot release disrupted: slots=%d remaining=%v", state.ActiveSlots, state.Buckets[0].Remaining)
	}

	errMu.Lock()
	gotAcc := observedAcc
	gotErr := observedErr
	errMu.Unlock()
	if gotAcc != "acc-1" || gotErr == "" {
		t.Fatalf("expected OnHealthRecordError to observe acc-1 failure, got acc=%q err=%q", gotAcc, gotErr)
	}
	if strings.Contains(gotErr, rawToken) {
		t.Fatalf("raw token leaked in health writeback error: %s", gotErr)
	}

	// 验证 OnHealthRecordError 回调自身 panic 时也不会中断已成功任务收敛
	panicCfg := deterministicHealthConfig(clock)
	panicCfg.OnHealthRecordError = func(_ string, _ string, _ error) {
		panic("callback panic with Bearer " + rawToken)
	}
	panicEng := engine.New(wrapped, map[string]adapter.ProviderAdapter{"libtv": adp}, panicCfg)
	defer func() { _ = panicEng.Close(ctx) }()

	panicJob, err := panicEng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Prompt: "panic callback isolation"})
	if err != nil {
		t.Fatalf("Submit panicJob: %v", err)
	}
	panicFinal := waitTerminalJob(t, panicEng, panicJob.ID)
	if panicFinal.Phase != domain.PhaseSucceeded {
		t.Fatalf("panicking OnHealthRecordError downgraded succeeded job: phase=%s err=%s", panicFinal.Phase, panicFinal.ErrorText)
	}
}

// 5. 端到端路由联动测试（Memory 与 SQLite）：双账号池通过 engine 跑完快/慢与成败任务后，RouteSmartFast 精确优先选出低延迟高成功率账号。
func TestEngineAndRouterSmartFastEndToEndIntegration(t *testing.T) {
	baseTime := time.Date(2026, 12, 16, 19, 0, 0, 0, time.UTC)

	backends := []struct {
		name string
		open func(t *testing.T, clock *manualClock) (ledger.Ledger, func(context.Context, domain.AccountState) error)
	}{
		{
			name: "MemoryLedger",
			open: func(t *testing.T, clock *manualClock) (ledger.Ledger, func(context.Context, domain.AccountState) error) {
				l := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
				t.Cleanup(func() { _ = l.Close() })
				return l, l.UpsertAccount
			},
		},
		{
			name: "SQLiteLedger",
			open: func(t *testing.T, clock *manualClock) (ledger.Ledger, func(context.Context, domain.AccountState) error) {
				l, err := ledger.NewSQLiteLedger(filepath.Join(t.TempDir(), "smart-fast.sqlite"), ledger.WithClock(clock.Now))
				if err != nil {
					t.Fatalf("NewSQLiteLedger: %v", err)
				}
				t.Cleanup(func() { _ = l.Close() })
				return l, l.UpsertAccount
			},
		},
	}

	for _, backend := range backends {
		t.Run(backend.name, func(t *testing.T) {
			ctx := context.Background()
			clock := newManualClock(baseTime)
			led, upsert := backend.open(t, clock)

			// acc-slow 的静态优先级更高（Priority=1），但在实际运行中更慢（45s）且出现过失败；
			// acc-fast 的静态优先级更低（Priority=2），但实际运行更快（6s）且 100% 成功。
			accSlow := makeTestAccount("acc-slow", "dreamina", 1, domain.BucketMonthlySub, 500)
			accSlow.Capabilities.Models = []string{"seedream-3", "slow-warmup"}
			accFast := makeTestAccount("acc-fast", "dreamina", 2, domain.BucketMonthlySub, 500)
			accFast.Capabilities.Models = []string{"seedream-3", "fast-warmup"}

			if err := upsert(ctx, accSlow); err != nil {
				t.Fatalf("upsert acc-slow: %v", err)
			}
			if err := upsert(ctx, accFast); err != nil {
				t.Fatalf("upsert acc-fast: %v", err)
			}

			var slowStep int
			var stepMu sync.Mutex
			adp := newScriptedAdapter("dreamina")
			adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
				if receipt.AccountID == "acc-slow" {
					stepMu.Lock()
					slowStep++
					s := slowStep
					stepMu.Unlock()
					if s == 2 {
						clock.Advance(80 * time.Millisecond)
						return adapter.UpstreamStatus{
							Phase:     domain.PhaseFailed,
							ErrorCode: "upstream_timeout",
							ErrorText: "slow upstream queue dropped task",
						}, nil
					}
					clock.Advance(45 * time.Second)
				} else {
					clock.Advance(6 * time.Second)
				}
				return adapter.UpstreamStatus{
					Phase:      domain.PhaseSucceeded,
					Progress:   100,
					MediaURLs:  []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
					CreditCost: 5,
				}, nil
			}

			eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, deterministicHealthConfig(clock))
			defer func() { _ = eng.Close(ctx) }()

			// 通过 engine 真实跑任务回写两边 EWMA 指标
			for _, warmup := range []struct {
				model     string
				wantPhase domain.JobPhase
			}{
				{"slow-warmup", domain.PhaseSucceeded},
				{"slow-warmup", domain.PhaseFailed},
				{"fast-warmup", domain.PhaseSucceeded},
				{"fast-warmup", domain.PhaseSucceeded},
			} {
				j, err := eng.Submit(ctx, domain.JobSpec{
					Kind:      domain.MediaImage,
					Model:     warmup.model,
					Prompt:    "warmup telemetry",
					RouteMode: domain.RouteOrder,
				})
				if err != nil {
					t.Fatalf("Submit(%s): %v", warmup.model, err)
				}
				done := waitTerminalJob(t, eng, j.ID)
				if done.Phase != warmup.wantPhase {
					t.Fatalf("warmup %s phase = %s, want %s", warmup.model, done.Phase, warmup.wantPhase)
				}
			}

			// 直接校验 router.Plan(..., RouteSmartFast, ...) 候选排序
			snap, err := led.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			smartFastSpec := domain.JobSpec{
				Kind:      domain.MediaImage,
				Model:     "seedream-3",
				Prompt:    "interactive fast generation",
				RouteMode: domain.RouteSmartFast,
			}
			plan := router.Plan(clock.Now(), smartFastSpec, snap, nil)
			if len(plan) != 2 {
				t.Fatalf("expected 2 smart_fast candidates, got %d: %+v", len(plan), plan)
			}
			if plan[0].AccountID != "acc-fast" || plan[1].AccountID != "acc-slow" {
				t.Fatalf("RouteSmartFast failed to rank acc-fast first: %+v", plan)
			}
			if !(plan[0].Score > plan[1].Score) {
				t.Fatalf("expected acc-fast score (%f) > acc-slow score (%f)", plan[0].Score, plan[1].Score)
			}

			// 再通过 engine 提交 RouteSmartFast 任务，确认真实路由执行落在 acc-fast
			routedJob, err := eng.Submit(ctx, smartFastSpec)
			if err != nil {
				t.Fatalf("Submit smart_fast job: %v", err)
			}
			routedDone := waitTerminalJob(t, eng, routedJob.ID)
			if routedDone.Phase != domain.PhaseSucceeded || routedDone.AccountID != "acc-fast" {
				t.Fatalf("RouteSmartFast execution selected %q (phase=%s), want acc-fast/PhaseSucceeded", routedDone.AccountID, routedDone.Phase)
			}
		})
	}
}

func TestDefaultProbeGranterSingleSlotHalfOpenPolicy(t *testing.T) {
	now := time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)
	future := now.Add(30 * time.Second)
	past := now.Add(-1 * time.Second)

	accounts := []domain.AccountState{
		{ID: "in-cooldown", ActiveSlots: 0, Health: domain.HealthSnapshot{RequiresProbe: true, CooldownUntil: &future}},
		{ID: "busy-probing", ActiveSlots: 1, Health: domain.HealthSnapshot{RequiresProbe: true, CooldownUntil: &past}},
		{ID: "ready-probe", ActiveSlots: 0, Health: domain.HealthSnapshot{RequiresProbe: true, CooldownUntil: &past}},
		{ID: "healthy", ActiveSlots: 0, Health: domain.HealthSnapshot{RequiresProbe: false}},
	}

	granted := engine.DefaultProbeGranter(now, accounts)
	if granted["in-cooldown"] {
		t.Fatal("account still in cooldown must not receive probe grant")
	}
	if granted["busy-probing"] {
		t.Fatal("account with active in-flight slot must not receive a second probe grant")
	}
	if !granted["ready-probe"] {
		t.Fatal("account with expired cooldown and zero active slots must receive probe grant")
	}
	if granted["healthy"] {
		t.Fatal("healthy account should not be marked as probe")
	}
}
