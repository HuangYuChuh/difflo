package engine_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

type fakeExternalInfraErr struct {
	msg  string
	code string
}

func (e fakeExternalInfraErr) Error() string     { return e.msg }
func (e fakeExternalInfraErr) Unwrap() error     { return adapter.ErrExternalInfraFailed }
func (e fakeExternalInfraErr) ErrorCode() string { return e.code }

type fakeUnusualActivityErr struct {
	msg string
}

func (e fakeUnusualActivityErr) Error() string           { return e.msg }
func (e fakeUnusualActivityErr) IsUnusualActivity() bool { return true }
func (e fakeUnusualActivityErr) ErrorCode() string       { return "flow_captcha_failed" }

func TestExternalInfraFailuresZeroPenaltyAcrossAllPathsAndBurst(t *testing.T) {
	t.Parallel()

	proxyCred := fmt.Sprintf("%s://%s:%s@%s", "http", "infra_user", "infra_pass99", "127.0.0.1:9001")

	paths := []struct {
		name     string
		wantCode string
		setup    func(adp *scriptedAdapter)
	}{
		{
			name:     "prepare_captcha_missing_key",
			wantCode: "flow_captcha_provider_failed",
			setup: func(adp *scriptedAdapter) {
				adp.prepareFn = func(_ context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
					return adapter.PreparedPayload{}, fakeExternalInfraErr{
						msg:  "flow: captcha solving failed: yescaptcha: captcha api_key is not configured via " + proxyCred,
						code: "flow_captcha_provider_failed",
					}
				}
			},
		},
		{
			name:     "pre_commit_zero_balance_and_solver_http_429",
			wantCode: "flow_captcha_provider_failed",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fmt.Errorf(
						"%w: %w",
						adapter.ErrSubmitRejectedBeforeCommit,
						fakeExternalInfraErr{
							msg:  "flow: captcha solving failed: yescaptcha createTask: HTTP 429 ERROR_ZERO_BALANCE too many requests via " + proxyCred,
							code: "flow_captcha_provider_failed",
						},
					)
				}
			},
		},
		{
			name:     "terminal_phase_failed_post_commit_solver_outage",
			wantCode: "flow_captcha_provider_failed",
			setup: func(adp *scriptedAdapter) {
				adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
					return adapter.UpstreamStatus{
						Phase:     domain.PhaseFailed,
						ErrorCode: "flow_captcha_provider_failed",
						ErrorText: "flow: captcha solving failed: capsolver HTTP 429 ERROR_ZERO_BALANCE via " + proxyCred,
					}, nil
				}
			},
		},
		{
			name:     "reconcile_timeout_after_captcha_provider_error",
			wantCode: "reconcile_timeout",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fakeExternalInfraErr{
						msg:  "flow: captcha solving failed: 2captcha polling timed out",
						code: "flow_captcha_provider_failed",
					}
				}
				adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
					return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 10}, nil
				}
			},
		},
	}

	for _, backend := range throttleBackends() {
		for _, tc := range paths {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				t0 := time.Date(2026, 4, 21, 12, 0, 0, 0, time.UTC)
				clock := newManualClock(t0)
				h := backend.open(t, clock)

				if err := h.upsert(ctx, domain.AccountState{
					ID:             "flow-infra",
					Provider:       "flow",
					Alias:          "flow-infra",
					Channel:        domain.ChannelWebSession,
					Tier:           domain.FlowTierUlt,
					Enabled:        true,
					Priority:       1,
					MaxConcurrency: 10,
					Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
					Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true}},
					Health:         domain.HealthSnapshot{SuccessRate: 0.95, EWMALatency: 100 * time.Millisecond},
				}); err != nil {
					t.Fatalf("UpsertAccount: %v", err)
				}

				adp := newScriptedAdapter("flow", domain.MediaImage)
				tc.setup(adp)

				var disabledCalled atomic.Bool
				eng := engine.New(h.ledger, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
					PollInterval:     5 * time.Millisecond,
					ReconcileTimeout: 25 * time.Millisecond,
					PrepareCooldown:  30 * time.Second,
					ThrottleCooldown: 90 * time.Second,
					Clock:            clock.Now,
					OnAccountDisabled: func(string, string) {
						disabledCalled.Store(true)
					},
				})
				t.Cleanup(func() { _ = eng.Close(ctx) })

				// Send a burst of 6 jobs; none may penalize, cool down, or disable the Flow account.
				var wg sync.WaitGroup
				for i := 0; i < 6; i++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "infra-burst"})
						if err != nil {
							t.Errorf("Submit: %v", err)
							return
						}
						done := waitJobDone(t, eng, j.ID)
						if done.Phase != domain.PhaseFailed || done.ErrorCode != tc.wantCode {
							t.Errorf("job got phase=%s code=%q err=%q, want Failed/%q", done.Phase, done.ErrorCode, done.ErrorText, tc.wantCode)
						}
						if strings.Contains(done.ErrorText, "infra_user") || strings.Contains(done.ErrorText, "infra_pass99") {
							t.Errorf("job error leaked proxy credentials: %q", done.ErrorText)
						}
					}()
				}
				wg.Wait()

				if disabledCalled.Load() {
					t.Fatal("OnAccountDisabled must not fire on external infrastructure failure")
				}
				acc := findAccountSnapshot(t, h.ledger, "flow-infra")
				if !acc.Enabled || acc.ConsecutiveFailures != 0 || acc.Health.CooldownUntil != nil || acc.Health.RequiresProbe {
					t.Fatalf("expected completely unpenalized account, got %+v", acc)
				}
				if acc.Health.SuccessRate != 0.95 {
					t.Fatalf("expected EWMA SuccessRate untouched (0.95), got %v", acc.Health.SuccessRate)
				}
			})
		}
	}
}

func TestUnusualActivityExhaustionTimedCooldownAndProbeRecovery(t *testing.T) {
	t.Parallel()

	const cooldownDur = 90 * time.Second
	proxyCred := fmt.Sprintf("%s://%s:%s@%s", "http", "ua_user", "ua_pass888", "127.0.0.1:9002")

	paths := []struct {
		name     string
		wantCode string
		setup    func(adp *scriptedAdapter)
	}{
		{
			name:     "pre_commit_upload_unusual_activity",
			wantCode: "flow_captcha_failed",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fmt.Errorf(
						"%w: %w",
						adapter.ErrSubmitRejectedBeforeCommit,
						fakeUnusualActivityErr{msg: "PUBLIC_ERROR_UNUSUAL_ACTIVITY via " + proxyCred},
					)
				}
			},
		},
		{
			name:     "terminal_phase_failed_unusual_activity",
			wantCode: "flow_captcha_failed",
			setup: func(adp *scriptedAdapter) {
				adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
					return adapter.UpstreamStatus{
						Phase:     domain.PhaseFailed,
						ErrorCode: "flow_captcha_failed",
						ErrorText: "PUBLIC_ERROR_UNUSUAL_ACTIVITY via " + proxyCred,
					}, nil
				}
			},
		},
		{
			name:     "reconcile_timeout_after_unusual_activity",
			wantCode: "reconcile_timeout",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fakeUnusualActivityErr{msg: "PUBLIC_ERROR_UNUSUAL_ACTIVITY via " + proxyCred}
				}
				adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
					return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 10}, nil
				}
			},
		},
	}

	for _, backend := range throttleBackends() {
		for _, tc := range paths {
			t.Run(backend.name+"/"+tc.name, func(t *testing.T) {
				ctx := context.Background()
				t0 := time.Date(2026, 4, 21, 14, 0, 0, 0, time.UTC)
				clock := newManualClock(t0)
				h := backend.open(t, clock)
				seedFlowAccount(t, h, "flow-ua", 1, 2)

				adp := newScriptedAdapter("flow", domain.MediaImage)
				tc.setup(adp)

				var disabledCalled atomic.Bool
				eng := engine.New(h.ledger, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
					PollInterval:     5 * time.Millisecond,
					ReconcileTimeout: 25 * time.Millisecond,
					PrepareCooldown:  5 * time.Second,
					ThrottleCooldown: cooldownDur,
					Clock:            clock.Now,
					OnAccountDisabled: func(string, string) {
						disabledCalled.Store(true)
					},
				})
				t.Cleanup(func() { _ = eng.Close(ctx) })

				j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "ua"})
				if err != nil {
					t.Fatalf("Submit: %v", err)
				}
				done := waitJobDone(t, eng, j.ID)
				if done.Phase != domain.PhaseFailed || done.ErrorCode != tc.wantCode {
					t.Fatalf("job got phase=%s code=%q err=%q, want Failed/%q", done.Phase, done.ErrorCode, done.ErrorText, tc.wantCode)
				}
				if disabledCalled.Load() {
					t.Fatal("OnAccountDisabled must not fire for exhausted PUBLIC_ERROR_UNUSUAL_ACTIVITY")
				}

				acc := findAccountSnapshot(t, h.ledger, "flow-ua")
				if !acc.Enabled || acc.ConsecutiveFailures != 0 || !acc.Health.RequiresProbe {
					t.Fatalf("expected enabled cooldown account with RequiresProbe=true and 0 failures, got %+v", acc)
				}
				wantUntil := t0.Add(cooldownDur)
				if acc.Health.CooldownUntil == nil || !acc.Health.CooldownUntil.Equal(wantUntil) {
					t.Fatalf("CooldownUntil = %v, want %v", acc.Health.CooldownUntil, wantUntil)
				}
				reason, err := h.reason(ctx, "flow-ua")
				if err != nil {
					t.Fatalf("CooldownReason: %v", err)
				}
				if strings.Contains(reason, "ua_user") || strings.Contains(reason, "ua_pass888") {
					t.Fatalf("CooldownReason leaked proxy credentials: %q", reason)
				}

				// Advance past cooldown and verify automatic probe recovery.
				clock.Advance(cooldownDur + time.Second)
				adp.submitFn = nil
				adp.pollFn = nil
				adp.reconcileFn = nil
				probe, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "probe-ok"})
				if err != nil {
					t.Fatalf("Submit probe: %v", err)
				}
				probeDone := waitJobDone(t, eng, probe.ID)
				if probeDone.Phase != domain.PhaseSucceeded {
					t.Fatalf("expected probe to succeed, got %+v", probeDone)
				}
				acc = findAccountSnapshot(t, h.ledger, "flow-ua")
				if !acc.Enabled || acc.Health.RequiresProbe || acc.Health.CooldownUntil != nil || acc.ConsecutiveFailures != 0 {
					t.Fatalf("expected cooldown and probe flag cleared after probe success, got %+v", acc)
				}
			})
		}
	}
}

func TestUnusualActivityReconcileHard429StillDisablesAccount(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	t0 := time.Date(2026, 4, 21, 16, 0, 0, 0, time.UTC)
	clock := newManualClock(t0)
	h := throttleBackends()[1].open(t, clock)
	seedFlowAccount(t, h, "flow-ua-429", 1, 2)

	adp := newScriptedAdapter("flow", domain.MediaImage)
	adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		return adapter.UpstreamReceipt{}, fakeUnusualActivityErr{msg: "PUBLIC_ERROR_UNUSUAL_ACTIVITY"}
	}
	adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
		return adapter.UpstreamStatus{}, fakeRateLimitErr{msg: "HTTP 429 hard quota block"}
	}

	var disabledCalled atomic.Bool
	eng := engine.New(h.ledger, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
		PollInterval: 5 * time.Millisecond,
		Clock:        clock.Now,
		OnAccountDisabled: func(string, string) {
			disabledCalled.Store(true)
		},
	})
	t.Cleanup(func() { _ = eng.Close(ctx) })

	j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "ua-rec-429"})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	_ = waitJobDone(t, eng, j.ID)
	if !disabledCalled.Load() {
		t.Fatal("expected OnAccountDisabled when reconcile returns hard HTTP 429")
	}
	acc := findAccountSnapshot(t, h.ledger, "flow-ua-429")
	if acc.Enabled {
		t.Fatalf("expected account disabled on hard HTTP 429 reconcile error, got %+v", acc)
	}
}
