package engine_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type fakeThrottleErr struct {
	msg string
}

func (e fakeThrottleErr) Error() string             { return e.msg }
func (e fakeThrottleErr) IsRateLimited() bool       { return true }
func (e fakeThrottleErr) IsTransientThrottle() bool { return true }

type backendHandle struct {
	ledger  ledger.Ledger
	upsert  func(context.Context, domain.AccountState) error
	disable func(context.Context, string, string) error
	reason  func(context.Context, string) (string, error)
}

type ledgerBackend struct {
	name string
	open func(t *testing.T, clock *manualClock) backendHandle
}

func throttleBackends() []ledgerBackend {
	return []ledgerBackend{
		{
			name: "MemoryLedger",
			open: func(t *testing.T, clock *manualClock) backendHandle {
				l := ledger.NewMemoryLedger(ledger.WithClock(clock.Now))
				t.Cleanup(func() { _ = l.Close() })
				return backendHandle{
					ledger:  l,
					upsert:  l.UpsertAccount,
					disable: l.DisableAccount,
					reason:  l.CooldownReason,
				}
			},
		},
		{
			name: "SQLiteLedger",
			open: func(t *testing.T, clock *manualClock) backendHandle {
				l, err := ledger.NewSQLiteLedger(filepath.Join(t.TempDir(), "throttle.db"), ledger.WithClock(clock.Now))
				if err != nil {
					t.Fatalf("NewSQLiteLedger: %v", err)
				}
				t.Cleanup(func() { _ = l.Close() })
				return backendHandle{
					ledger:  l,
					upsert:  l.UpsertAccount,
					disable: l.DisableAccount,
					reason:  l.CooldownReason,
				}
			},
		},
	}
}

func seedFlowAccount(t *testing.T, h backendHandle, id string, priority int, maxConc int) {
	t.Helper()
	if err := h.upsert(context.Background(), domain.AccountState{
		ID:             id,
		Provider:       "flow",
		Alias:          id,
		Channel:        domain.ChannelWebSession,
		Tier:           domain.FlowTierUlt,
		Enabled:        true,
		Priority:       priority,
		MaxConcurrency: maxConc,
		Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount(%s): %v", id, err)
	}
}

func TestTransientThrottleAllPathsCooldownAndRedaction(t *testing.T) {
	t.Parallel()
	const cooldownDur = 90 * time.Second
	proxyCred := fmt.Sprintf("%s://%s:%s@%s", "http", "puser", "ppass999", "127.0.0.1:9000")

	paths := []struct {
		name     string
		wantCode string
		setup    func(adp *scriptedAdapter)
	}{
		{
			name:     "pre_commit_reject",
			wantCode: "flow_rate_limited",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fmt.Errorf(
						"%w: %w",
						adapter.ErrSubmitRejectedBeforeCommit,
						fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED via " + proxyCred},
					)
				}
			},
		},
		{
			name:     "terminal_phase_failed",
			wantCode: "flow_rate_limited",
			setup: func(adp *scriptedAdapter) {
				adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
					return adapter.UpstreamStatus{
						Phase:     domain.PhaseFailed,
						ErrorCode: "flow_rate_limited",
						ErrorText: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED via " + proxyCred,
					}, nil
				}
			},
		},
		{
			name:     "prepare_failed",
			wantCode: "prepare_failed",
			setup: func(adp *scriptedAdapter) {
				adp.prepareFn = func(_ context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
					return adapter.PreparedPayload{}, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED via " + proxyCred}
				}
			},
		},
		{
			name:     "reconcile_timeout",
			wantCode: "reconcile_timeout",
			setup: func(adp *scriptedAdapter) {
				adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
					return adapter.UpstreamReceipt{}, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED via " + proxyCred}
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
				t0 := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
				clock := newManualClock(t0)
				h := backend.open(t, clock)
				seedFlowAccount(t, h, "flow-throttle", 1, 2)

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

				j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "burst"})
				if err != nil {
					t.Fatalf("Submit: %v", err)
				}
				done := waitJobDone(t, eng, j.ID)
				if done.Phase != domain.PhaseFailed || done.ErrorCode != tc.wantCode {
					t.Fatalf("job got phase=%s code=%q err=%q, want Failed/%q", done.Phase, done.ErrorCode, done.ErrorText, tc.wantCode)
				}
				if disabledCalled.Load() {
					t.Fatal("OnAccountDisabled must not be called for transient throttle")
				}

				acc := findAccountSnapshot(t, h.ledger, "flow-throttle")
				if !acc.Enabled || acc.ConsecutiveFailures != 0 || !acc.Health.RequiresProbe {
					t.Fatalf("expected enabled cooldown account with RequiresProbe=true and 0 failures, got %+v", acc)
				}
				wantUntil := t0.Add(cooldownDur)
				if acc.Health.CooldownUntil == nil || !acc.Health.CooldownUntil.Equal(wantUntil) {
					t.Fatalf("CooldownUntil = %v, want %v", acc.Health.CooldownUntil, wantUntil)
				}
				reason, err := h.reason(ctx, "flow-throttle")
				if err != nil {
					t.Fatalf("CooldownReason: %v", err)
				}
				if strings.Contains(reason, "puser") || strings.Contains(reason, "ppass999") {
					t.Fatalf("CooldownReason leaked proxy credentials: %q", reason)
				}
			})
		}
	}
}

func TestTransientThrottleBurstRoutingAndProbeRecovery(t *testing.T) {
	t.Parallel()

	for _, backend := range throttleBackends() {
		t.Run(backend.name, func(t *testing.T) {
			ctx := context.Background()
			t0 := time.Date(2026, 4, 20, 14, 0, 0, 0, time.UTC)
			clock := newManualClock(t0)
			h := backend.open(t, clock)
			seedFlowAccount(t, h, "flow-primary", 1, 10)

			var (
				modeMu          sync.Mutex
				mode            = "throttle_burst"
				disabledCalled  atomic.Bool
				burstHits       atomic.Int32
				burstAllEntered = make(chan struct{})
				burstRelease    = make(chan struct{})
				probeEntered    = make(chan struct{}, 1)
				probeRelease    = make(chan struct{})
				concHits        atomic.Int32
				concAllEntered  = make(chan struct{})
				concRelease     = make(chan struct{})
			)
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

			adp := newScriptedAdapter("flow", domain.MediaImage)
			adp.submitFn = func(sCtx context.Context, p adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
				if p.AccountID == "flow-sibling" {
					return adapter.UpstreamReceipt{Provider: "flow", AccountID: p.AccountID, UpstreamJobID: "sib-ok"}, nil
				}
				switch getMode() {
				case "throttle_burst":
					if burstHits.Add(1) == 10 {
						close(burstAllEntered)
					}
					select {
					case <-burstRelease:
					case <-sCtx.Done():
						return adapter.UpstreamReceipt{}, sCtx.Err()
					}
					return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"})
				case "hold_then_throttle":
					select {
					case probeEntered <- struct{}{}:
					default:
					}
					select {
					case <-probeRelease:
					case <-sCtx.Done():
						return adapter.UpstreamReceipt{}, sCtx.Err()
					}
					return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"})
				case "hold_concurrent_ok":
					if concHits.Add(1) == 2 {
						close(concAllEntered)
					}
					select {
					case <-concRelease:
					case <-sCtx.Done():
						return adapter.UpstreamReceipt{}, sCtx.Err()
					}
					return adapter.UpstreamReceipt{Provider: "flow", AccountID: p.AccountID, UpstreamJobID: "primary-conc-ok"}, nil
				default:
					return adapter.UpstreamReceipt{Provider: "flow", AccountID: p.AccountID, UpstreamJobID: "primary-ok"}, nil
				}
			}

			eng := engine.New(h.ledger, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
				PollInterval:     5 * time.Millisecond,
				ThrottleCooldown: 90 * time.Second,
				Clock:            clock.Now,
				OnAccountDisabled: func(string, string) {
					disabledCalled.Store(true)
				},
			})
			t.Cleanup(func() { _ = eng.Close(ctx) })

			var wg sync.WaitGroup
			for i := 0; i < 10; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "burst"})
					if err != nil {
						t.Errorf("Submit burst: %v", err)
						return
					}
					_ = waitJobDone(t, eng, j.ID)
				}()
			}
			select {
			case <-burstAllEntered:
				close(burstRelease)
			case <-time.After(3 * time.Second):
				close(burstRelease)
				t.Fatalf("timed out waiting for all 10 concurrent throttle requests to enter submit, got %d", burstHits.Load())
			}
			wg.Wait()

			if burstHits.Load() != 10 {
				t.Fatalf("expected all 10 concurrent requests to receive transient throttle, got %d", burstHits.Load())
			}
			if disabledCalled.Load() {
				t.Fatal("OnAccountDisabled must not fire during 10-concurrent throttle burst")
			}
			acc := findAccountSnapshot(t, h.ledger, "flow-primary")
			if !acc.Enabled || acc.ConsecutiveFailures != 0 || !acc.Health.RequiresProbe {
				t.Fatalf("expected flow-primary enabled in cooldown after burst, got %+v", acc)
			}

			seedFlowAccount(t, h, "flow-sibling", 2, 10)
			sibJob, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "fallback"})
			if err != nil {
				t.Fatalf("Submit sibling: %v", err)
			}
			sibDone := waitJobDone(t, eng, sibJob.ID)
			if sibDone.Phase != domain.PhaseSucceeded || sibDone.AccountID != "flow-sibling" {
				t.Fatalf("expected routing to sibling during cooldown, got phase=%s account=%s", sibDone.Phase, sibDone.AccountID)
			}

			if err := h.disable(ctx, "flow-sibling", "isolate probe"); err != nil {
				t.Fatalf("DisableAccount sibling: %v", err)
			}

			clock.Advance(91 * time.Second)
			setMode("hold_then_throttle")
			probe1, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "probe-1"})
			if err != nil {
				t.Fatalf("Submit probe-1: %v", err)
			}
			<-probeEntered

			blocked, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "blocked-2"})
			if err != nil {
				t.Fatalf("Submit blocked-2: %v", err)
			}
			blockedDone := waitJobDone(t, eng, blocked.ID)
			if blockedDone.Phase != domain.PhaseFailed || blockedDone.ErrorCode != "no_eligible_account" {
				t.Fatalf("expected second concurrent job blocked during half-open probe, got phase=%s code=%q", blockedDone.Phase, blockedDone.ErrorCode)
			}

			close(probeRelease)
			probe1Done := waitJobDone(t, eng, probe1.ID)
			if probe1Done.Phase != domain.PhaseFailed || probe1Done.ErrorCode != "flow_rate_limited" {
				t.Fatalf("expected throttled probe-1 to fail with flow_rate_limited, got %+v", probe1Done)
			}
			acc = findAccountSnapshot(t, h.ledger, "flow-primary")
			if !acc.Enabled || !acc.Health.RequiresProbe || acc.ConsecutiveFailures != 0 {
				t.Fatalf("expected throttled probe to re-enter cooldown while staying enabled, got %+v", acc)
			}

			clock.Advance(91 * time.Second)
			setMode("ok")
			probe2, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "probe-2"})
			if err != nil {
				t.Fatalf("Submit probe-2: %v", err)
			}
			probe2Done := waitJobDone(t, eng, probe2.ID)
			if probe2Done.Phase != domain.PhaseSucceeded {
				t.Fatalf("expected probe-2 to succeed, got %+v", probe2Done)
			}
			acc = findAccountSnapshot(t, h.ledger, "flow-primary")
			if !acc.Enabled || acc.Health.RequiresProbe || acc.Health.CooldownUntil != nil {
				t.Fatalf("expected cooldown and probe flag cleared after probe success, got %+v", acc)
			}

			setMode("hold_concurrent_ok")
			var concWG sync.WaitGroup
			for i := 0; i < 2; i++ {
				concWG.Add(1)
				go func() {
					defer concWG.Done()
					j, sErr := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "post-recovery-conc"})
					if sErr != nil {
						t.Errorf("Submit post-recovery concurrent job: %v", sErr)
						return
					}
					if done := waitJobDone(t, eng, j.ID); done.Phase != domain.PhaseSucceeded {
						t.Errorf("expected post-recovery concurrent job to succeed, got %+v", done)
					}
				}()
			}
			select {
			case <-concAllEntered:
				close(concRelease)
			case <-time.After(3 * time.Second):
				close(concRelease)
				t.Fatalf("expected full concurrent routing resumed after probe recovery, got %d concurrent entries", concHits.Load())
			}
			concWG.Wait()
		})
	}
}

func TestTransientThrottleDefaultDurationAndReconcileErrors(t *testing.T) {
	t.Parallel()

	if got := engine.DefaultConfig().ThrottleCooldown; got != 90*time.Second {
		t.Fatalf("DefaultConfig().ThrottleCooldown = %v, want 90s", got)
	}

	ctx := context.Background()
	t0 := time.Date(2026, 4, 20, 16, 0, 0, 0, time.UTC)

	t.Run("reconcile_error_preserves_transient_throttle_default_90s", func(t *testing.T) {
		clock := newManualClock(t0)
		h := throttleBackends()[1].open(t, clock)
		seedFlowAccount(t, h, "flow-rec-throttle", 1, 2)

		adp := newScriptedAdapter("flow", domain.MediaImage)
		adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			return adapter.UpstreamReceipt{}, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}
		}
		adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{}, fmt.Errorf("temporary reconcile network error")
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

		j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "rec-err"})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		done := waitJobDone(t, eng, j.ID)
		if done.Phase != domain.PhaseFailed || done.ErrorCode != "reconcile_error" {
			t.Fatalf("unexpected job result: %+v", done)
		}
		if disabledCalled.Load() {
			t.Fatal("OnAccountDisabled must not fire for transient throttle + transient reconcile error")
		}
		acc := findAccountSnapshot(t, h.ledger, "flow-rec-throttle")
		if !acc.Enabled || acc.ConsecutiveFailures != 0 || !acc.Health.RequiresProbe {
			t.Fatalf("expected enabled cooldown account, got %+v", acc)
		}
		wantUntil := t0.Add(90 * time.Second)
		if acc.Health.CooldownUntil == nil || !acc.Health.CooldownUntil.Equal(wantUntil) {
			t.Fatalf("default ThrottleCooldown CooldownUntil = %v, want %v", acc.Health.CooldownUntil, wantUntil)
		}
	})

	t.Run("reconcile_hard_429_still_disables_account", func(t *testing.T) {
		clock := newManualClock(t0)
		h := throttleBackends()[1].open(t, clock)
		seedFlowAccount(t, h, "flow-rec-429", 1, 2)

		adp := newScriptedAdapter("flow", domain.MediaImage)
		adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			return adapter.UpstreamReceipt{}, fakeThrottleErr{msg: "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}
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

		j, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "rec-429"})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		_ = waitJobDone(t, eng, j.ID)
		if !disabledCalled.Load() {
			t.Fatal("expected OnAccountDisabled when reconcile returns hard HTTP 429")
		}
		acc := findAccountSnapshot(t, h.ledger, "flow-rec-429")
		if acc.Enabled {
			t.Fatalf("expected account disabled on hard HTTP 429 reconcile error, got %+v", acc)
		}
	})
}
