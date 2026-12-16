package engine_test

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

func TestPreparePanicReleasesReservationAndFailsGracefully(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-panic", "kling", 1, domain.BucketDailyFree, 100),
	)

	adp := newScriptedAdapter("kling")
	adp.prepareFn = func(_ context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
		panic("adapter nil pointer with access_token=ya29.superSecretPanicToken123")
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "panic isolation check",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseFailed || finalJob.ErrorCode != "internal_panic" {
		t.Fatalf("want PhaseFailed/internal_panic, got %s/%s", finalJob.Phase, finalJob.ErrorCode)
	}
	if strings.Contains(finalJob.ErrorText, "superSecretPanicToken123") {
		t.Fatalf("panic secret leaked into ErrorText: %s", finalJob.ErrorText)
	}
	if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 {
		t.Fatalf("slot leaked after Prepare panic: activeRes=%d activeSlots=%d", led.activeReservationCount(), led.totalActiveSlots())
	}
	if got := led.accountRemaining("acc-panic", domain.BucketDailyFree); got != 100 {
		t.Fatalf("credits not refunded after Prepare panic: want 100, got %v", got)
	}
}

func TestSecretSanitizationAcrossJSONQueryBasicAndJWT(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-sec", "libtv", 1, domain.BucketMonthlySub, 100),
	)

	rawJSONToken := "ya29.a0AfH6SMB_SUPER_SECRET_JSON"
	rawRefresh := "1//0gSECRET_REFRESH_VALUE"
	rawAPIKey := "AIzaSyD1234567890SECRETKEY"
	rawBasic := "dXNlcjpzdXBlcnNlY3JldA=="
	rawJWT := "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJzdWIiOiIxMjM0NTY3ODkwIn0.dozjgNryP4J3jVmNHl0w5N_XgL0n3I9PlFUP0THsR8U"

	adp := newScriptedAdapter("libtv")
	adp.prepareFn = func(_ context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
		return adapter.PreparedPayload{}, errors.New(
			`oauth body={"access_token":"` + rawJSONToken + `","refresh_token":"` + rawRefresh + `"} ` +
				`query="?key=` + rawAPIKey + `&token=oauth_q_999" ` +
				`hdr="Authorization: Basic ` + rawBasic + `" ` +
				`jwt=` + rawJWT,
		)
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"libtv": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "redaction audit",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, job.ID)
	cooldowns := led.cooldownHistory()
	if len(cooldowns) != 1 {
		t.Fatalf("expected 1 cooldown entry, got %d", len(cooldowns))
	}

	secrets := []string{rawJSONToken, rawRefresh, rawAPIKey, "oauth_q_999", rawBasic, rawJWT}
	for _, secret := range secrets {
		if strings.Contains(finalJob.ErrorText, secret) {
			t.Fatalf("secret %q leaked in Job.ErrorText: %s", secret, finalJob.ErrorText)
		}
		if len(finalJob.Attempts) > 0 && strings.Contains(finalJob.Attempts[0].Error, secret) {
			t.Fatalf("secret %q leaked in Attempt.Error: %s", secret, finalJob.Attempts[0].Error)
		}
		if strings.Contains(cooldowns[0].Reason, secret) {
			t.Fatalf("secret %q leaked in Cooldown.Reason: %s", secret, cooldowns[0].Reason)
		}
	}
}

func TestReceiptAccountPinningAndNonFiniteCostGuard(t *testing.T) {
	cfg := fastTestConfig()
	cfg.DefaultEstimatedCost = 14.0
	cfg.LeaseTTL = 10 * time.Millisecond

	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-routed", "kling", 1, domain.BucketDailyFree, 100),
	)

	adp := newScriptedAdapter("kling")
	adp.submitFn = func(_ context.Context, _ adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		return adapter.UpstreamReceipt{
			Provider:      "wrong-vendor-alias",
			AccountID:     "vendor-external-uid-999",
			UpstreamJobID: "up-pinned-1",
		}, nil
	}
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		if receipt.AccountID != "acc-routed" || receipt.Provider != "kling" {
			t.Errorf("receipt was not pinned to routed decision: %+v", receipt)
		}
		return adapter.UpstreamStatus{}, errors.New("transient poll transport drop")
	}
	adp.reconcileFn = func(_ context.Context, accountID string, _ string) (adapter.UpstreamStatus, error) {
		if accountID != "acc-routed" {
			t.Errorf("Reconcile called with unpinned accountID %q, want acc-routed", accountID)
		}
		return adapter.UpstreamStatus{
			Phase:      domain.PhaseSucceeded,
			Progress:   60,
			MediaURLs:  []string{"/v1/media/files/pinned.png"},
			CreditCost: math.Inf(1),
		}, nil
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "pinning and finite cost guard",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("want PhaseSucceeded, got %s (%s)", finalJob.Phase, finalJob.ErrorText)
	}
	if finalJob.AccountID != "acc-routed" || finalJob.Provider != "kling" {
		t.Fatalf("want pinned kling/acc-routed, got %s/%s", finalJob.Provider, finalJob.AccountID)
	}
	if finalJob.Progress != 100 {
		t.Fatalf("want terminal succeeded Progress=100, got %d", finalJob.Progress)
	}
	if finalJob.CreditCost != 14.0 {
		t.Fatalf("want fallback to finite Estimated=14.0 when CreditCost=+Inf, got %v", finalJob.CreditCost)
	}
	if got := led.accountRemaining("acc-routed", domain.BucketDailyFree); got != 86.0 {
		t.Fatalf("want remaining=86.0, got %v", got)
	}

	reservations := led.reservationSnapshot()
	if len(reservations) != 1 {
		t.Fatalf("expected 1 reservation, got %d", len(reservations))
	}
	minExpectedTTL := cfg.PrepareTimeout + cfg.SubmitTimeout + cfg.PollTimeout + cfg.ReconcileTimeout + cfg.SettleTimeout
	if actualTTL := reservations[0].res.ExpiresAt.Sub(reservations[0].res.ReservedAt); actualTTL < minExpectedTTL {
		t.Fatalf("LeaseTTL was not clamped above execution budget: got %v < %v", actualTTL, minExpectedTTL)
	}
}

func TestCancelDuringMarkCooldownConvergesToCanceledAndClosesSubscribers(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 100),
		makeTestAccount("acc-2", "kling", 2, domain.BucketDailyFree, 100),
	)

	inCooldown := make(chan struct{})
	led.cooldownHook = func(ctx context.Context, _ string) error {
		close(inCooldown)
		<-ctx.Done()
		return ctx.Err()
	}

	adp := newScriptedAdapter("kling")
	adp.prepareFn = func(_ context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
		if accountID == "acc-1" {
			return adapter.PreparedPayload{}, errors.New("prepare failed before cancel")
		}
		return adapter.PreparedPayload{Provider: "kling", AccountID: accountID}, nil
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:      domain.MediaImage,
		Prompt:    "cancel racing failover cooldown",
		RouteMode: domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}

	ch, unsub, err := eng.Subscribe(job.ID)
	if err != nil {
		t.Fatalf("Subscribe failed: %v", err)
	}
	defer unsub()

	<-inCooldown
	if err := eng.Cancel(context.Background(), job.ID); err != nil {
		t.Fatalf("Cancel during MarkCooldown returned error: %v", err)
	}

	var lastPhase domain.JobPhase
	for ev := range ch {
		lastPhase = ev.Phase
	}
	if lastPhase != domain.PhaseCanceled {
		t.Fatalf("subscriber channel did not close with PhaseCanceled, last=%s", lastPhase)
	}

	finalJob, err := eng.Get(job.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if finalJob.Phase != domain.PhaseCanceled {
		t.Fatalf("want PhaseCanceled, got %s", finalJob.Phase)
	}
	if adp.callsFor("acc-2") != (accountCallCounts{}) {
		t.Fatalf("acc-2 must not be attempted after cancel, got %+v", adp.callsFor("acc-2"))
	}
}
