package engine_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type fakeRateLimitErr struct {
	msg string
}

func (e fakeRateLimitErr) Error() string        { return e.msg }
func (e fakeRateLimitErr) IsRateLimited() bool  { return true }

func waitJobDone(t *testing.T, eng *engine.Engine, jobID string) engine.Job {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		j, err := eng.Get(jobID)
		if err == nil && (j.Phase == domain.PhaseSucceeded || j.Phase == domain.PhaseFailed || j.Phase == domain.PhaseCanceled) {
			return j
		}
		time.Sleep(5 * time.Millisecond)
	}
	j, _ := eng.Get(jobID)
	t.Fatalf("timed out waiting for job %s terminal phase; current=%+v", jobID, j)
	return engine.Job{}
}

func TestFlowTierZeroPenaltySkipAndExplicitRequiredTierErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sqll, err := ledger.NewSQLiteLedger(filepath.Join(t.TempDir(), "tier.db"))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	t.Cleanup(func() { _ = sqll.Close() })

	seedFlow := func(id string, tier domain.FlowTier, priority int) {
		t.Helper()
		if err := sqll.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       "flow",
			Alias:          id,
			Channel:        domain.ChannelWebSession,
			Tier:           tier,
			Enabled:        true,
			Priority:       priority,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds:  []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				Resolutions: []string{"1k", "2k", "4k", "8k"},
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true},
			},
			Health: domain.HealthSnapshot{SuccessRate: 0.95, EWMALatency: 100 * time.Millisecond},
		}); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", id, err)
		}
	}
	seedFlow("flow-free", domain.FlowTierFree, 10)
	seedFlow("flow-plus", domain.FlowTierPlus, 8)
	seedFlow("flow-ult", domain.FlowTierUlt, 5)

	adp := newScriptedAdapter("flow", domain.MediaImage, domain.MediaVideo)
	eng := engine.New(sqll, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
		PollInterval:    5 * time.Millisecond,
		PrepareCooldown: 10 * time.Minute,
	})
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	job4K, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-4k-ok",
		Kind:           domain.MediaImage,
		Model:          "imagen-4",
		Resolution:     "4k",
		Prompt:         "alpine sunset",
	})
	if err != nil {
		t.Fatalf("Submit 4K: %v", err)
	}
	done4K := waitJobDone(t, eng, job4K.ID)
	if done4K.Phase != domain.PhaseSucceeded || done4K.AccountID != "flow-ult" {
		t.Fatalf("expected 4K job routed to flow-ult, got phase=%s account=%s err=%s", done4K.Phase, done4K.AccountID, done4K.ErrorText)
	}

	jobVid, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-vid-12s",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash",
		DurationSec:    12,
		Prompt:         "waves on shore",
	})
	if err != nil {
		t.Fatalf("Submit 12s omni-1.2-flash: %v", err)
	}
	doneVid := waitJobDone(t, eng, jobVid.ID)
	if doneVid.Phase != domain.PhaseSucceeded || doneVid.AccountID != "flow-plus" {
		t.Fatalf("expected 12s omni-1.2-flash routed to highest-priority eligible flow-plus, got phase=%s account=%s", doneVid.Phase, doneVid.AccountID)
	}

	job8K, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-8k-missing",
		Kind:           domain.MediaImage,
		Model:          "imagen-4-8k",
		Prompt:         "glacier panorama",
	})
	if err != nil {
		t.Fatalf("Submit 8K: %v", err)
	}
	done8K := waitJobDone(t, eng, job8K.ID)
	if done8K.Phase != domain.PhaseFailed || done8K.ErrorCode != "insufficient_tier" {
		t.Fatalf("expected 8K job to fail with insufficient_tier, got phase=%s code=%s text=%q", done8K.Phase, done8K.ErrorCode, done8K.ErrorText)
	}
	if !strings.Contains(done8K.ErrorText, "Ultra") {
		t.Fatalf("expected 8K error message to name required tier Ultra, got %q", done8K.ErrorText)
	}

	snaps, err := sqll.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for _, acc := range snaps {
		if !acc.Enabled || acc.ConsecutiveFailures != 0 || acc.Health.CooldownUntil != nil || acc.Health.RequiresProbe {
			t.Fatalf("tier-skipped account %q received penalty: %+v", acc.ID, acc)
		}
		if acc.ID == "flow-free" && acc.Health.SuccessRate != 0.95 {
			t.Fatalf("flow-free health was mutated on tier skip: %v", acc.Health.SuccessRate)
		}
	}
}

func TestPrepareCandidateIneligibleZeroPenaltyAndRequiredTierError(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, domain.AccountState{
		ID:             "flow-stale",
		Provider:       "flow",
		Alias:          "stale",
		Channel:        domain.ChannelWebSession,
		Tier:           domain.FlowTierUlt,
		Enabled:        true,
		Priority:       5,
		MaxConcurrency: 1,
		Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		Health:         domain.HealthSnapshot{SuccessRate: 0.9, EWMALatency: 80 * time.Millisecond},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	adp := newScriptedAdapter("flow", domain.MediaImage)
	adp.prepareFn = func(_ context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
		return adapter.PreparedPayload{}, fmt.Errorf("%w: account %q downgraded to Plus; 4K image generation requires Flow tier Ult or above", adapter.ErrCandidateIneligible, accountID)
	}
	eng := engine.New(mem, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
		PollInterval:    5 * time.Millisecond,
		PrepareCooldown: 10 * time.Minute,
	})
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	job, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "idem-prep-ineligible",
		Kind:           domain.MediaImage,
		Model:          "nano-banana-2-4k",
		Prompt:         "forest mist",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	done := waitJobDone(t, eng, job.ID)
	if done.Phase != domain.PhaseFailed || done.ErrorCode != "insufficient_tier" || !strings.Contains(done.ErrorText, "Ult") {
		t.Fatalf("expected insufficient_tier naming Ult, got phase=%s code=%s text=%q", done.Phase, done.ErrorCode, done.ErrorText)
	}

	snaps, _ := mem.Snapshot(ctx)
	if !snaps[0].Enabled || snaps[0].ConsecutiveFailures != 0 || snaps[0].Health.CooldownUntil != nil || snaps[0].Health.SuccessRate != 0.9 {
		t.Fatalf("ErrCandidateIneligible must incur zero penalty, got %+v", snaps[0])
	}
}

func TestAutoDisableOnThreeFailuresOr429AndManualRecovery(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	sqll, err := ledger.NewSQLiteLedger(filepath.Join(t.TempDir(), "autostop.db"))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	t.Cleanup(func() { _ = sqll.Close() })

	proxySecret := fmt.Sprintf("%s://%s:%s@%s", "http", "puser", "ppass999", "127.0.0.1:9000")
	for _, id := range []string{"acc-flaky", "acc-429"} {
		if err := sqll.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       "flow",
			Alias:          id,
			Channel:        domain.ChannelWebSession,
			Tier:           domain.FlowTierUlt,
			ProxyURL:       proxySecret,
			Enabled:        true,
			Priority:       5,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 400, KnownExact: true}},
		}); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", id, err)
		}
	}

	var (
		cbMu       sync.Mutex
		disabledCB = make(map[string]string)
		failMode   sync.Map
	)
	adp := newScriptedAdapter("flow", domain.MediaImage)
	adp.submitFn = func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		mode, _ := failMode.Load(prepared.AccountID)
		switch mode {
		case "reject_502":
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: proxy %s returned 502", adapter.ErrSubmitRejectedBeforeCommit, proxySecret)
		case "rate_429":
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, fakeRateLimitErr{msg: "HTTP 429 rate limited via " + proxySecret})
		default:
			return adapter.UpstreamReceipt{
				Provider:      "flow",
				AccountID:     prepared.AccountID,
				UpstreamJobID: "ok-" + prepared.AccountID,
			}, nil
		}
	}

	eng := engine.New(sqll, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
		PollInterval:    5 * time.Millisecond,
		PrepareCooldown: 1 * time.Millisecond,
		OnAccountDisabled: func(accountID string, reason string) {
			cbMu.Lock()
			disabledCB[accountID] = reason
			cbMu.Unlock()
		},
	})
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	if err := sqll.DisableAccount(ctx, "acc-429", "hold for second phase"); err != nil {
		t.Fatalf("DisableAccount acc-429: %v", err)
	}

	failMode.Store("acc-flaky", "reject_502")
	for i := 1; i <= 2; i++ {
		j, _ := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "fail"})
		waitJobDone(t, eng, j.ID)
		time.Sleep(3 * time.Millisecond)
	}
	failMode.Store("acc-flaky", "ok")
	jOK, _ := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "recover"})
	if done := waitJobDone(t, eng, jOK.ID); done.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected recovery job to succeed and reset counter, got %+v", done)
	}

	failMode.Store("acc-flaky", "reject_502")
	for i := 1; i <= 3; i++ {
		j, _ := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "consecutive fail"})
		waitJobDone(t, eng, j.ID)
		time.Sleep(3 * time.Millisecond)
	}

	snaps, _ := sqll.Snapshot(ctx)
	var flakyState domain.AccountState
	for _, s := range snaps {
		if s.ID == "acc-flaky" {
			flakyState = s
		}
	}
	if flakyState.Enabled || flakyState.ConsecutiveFailures != 3 {
		t.Fatalf("expected acc-flaky auto-disabled after 3 consecutive failures, got %+v", flakyState)
	}
	if strings.Contains(flakyState.DisabledReason, "puser") || strings.Contains(flakyState.DisabledReason, "ppass999") {
		t.Fatalf("DisabledReason leaked proxy credentials: %q", flakyState.DisabledReason)
	}

	if err := sqll.EnableAccount(ctx, "acc-429"); err != nil {
		t.Fatalf("EnableAccount acc-429: %v", err)
	}
	failMode.Store("acc-429", "rate_429")
	j429, _ := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "hit 429"})
	waitJobDone(t, eng, j429.ID)

	snaps2, _ := sqll.Snapshot(ctx)
	var rateState domain.AccountState
	for _, s := range snaps2 {
		if s.ID == "acc-429" {
			rateState = s
		}
	}
	if rateState.Enabled || rateState.ConsecutiveFailures != 1 || !strings.Contains(rateState.DisabledReason, "429") {
		t.Fatalf("expected acc-429 immediately auto-disabled on 1st 429, got %+v", rateState)
	}
	if strings.Contains(rateState.DisabledReason, "puser") || strings.Contains(rateState.DisabledReason, "ppass999") {
		t.Fatalf("429 DisabledReason leaked proxy credentials: %q", rateState.DisabledReason)
	}

	cbMu.Lock()
	_, sawFlaky := disabledCB["acc-flaky"]
	_, saw429 := disabledCB["acc-429"]
	cbMu.Unlock()
	if !sawFlaky || !saw429 {
		t.Fatalf("expected OnAccountDisabled callbacks for both accounts, got %+v", disabledCB)
	}

	if err := sqll.EnableAccount(ctx, "acc-429"); err != nil {
		t.Fatalf("EnableAccount manual recovery: %v", err)
	}
	failMode.Store("acc-429", "ok")
	jRecovered, _ := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "after manual enable"})
	if done := waitJobDone(t, eng, jRecovered.ID); done.Phase != domain.PhaseSucceeded || done.AccountID != "acc-429" {
		t.Fatalf("expected manually re-enabled account to resume routing immediately, got %+v", done)
	}
}

func TestEngineSeparateImageAndVideoConcurrencyInParallel(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, domain.AccountState{
		ID:               "acc-dual",
		Provider:         "flow",
		Alias:            "dual",
		Channel:          domain.ChannelWebSession,
		Tier:             domain.FlowTierUlt,
		Enabled:          true,
		Priority:         1,
		MaxConcurrency:   0,
		ImageConcurrency: 1,
		VideoConcurrency: 1,
		Capabilities:     domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo}},
		Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	imgEntered := make(chan struct{})
	releaseImg := make(chan struct{})
	adp := newScriptedAdapter("flow", domain.MediaImage, domain.MediaVideo)
	adp.submitFn = func(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		if prepared.Params["prompt"] == "hold-image" {
			close(imgEntered)
			select {
			case <-releaseImg:
			case <-ctx.Done():
				return adapter.UpstreamReceipt{}, ctx.Err()
			}
		}
		return adapter.UpstreamReceipt{
			Provider:      "flow",
			AccountID:     prepared.AccountID,
			UpstreamJobID: "up-" + fmt.Sprint(prepared.Params["prompt"]),
		}, nil
	}

	eng := engine.New(mem, map[string]adapter.ProviderAdapter{"flow": adp}, engine.Config{
		PollInterval: 5 * time.Millisecond,
	})
	t.Cleanup(func() { _ = eng.Close(context.Background()) })

	jImg1, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "hold-image"})
	if err != nil {
		t.Fatalf("Submit image 1: %v", err)
	}
	<-imgEntered

	jImg2, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaImage, Model: "imagen-4", Prompt: "second-image"})
	if err != nil {
		t.Fatalf("Submit image 2: %v", err)
	}
	doneImg2 := waitJobDone(t, eng, jImg2.ID)
	if doneImg2.Phase != domain.PhaseFailed {
		t.Fatalf("expected second image blocked while image_concurrency=1 is full, got %+v", doneImg2)
	}

	jVid1, err := eng.Submit(ctx, domain.JobSpec{Kind: domain.MediaVideo, Model: "veo", Prompt: "parallel-video"})
	if err != nil {
		t.Fatalf("Submit video 1 while image 1 active: %v", err)
	}
	doneVid1 := waitJobDone(t, eng, jVid1.ID)
	if doneVid1.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected video 1 to succeed concurrently while image 1 holds image slot, got %+v", doneVid1)
	}

	close(releaseImg)
	doneImg1 := waitJobDone(t, eng, jImg1.ID)
	if doneImg1.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected image 1 to succeed after release, got %+v", doneImg1)
	}
}
