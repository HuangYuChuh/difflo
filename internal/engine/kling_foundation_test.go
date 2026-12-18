package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestCandidateIneligibleSkipsWithoutCooldownAndAcceptsLowCostImage(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	realLedger := ledger.NewMemoryLedger()

	for idx, id := range []string{"kling-low-tier", "kling-full-tier"} {
		if err := realLedger.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       "kling",
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			Priority:       idx + 1,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketMonthlySub, Remaining: 30, KnownExact: true},
			},
			Health: domain.HealthSnapshot{SuccessRate: 1.0, EWMALatency: time.Second},
		}); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", id, err)
		}
	}

	adp := newScriptedAdapter("kling")
	adp.prepareFn = func(_ context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
		if accountID == "kling-low-tier" && spec.Kind == domain.MediaVideo {
			return adapter.PreparedPayload{}, fmt.Errorf("%w: model kling-v2-master beta not granted", adapter.ErrCandidateIneligible)
		}
		return adapter.PreparedPayload{
			Provider:  "kling",
			AccountID: accountID,
			Params:    map[string]any{"kind": string(spec.Kind)},
		}, nil
	}
	adp.pollFn = func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		cost := 2.0
		if strings.Contains(receipt.AccountID, "full") {
			cost = 10.0
		}
		return adapter.UpstreamStatus{
			Phase:           domain.PhaseSucceeded,
			Progress:        100,
			MediaURLs:       []string{"/v1/media/files/ok.mp4"},
			CreditCost:      cost,
			CreditCostKnown: true,
		}, nil
	}

	cfg := fastTestConfig()
	cfg.PrepareCooldown = 5 * time.Minute
	cfg.DefaultEstimatedCost = 2.0
	eng := engine.New(realLedger, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(ctx) }()

	videoJob, err := eng.Submit(ctx, domain.JobSpec{
		Kind:      domain.MediaVideo,
		Prompt:    "aerial mountains",
		RouteMode: domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit video: %v", err)
	}
	finalVideo := waitTerminalJob(t, eng, videoJob.ID)
	if finalVideo.Phase != domain.PhaseSucceeded || finalVideo.AccountID != "kling-full-tier" {
		t.Fatalf("expected video failover to kling-full-tier, got %+v", finalVideo)
	}

	snaps, err := realLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	for _, acc := range snaps {
		if acc.ID == "kling-low-tier" {
			if acc.Health.CooldownUntil != nil || acc.Health.RequiresProbe {
				t.Fatalf("ErrCandidateIneligible must not trigger cooldown or probe: %+v", acc.Health)
			}
			if acc.Health.SuccessRate != 1.0 {
				t.Fatalf("ErrCandidateIneligible must not penalize EWMA SuccessRate: got %v, want 1.0", acc.Health.SuccessRate)
			}
			if acc.Buckets[0].Remaining != 30 {
				t.Fatalf("expected full hold refund on ineligible skip: got %v, want 30", acc.Buckets[0].Remaining)
			}
		}
	}

	// 验证刚因无视频灰度跳过的低门槛账号可立即承接低成本生图任务。
	imgJob, err := eng.Submit(ctx, domain.JobSpec{
		Kind:      domain.MediaImage,
		Prompt:    "minimalist icon",
		RouteMode: domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit image: %v", err)
	}
	finalImg := waitTerminalJob(t, eng, imgJob.ID)
	if finalImg.Phase != domain.PhaseSucceeded || finalImg.AccountID != "kling-low-tier" {
		t.Fatalf("expected kling-low-tier to immediately serve low-cost image, got %+v", finalImg)
	}
}

func TestSubmitRejectedBeforeCommitFailsOverWithoutReconcile(t *testing.T) {
	t.Parallel()

	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("kling-1", "kling", 1, domain.BucketMonthlySub, 100),
		makeTestAccount("kling-2", "kling", 2, domain.BucketMonthlySub, 100),
	)

	adp := newScriptedAdapter("kling")
	adp.submitFn = func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
		if prepared.AccountID == "kling-1" {
			return adapter.UpstreamReceipt{}, fmt.Errorf(
				"%w: synchronous upstream rejection before task creation (Authorization: Bearer secret_submit_tok_777)",
				adapter.ErrSubmitRejectedBeforeCommit,
			)
		}
		return adapter.UpstreamReceipt{
			Provider:      "kling",
			AccountID:     prepared.AccountID,
			UpstreamJobID: "kling-task-200",
		}, nil
	}
	adp.reconcileFn = func(_ context.Context, accountID string, _ string) (adapter.UpstreamStatus, error) {
		t.Errorf("Reconcile must never be invoked on ErrSubmitRejectedBeforeCommit (called for %s)", accountID)
		return adapter.UpstreamStatus{}, errors.New("unexpected reconcile")
	}
	adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
		return adapter.UpstreamStatus{
			Phase:           domain.PhaseSucceeded,
			Progress:        100,
			MediaURLs:       []string{"/v1/media/files/kling2.mp4"},
			CreditCost:      10,
			CreditCostKnown: true,
		}, nil
	}

	eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:      domain.MediaVideo,
		Prompt:    "golden retriever running on beach",
		RouteMode: domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.AccountID != "kling-2" {
		t.Fatalf("expected failover to kling-2 and PhaseSucceeded, got %+v", finalJob)
	}
	if adp.callsFor("kling-1").Reconcile != 0 {
		t.Fatalf("expected 0 Reconcile calls on kling-1, got %d", adp.callsFor("kling-1").Reconcile)
	}
	if got := led.accountRemaining("kling-1", domain.BucketMonthlySub); got != 100 {
		t.Fatalf("expected kling-1 full refund to 100, got %v", got)
	}
	if got := led.accountRemaining("kling-2", domain.BucketMonthlySub); got != 90 {
		t.Fatalf("expected kling-2 settled to 90, got %v", got)
	}
	if len(finalJob.Attempts) != 2 || strings.Contains(finalJob.Attempts[0].Error, "secret_submit_tok_777") {
		t.Fatalf("expected 2 redacted attempts, got %+v", finalJob.Attempts)
	}
	cooldowns := led.cooldownHistory()
	if len(cooldowns) != 1 || cooldowns[0].AccountID != "kling-1" || strings.Contains(cooldowns[0].Reason, "secret_submit_tok_777") {
		t.Fatalf("expected redacted cooldown on kling-1, got %+v", cooldowns)
	}
}

func TestZeroCreditCostKnownExactSettlementAndVideoPollTimeout(t *testing.T) {
	t.Parallel()

	t.Run("credit_cost_zero_with_known_flag_commits_zero", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.DefaultEstimatedCost = 15.0
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("kling-promo", "kling", 1, domain.BucketMonthlySub, 100),
		)

		adp := newScriptedAdapter("kling")
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{
				Phase:           domain.PhaseSucceeded,
				Progress:        100,
				MediaURLs:       []string{"/v1/media/files/free-promo.mp4"},
				CreditCost:      0,
				CreditCostKnown: true,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaVideo,
			Prompt: "free promo generation",
		})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded || finalJob.CreditCost != 0 {
			t.Fatalf("expected PhaseSucceeded with CreditCost=0, got %+v", finalJob)
		}
		if got := led.accountRemaining("kling-promo", domain.BucketMonthlySub); got != 100 {
			t.Fatalf("expected 0.0 credit deduction (remaining=100), got %v", got)
		}
	})

	t.Run("default_video_poll_timeout_15m_raises_min_safe_lease_and_separates_image_vs_video", func(t *testing.T) {
		defCfg := engine.DefaultConfig()
		if defCfg.PollTimeout != 5*time.Minute || defCfg.VideoPollTimeout != 15*time.Minute {
			t.Fatalf("unexpected DefaultConfig poll timeouts: image=%v video=%v", defCfg.PollTimeout, defCfg.VideoPollTimeout)
		}
		if defCfg.LeaseTTL < 16*time.Minute {
			t.Fatalf("expected DefaultConfig LeaseTTL raised above 15m video poll window, got %v", defCfg.LeaseTTL)
		}

		cfg := fastTestConfig()
		cfg.PollInterval = 4 * time.Millisecond
		cfg.PollTimeout = 15 * time.Millisecond
		cfg.VideoPollTimeout = 150 * time.Millisecond
		cfg.LeaseTTL = 10 * time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-vid", "kling", 1, domain.BucketMonthlySub, 100),
		)

		var videoPolls atomic.Int32
		adp := newScriptedAdapter("kling")
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if videoPolls.Add(1) < 8 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 50}, nil
			}
			return adapter.UpstreamStatus{
				Phase:           domain.PhaseSucceeded,
				Progress:        100,
				MediaURLs:       []string{"/v1/media/files/long-video.mp4"},
				CreditCost:      10,
				CreditCostKnown: true,
			}, nil
		}
		adp.reconcileFn = func(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{}, errors.New("video should not time out into reconcile within VideoPollTimeout")
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaVideo,
			Prompt: "long video within VideoPollTimeout",
		})
		if err != nil {
			t.Fatalf("Submit: %v", err)
		}
		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("expected video to succeed within VideoPollTimeout without reconcile, got %+v", finalJob)
		}
		snaps := led.reservationSnapshot()
		if len(snaps) != 1 || snaps[0].res.ExpiresAt.Sub(snaps[0].res.ReservedAt) < cfg.VideoPollTimeout {
			t.Fatalf("expected reservation LeaseTTL auto-raised above VideoPollTimeout")
		}
	})
}
