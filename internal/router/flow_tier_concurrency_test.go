package router

import (
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func makeFlowPoolAccount(id string, tier domain.FlowTier, priority int) domain.AccountState {
	return domain.AccountState{
		ID:       id,
		Provider: "flow",
		Alias:    id,
		Tier:     tier,
		Channel:  domain.ChannelWebSession,
		Enabled:  true,
		Priority: priority,
		Capabilities: domain.CapabilitySet{
			MediaKinds:  []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
			Models:      []string{"gemini-3.1-flash-image", "gemini-3.1-flash-image-2k", "gemini-3.1-flash-image-4k", "gemini-3.1-flash-image-8k", "omni-1.2-flash"},
			Resolutions: []string{"1k", "2k", "4k", "8k"},
		},
		Buckets: []domain.CreditBucket{
			{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true},
		},
		Health: domain.HealthSnapshot{
			SuccessRate: 1.0,
			EWMALatency: 10 * time.Second,
		},
	}
}

func TestPlanFiltersFlowAccountsByTierPartialOrder(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)
	pool := []domain.AccountState{
		makeFlowPoolAccount("01-unsynced", domain.FlowTierUnknown, 1),
		makeFlowPoolAccount("02-free", domain.FlowTierFree, 2),
		makeFlowPoolAccount("03-plus", domain.FlowTierPlus, 3),
		makeFlowPoolAccount("04-ult", domain.FlowTierUlt, 4),
		makeFlowPoolAccount("05-ultra", domain.FlowTierUltra, 5),
	}

	// 1K/2K image allows all enabled Flow accounts.
	got2K := Plan(now, domain.JobSpec{
		Kind:       domain.MediaImage,
		Model:      "gemini-3.1-flash-image",
		Resolution: "2k",
		RouteMode:  domain.RouteOrder,
	}, pool, nil)
	if len(got2K) != 5 {
		t.Fatalf("expected all 5 Flow accounts eligible for 2K, got %d: %+v", len(got2K), got2K)
	}

	// 4K image requires Ult or above (only 04-ult and 05-ultra).
	got4K := Plan(now, domain.JobSpec{
		Kind:       domain.MediaImage,
		Model:      "gemini-3.1-flash-image",
		Resolution: "4k",
		RouteMode:  domain.RouteOrder,
	}, pool, nil)
	if len(got4K) != 2 || got4K[0].AccountID != "04-ult" || got4K[1].AccountID != "05-ultra" {
		t.Fatalf("expected [04-ult, 05-ultra] for 4K image, got %+v", got4K)
	}

	// 8K image requires Ultra (only 05-ultra).
	got8K := Plan(now, domain.JobSpec{
		Kind:      domain.MediaImage,
		Model:     "gemini-3.1-flash-image-8k",
		RouteMode: domain.RouteOrder,
	}, pool, nil)
	if len(got8K) != 1 || got8K[0].AccountID != "05-ultra" {
		t.Fatalf("expected [05-ultra] for 8K image, got %+v", got8K)
	}

	// 11-15s omni-1.2-flash video requires Plus or above (03-plus, 04-ult, 05-ultra).
	gotOmni12s := Plan(now, domain.JobSpec{
		Kind:        domain.MediaVideo,
		Model:       "omni-1.2-flash",
		DurationSec: 12,
		RouteMode:   domain.RouteOrder,
	}, pool, nil)
	if len(gotOmni12s) != 3 || gotOmni12s[0].AccountID != "03-plus" || gotOmni12s[1].AccountID != "04-ult" || gotOmni12s[2].AccountID != "05-ultra" {
		t.Fatalf("expected [03-plus, 04-ult, 05-ultra] for 12s omni-1.2-flash, got %+v", gotOmni12s)
	}

	// 10s omni-1.2-flash video has no elevated tier gate.
	gotOmni10s := Plan(now, domain.JobSpec{
		Kind:        domain.MediaVideo,
		Model:       "omni-1.2-flash",
		DurationSec: 10,
		RouteMode:   domain.RouteOrder,
	}, pool, nil)
	if len(gotOmni10s) != 5 {
		t.Fatalf("expected all 5 Flow accounts eligible for 10s omni-1.2-flash, got %d", len(gotOmni10s))
	}
}

func TestPlanSeparatesImageAndVideoConcurrencyLimits(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 31, 11, 0, 0, 0, time.UTC)

	// Account configured with image_concurrency=1, video_concurrency=1, max_concurrency=0 (unset).
	// Currently running 1 image job -> ActiveSlots=1, ActiveImageSlots=1, ActiveVideoSlots=0.
	acc := makeFlowPoolAccount("flow-split", domain.FlowTierUltra, 1)
	acc.MaxConcurrency = 0
	acc.ImageConcurrency = 1
	acc.VideoConcurrency = 1
	acc.ActiveSlots = 1
	acc.ActiveImageSlots = 1
	acc.ActiveVideoSlots = 0

	// Second image request is blocked by ImageConcurrency=1.
	imgPlan := Plan(now, domain.JobSpec{
		Kind:  domain.MediaImage,
		Model: "gemini-3.1-flash-image",
	}, []domain.AccountState{acc}, nil)
	if len(imgPlan) != 0 {
		t.Fatalf("expected 0 candidates when image_concurrency=1 is full, got %+v", imgPlan)
	}

	// Video request is NOT blocked because ActiveVideoSlots=0 < VideoConcurrency=1.
	vidPlan := Plan(now, domain.JobSpec{
		Kind:        domain.MediaVideo,
		Model:       "omni-1.2-flash",
		DurationSec: 12,
	}, []domain.AccountState{acc}, nil)
	if len(vidPlan) != 1 || vidPlan[0].AccountID != "flow-split" {
		t.Fatalf("expected video job allowed while image slot is full, got %+v", vidPlan)
	}

	// Reverse: 1 video in flight does NOT block image request.
	acc.ActiveImageSlots = 0
	acc.ActiveVideoSlots = 1
	imgPlan2 := Plan(now, domain.JobSpec{
		Kind:  domain.MediaImage,
		Model: "gemini-3.1-flash-image",
	}, []domain.AccountState{acc}, nil)
	if len(imgPlan2) != 1 || imgPlan2[0].AccountID != "flow-split" {
		t.Fatalf("expected image job allowed while video slot is full, got %+v", imgPlan2)
	}
	vidPlan2 := Plan(now, domain.JobSpec{
		Kind:        domain.MediaVideo,
		Model:       "omni-1.2-flash",
		DurationSec: 12,
	}, []domain.AccountState{acc}, nil)
	if len(vidPlan2) != 0 {
		t.Fatalf("expected 0 candidates when video_concurrency=1 is full, got %+v", vidPlan2)
	}

	// When explicit MaxConcurrency=1 is ALSO set, total ActiveSlots=1 caps both kinds.
	acc.MaxConcurrency = 1
	if got := Plan(now, domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image"}, []domain.AccountState{acc}, nil); len(got) != 0 {
		t.Fatalf("expected explicit max_concurrency=1 to cap total active slots, got %+v", got)
	}
}
