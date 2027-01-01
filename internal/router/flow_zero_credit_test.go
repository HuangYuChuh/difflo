package router

import (
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestFlowZeroCreditRoutingMatrix(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC)
	tiers := []struct {
		tier    domain.FlowTier
		wantImg bool
	}{
		{domain.FlowTierUnknown, false},
		{domain.FlowTierFree, false},
		{domain.FlowTierPlus, false},
		{domain.FlowTierUlt, true},
		{domain.FlowTierUltra, true},
	}

	modes := []domain.RouteMode{
		domain.RouteSmartBurn,
		domain.RouteSmartValue,
		domain.RouteSmartFast,
		domain.RouteOrder,
	}

	for _, tc := range tiers {
		for _, kind := range []domain.MediaKind{domain.MediaImage, domain.MediaVideo} {
			want := tc.wantImg && kind == domain.MediaImage
			for _, mode := range modes {
				acc := domain.AccountState{
					ID:       "flow-acc",
					Provider: "flow",
					Tier:     tc.tier,
					Enabled:  true,
					Buckets: []domain.CreditBucket{
						{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true},
					},
					Capabilities: domain.CapabilitySet{
						MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
					},
				}
				spec := domain.JobSpec{Kind: kind, Model: "gemini-3.1-flash-image", RouteMode: mode}
				if kind == domain.MediaVideo {
					spec.Model = "veo-3.1-lite"
				}
				got := Plan(now, spec, []domain.AccountState{acc}, nil)
				if (len(got) > 0) != want {
					t.Fatalf("tier=%q kind=%q mode=%q remaining=0: got %d candidates, want eligible=%v",
						tc.tier, kind, mode, len(got), want)
				}
			}
		}
	}

	// Negative balance must never be treated as zero-credit eligible.
	negAcc := domain.AccountState{
		ID:       "flow-ult-neg",
		Provider: "flow",
		Tier:     domain.FlowTierUlt,
		Enabled:  true,
		Buckets: []domain.CreditBucket{
			{Kind: domain.BucketMonthlySub, Remaining: -1, KnownExact: true},
		},
		Capabilities: domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
	}
	if got := Plan(now, domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image"}, []domain.AccountState{negAcc}, nil); len(got) != 0 {
		t.Fatalf("expected negative balance Ult account to be rejected, got %+v", got)
	}

	// Zero-balance Ult must still respect concurrency, disabled, cooldown, and RequiresProbe gates.
	cd := now.Add(time.Minute)
	gated := []struct {
		name string
		mod  func(*domain.AccountState)
	}{
		{"disabled", func(a *domain.AccountState) { a.Enabled = false }},
		{"cooldown", func(a *domain.AccountState) { a.Health.CooldownUntil = &cd }},
		{"requires_probe", func(a *domain.AccountState) { a.Health.RequiresProbe = true }},
		{"image_concurrency_full", func(a *domain.AccountState) { a.ImageConcurrency = 1; a.ActiveImageSlots = 1 }},
		{"total_concurrency_full", func(a *domain.AccountState) { a.MaxConcurrency = 1; a.ActiveSlots = 1 }},
	}
	for _, g := range gated {
		t.Run(g.name, func(t *testing.T) {
			acc := domain.AccountState{
				ID:       "flow-ult-gated",
				Provider: "flow",
				Tier:     domain.FlowTierUlt,
				Enabled:  true,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true},
				},
				Capabilities: domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			}
			g.mod(&acc)
			if got := Plan(now, domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image"}, []domain.AccountState{acc}, nil); len(got) != 0 {
				t.Fatalf("gated account %s unexpectedly selected: %+v", g.name, got)
			}
		})
	}
}
