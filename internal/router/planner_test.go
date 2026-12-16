package router

import (
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestPlanSmartBurnPrefersExpiringDailyThenMonthlyThenPayg(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	dailyReset := now.Add(6 * time.Hour)
	soonMonthly := now.Add(24 * time.Hour)
	laterMonthly := now.Add(240 * time.Hour)

	accounts := []domain.AccountState{
		{
			ID:             "payg-1",
			Provider:       "kaienapi",
			Channel:        domain.ChannelOfficialAPI,
			Enabled:        true,
			MaxConcurrency: 10,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketPaygCash, Remaining: 500, KnownExact: true}},
		},
		{
			ID:             "kling-monthly-later",
			Provider:       "kling",
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 200, KnownExact: true, ResetsAt: &laterMonthly}},
		},
		{
			ID:             "kling-monthly-soon",
			Provider:       "kling",
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 200, KnownExact: true, ResetsAt: &soonMonthly}},
		},
		{
			ID:             "dreamina-daily",
			Provider:       "dreamina",
			Channel:        domain.ChannelOfficialCLI,
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketDailyFree, Remaining: 60, KnownExact: true, ResetsAt: &dailyReset}},
		},
	}

	plan := Plan(now, domain.JobSpec{
		Kind:      domain.MediaImage,
		RouteMode: domain.RouteSmartBurn,
	}, accounts, nil)

	if len(plan) != 4 {
		t.Fatalf("expected 4 candidates, got %d", len(plan))
	}
	wantOrder := []string{"dreamina-daily", "kling-monthly-soon", "kling-monthly-later", "payg-1"}
	for i, want := range wantOrder {
		if plan[i].AccountID != want {
			t.Errorf("position %d: want %s, got %s (reason=%s, score=%.2f)", i, want, plan[i].AccountID, plan[i].Reason, plan[i].Score)
		}
	}
}

func TestPlanSkipsFullSlotsAndCooldown(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	cooldown := now.Add(5 * time.Minute)

	accounts := []domain.AccountState{
		{
			ID:             "busy-acc",
			Provider:       "libtv",
			Enabled:        true,
			ActiveSlots:    2,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, DailySoftLimit: 300, DailyUsed: 10}},
		},
		{
			ID:             "cooling-acc",
			Provider:       "libtv",
			Enabled:        true,
			ActiveSlots:    0,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, DailySoftLimit: 300, DailyUsed: 10}},
			Health:         domain.HealthSnapshot{CooldownUntil: &cooldown},
		},
		{
			ID:             "ready-acc",
			Provider:       "libtv",
			Enabled:        true,
			ActiveSlots:    1,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, DailySoftLimit: 300, DailyUsed: 10}},
		},
	}

	plan := Plan(now, domain.JobSpec{
		Kind:      domain.MediaImage,
		RouteMode: domain.RouteSmartBurn,
	}, accounts, nil)

	if len(plan) != 1 || plan[0].AccountID != "ready-acc" {
		t.Fatalf("expected only ready-acc, got %+v", plan)
	}
}

func TestPlanSmartValueUsesRelaxWhenAllowed(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	accounts := []domain.AccountState{
		{
			ID:             "vidu-relax",
			Provider:       "vidu",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaVideo}, SupportsRelax: true},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketRelaxFree}},
		},
		{
			ID:             "kling-monthly",
			Provider:       "kling",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaVideo}},
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		},
	}

	plan := Plan(now, domain.JobSpec{
		Kind:       domain.MediaVideo,
		RouteMode:  domain.RouteSmartValue,
		AllowRelax: true,
	}, accounts, nil)

	if len(plan) != 2 || plan[0].AccountID != "vidu-relax" || !plan[0].UseRelax {
		t.Fatalf("expected vidu-relax first with UseRelax=true, got %+v", plan)
	}
}

func TestPlanFiltersByAspectRatioResolutionAndDuration(t *testing.T) {
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	accounts := []domain.AccountState{
		{
			ID:             "short-video",
			Provider:       "kling",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds:     []domain.MediaKind{domain.MediaVideo},
				AspectRatios:   []string{"16:9", "9:16"},
				Resolutions:    []string{"720p", "1080p"},
				MaxDurationSec: 5,
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		},
		{
			ID:             "wrong-ratio",
			Provider:       "vidu",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds:     []domain.MediaKind{domain.MediaVideo},
				AspectRatios:   []string{"1:1"},
				Resolutions:    []string{"1080p"},
				MaxDurationSec: 10,
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		},
		{
			ID:             "wrong-res",
			Provider:       "dreamina",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds:     []domain.MediaKind{domain.MediaVideo},
				AspectRatios:   []string{"16:9"},
				Resolutions:    []string{"720p"},
				MaxDurationSec: 10,
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		},
		{
			ID:             "matching-video",
			Provider:       "kling",
			Enabled:        true,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds:     []domain.MediaKind{domain.MediaVideo},
				AspectRatios:   []string{"16:9", "9:16"},
				Resolutions:    []string{"720p", "1080p"},
				MaxDurationSec: 10,
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		},
	}

	plan := Plan(now, domain.JobSpec{
		Kind:        domain.MediaVideo,
		AspectRatio: "16:9",
		Resolution:  "1080p",
		DurationSec: 10,
		RouteMode:   domain.RouteSmartBurn,
	}, accounts, nil)

	if len(plan) != 1 || plan[0].AccountID != "matching-video" {
		t.Fatalf("expected only matching-video, got %+v", plan)
	}
}
