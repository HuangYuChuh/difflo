package domain

import "testing"

func TestIsFlowZeroCreditJob(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		provider string
		tier     FlowTier
		kind     MediaKind
		want     bool
	}{
		{"flow unknown image", "flow", FlowTierUnknown, MediaImage, false},
		{"flow free image", "flow", FlowTierFree, MediaImage, false},
		{"flow plus image", "flow", FlowTierPlus, MediaImage, false},
		{"flow ult image", "flow", FlowTierUlt, MediaImage, true},
		{"flow ultra image", "flow", FlowTierUltra, MediaImage, true},
		{"flow case-insensitive ult image", " FLOW ", FlowTier("pro"), MediaImage, true},
		{"flow unknown video", "flow", FlowTierUnknown, MediaVideo, false},
		{"flow free video", "flow", FlowTierFree, MediaVideo, false},
		{"flow plus video", "flow", FlowTierPlus, MediaVideo, false},
		{"flow ult video", "flow", FlowTierUlt, MediaVideo, false},
		{"flow ultra video", "flow", FlowTierUltra, MediaVideo, false},
		{"non-flow ult image", "kling", FlowTierUlt, MediaImage, false},
		{"empty provider ultra image", "", FlowTierUltra, MediaImage, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := IsFlowZeroCreditJob(tc.provider, tc.tier, tc.kind); got != tc.want {
				t.Fatalf("IsFlowZeroCreditJob(%q, %q, %q) = %v, want %v", tc.provider, tc.tier, tc.kind, got, tc.want)
			}
		})
	}
}
