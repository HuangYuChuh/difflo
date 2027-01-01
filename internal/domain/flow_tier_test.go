package domain

import "testing"

func TestFlowTierPartialOrderAndParsing(t *testing.T) {
	t.Parallel()

	ordered := []FlowTier{
		FlowTierUnknown,
		FlowTierFree,
		FlowTierPlus,
		FlowTierUlt,
		FlowTierUltra,
	}
	for i := 0; i < len(ordered)-1; i++ {
		if ordered[i].Rank() >= ordered[i+1].Rank() {
			t.Fatalf("expected %s(rank=%d) < %s(rank=%d)", ordered[i].Display(), ordered[i].Rank(), ordered[i+1].Display(), ordered[i+1].Rank())
		}
	}

	parseCases := []struct {
		raw    string
		want   FlowTier
		wantOK bool
	}{
		{"Free", FlowTierFree, true},
		{"PAYGATE_TIER_NOT_PAID", FlowTierFree, true},
		{"Plus", FlowTierPlus, true},
		{"PAYGATE_TIER_ONE", FlowTierPlus, true},
		{"Ult", FlowTierUlt, true},
		{"Pro", FlowTierUlt, true},
		{"PAYGATE_TIER_TWO", FlowTierUlt, true},
		{"Ultra", FlowTierUltra, true},
		{"PAYGATE_TIER_TIER1P5", FlowTierUltra, true},
		{"PAYGATE_TIER_ONE_POINT_FIVE", FlowTierUltra, true},
		{"", FlowTierUnknown, false},
		{"mystery_tier", FlowTierUnknown, false},
	}
	for _, tc := range parseCases {
		got, ok := ParseFlowTier(tc.raw)
		if got != tc.want || ok != tc.wantOK {
			t.Fatalf("ParseFlowTier(%q) = (%q, %v), want (%q, %v)", tc.raw, got, ok, tc.want, tc.wantOK)
		}
	}

	// 未同步/未知等级绝不能满足高等级门槛
	for _, high := range []FlowTier{FlowTierPlus, FlowTierUlt, FlowTierUltra} {
		if FlowTierUnknown.Satisfies(high) {
			t.Fatalf("unknown tier must never satisfy %s", high)
		}
		if FlowTier("unrecognized").Satisfies(high) {
			t.Fatalf("unrecognized tier must never satisfy %s", high)
		}
	}
	if !FlowTierUnknown.Satisfies(FlowTierUnknown) || !FlowTierUnknown.Satisfies(FlowTierFree) {
		t.Fatal("baseline free/unspecified requirement should permit default 1K/2K requests")
	}
	if !FlowTierUlt.Satisfies(FlowTierUlt) || !FlowTierUltra.Satisfies(FlowTierUlt) || FlowTierPlus.Satisfies(FlowTierUlt) {
		t.Fatal("Ult threshold satisfaction mismatch")
	}
	if !FlowTierUltra.Satisfies(FlowTierUltra) || FlowTierUlt.Satisfies(FlowTierUltra) {
		t.Fatal("Ultra threshold satisfaction mismatch")
	}
}

func TestRequiredFlowTierForJobSpec(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		spec     JobSpec
		wantTier FlowTier
	}{
		{
			name:     "1k_image_free",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image", Resolution: "1k"},
			wantTier: FlowTierUnknown,
		},
		{
			name:     "2k_image_free",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image-2k"},
			wantTier: FlowTierUnknown,
		},
		{
			name:     "4k_by_resolution",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image", Resolution: "4K"},
			wantTier: FlowTierUlt,
		},
		{
			name:     "4k_by_model_suffix",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image-landscape-4k"},
			wantTier: FlowTierUlt,
		},
		{
			name:     "8k_by_resolution",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image", Resolution: "8k"},
			wantTier: FlowTierUltra,
		},
		{
			name:     "8k_by_model_suffix",
			spec:     JobSpec{Kind: MediaImage, Model: "gemini-3.1-flash-image-square-8k"},
			wantTier: FlowTierUltra,
		},
		{
			name:     "omni_10s_no_elevated_tier",
			spec:     JobSpec{Kind: MediaVideo, Model: "omni-1.2-flash", DurationSec: 10},
			wantTier: FlowTierUnknown,
		},
		{
			name:     "omni_11s_requires_plus",
			spec:     JobSpec{Kind: MediaVideo, Model: "omni-1.2-flash", DurationSec: 11},
			wantTier: FlowTierPlus,
		},
		{
			name:     "omni_15s_extend_requires_plus",
			spec:     JobSpec{Kind: MediaVideo, Model: "omni-1.2-flash-extend", DurationSec: 15},
			wantTier: FlowTierPlus,
		},
		{
			name:     "omni_model_suffix_12s_requires_plus",
			spec:     JobSpec{Kind: MediaVideo, Model: "omni-1.2-flash-landscape-12s"},
			wantTier: FlowTierPlus,
		},
		{
			name:     "veo_12s_not_omni",
			spec:     JobSpec{Kind: MediaVideo, Model: "veo-3.1-lite", DurationSec: 12},
			wantTier: FlowTierUnknown,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, reason := RequiredFlowTier(tc.spec)
			if got != tc.wantTier {
				t.Fatalf("RequiredFlowTier(%+v) = (%q, %q), want %q", tc.spec, got, reason, tc.wantTier)
			}
			if tc.wantTier != FlowTierUnknown && reason == "" {
				t.Fatalf("expected non-empty reason for required tier %s", tc.wantTier)
			}
		})
	}
}
