package router

import (
	"math"
	"slices"
	"sort"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// Plan 根据任务规格、路由策略与账号快照，输出确定性的有序候选路由列表。
// 本函数无任何 I/O 与全局状态，便于全量单元测试覆盖。
func Plan(now time.Time, spec domain.JobSpec, accounts []domain.AccountState, probeGranted map[string]bool) []domain.RouteDecision {
	mode := spec.RouteMode
	if mode == "" {
		mode = domain.RouteSmartBurn
	}

	candidates := make([]domain.RouteDecision, 0, len(accounts))
	for _, acc := range accounts {
		if !isAccountUsable(now, spec, acc, probeGranted[acc.ID]) {
			continue
		}
		decision, ok := scoreAccount(now, mode, spec, acc, probeGranted[acc.ID])
		if !ok {
			continue
		}
		candidates = append(candidates, decision)
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].Score != candidates[j].Score {
			return candidates[i].Score > candidates[j].Score
		}
		return candidates[i].AccountID < candidates[j].AccountID
	})

	return candidates
}

// MatchesTarget 限定只有明确支持该操作的渠道才能接手，准备失败也不能切换到其他类型的生成。
func MatchesTarget(spec domain.JobSpec, acc domain.AccountState) bool {
	if spec.Draft != nil {
		return acc.Provider == "kling" && acc.ID == spec.Draft.AccountID &&
			spec.Kind == domain.MediaVideo && spec.Model == domain.KlingPreviewModel
	}
	if spec.Model == domain.KlingPreviewModel {
		return acc.Provider == "kling" && spec.Kind == domain.MediaVideo
	}
	_, klingTool := spec.Extra["kling_tool"]
	if spec.Kind == domain.MediaAudio && !slices.Contains(acc.Capabilities.MediaKinds, domain.MediaAudio) {
		return false
	}
	if klingTool || spec.Kind == domain.MediaAudio {
		return acc.Provider == "kling"
	}
	return true
}

func isAccountUsable(now time.Time, spec domain.JobSpec, acc domain.AccountState, probe bool) bool {
	if !acc.Enabled || acc.Capabilities.QueryOnly || !MatchesTarget(spec, acc) {
		return false
	}
	if acc.MaxConcurrency > 0 && acc.ActiveSlots >= acc.MaxConcurrency {
		return false
	}
	if acc.Health.CooldownUntil != nil && acc.Health.CooldownUntil.After(now) {
		return false
	}
	if acc.Health.RequiresProbe && !probe {
		return false
	}
	if !supportsSpec(acc.Capabilities, spec) {
		return false
	}
	return true
}

func supportsSpec(cap domain.CapabilitySet, spec domain.JobSpec) bool {
	if len(cap.MediaKinds) > 0 && !slices.Contains(cap.MediaKinds, spec.Kind) {
		return false
	}
	if spec.Model != "" && len(cap.Models) > 0 && !slices.Contains(cap.Models, spec.Model) {
		return false
	}
	if spec.AspectRatio != "" && len(cap.AspectRatios) > 0 && !slices.Contains(cap.AspectRatios, spec.AspectRatio) {
		return false
	}
	if spec.Resolution != "" && len(cap.Resolutions) > 0 && !slices.Contains(cap.Resolutions, spec.Resolution) {
		return false
	}
	if cap.MaxDurationSec > 0 && spec.DurationSec > cap.MaxDurationSec {
		return false
	}
	if cap.MaxReferences > 0 && len(spec.ReferenceIDs) > cap.MaxReferences {
		return false
	}
	return true
}

func scoreAccount(now time.Time, mode domain.RouteMode, spec domain.JobSpec, acc domain.AccountState, isProbe bool) (domain.RouteDecision, bool) {
	switch mode {
	case domain.RouteOrder:
		bucket, ok := pickFirstAvailableBucket(acc, spec.AllowRelax)
		if !ok {
			return domain.RouteDecision{}, false
		}
		return domain.RouteDecision{
			Provider:   acc.Provider,
			AccountID:  acc.ID,
			BucketKind: bucket.Kind,
			UseRelax:   bucket.Kind == domain.BucketRelaxFree,
			IsProbe:    isProbe,
			Score:      float64(100000 - acc.Priority),
			Reason:     "order_priority",
		}, true

	case domain.RouteSmartFast:
		bucket, ok := pickFirstAvailableBucket(acc, false)
		if !ok {
			return domain.RouteDecision{}, false
		}
		sr := math.Max(acc.Health.SuccessRate, 0.05)
		ewmaSec := math.Max(acc.Health.EWMALatency.Seconds(), 5.0)
		queuePenalty := 1.0 + 0.25*float64(max(acc.Health.QueueDepth, 0))
		score := (sr * sr) * (60.0 / ewmaSec) / queuePenalty
		return domain.RouteDecision{
			Provider:   acc.Provider,
			AccountID:  acc.ID,
			BucketKind: bucket.Kind,
			IsProbe:    isProbe,
			Score:      score,
			Reason:     "smart_fast_utility",
		}, true

	case domain.RouteSmartValue:
		return scoreByTier(now, acc, spec.AllowRelax, isProbe, []domain.BucketKind{
			domain.BucketRelaxFree,
			domain.BucketDailyFree,
			domain.BucketMonthlySub,
			domain.BucketPaygCash,
		}, "smart_value")

	default: // RouteSmartBurn
		return scoreByTier(now, acc, spec.AllowRelax, isProbe, []domain.BucketKind{
			domain.BucketDailyFree,
			domain.BucketMonthlySub,
			domain.BucketRelaxFree,
			domain.BucketPaygCash,
		}, "smart_burn")
	}
}

func scoreByTier(
	now time.Time,
	acc domain.AccountState,
	allowRelax bool,
	isProbe bool,
	order []domain.BucketKind,
	prefix string,
) (domain.RouteDecision, bool) {
	for idx, kind := range order {
		if kind == domain.BucketRelaxFree && (!allowRelax || !acc.Capabilities.SupportsRelax) {
			continue
		}
		bucket, ok := findUsableBucket(acc, kind)
		if !ok {
			continue
		}
		tierBase := float64((len(order) - idx) * 10000)
		urgency := bucketUrgency(now, bucket)
		slotBonus := 0.0
		if acc.MaxConcurrency > 0 {
			slotBonus = float64(acc.MaxConcurrency-acc.ActiveSlots) / float64(acc.MaxConcurrency)
		}
		return domain.RouteDecision{
			Provider:   acc.Provider,
			AccountID:  acc.ID,
			BucketKind: kind,
			UseRelax:   kind == domain.BucketRelaxFree,
			IsProbe:    isProbe,
			Score:      tierBase + urgency + slotBonus,
			Reason:     prefix + "_" + string(kind),
		}, true
	}
	return domain.RouteDecision{}, false
}

func pickFirstAvailableBucket(acc domain.AccountState, allowRelax bool) (domain.CreditBucket, bool) {
	for _, b := range acc.Buckets {
		if b.Kind == domain.BucketRelaxFree && (!allowRelax || !acc.Capabilities.SupportsRelax) {
			continue
		}
		if bucketHasAllowance(b) {
			return b, true
		}
	}
	return domain.CreditBucket{}, false
}

func findUsableBucket(acc domain.AccountState, kind domain.BucketKind) (domain.CreditBucket, bool) {
	for _, b := range acc.Buckets {
		if b.Kind == kind && bucketHasAllowance(b) {
			return b, true
		}
	}
	return domain.CreditBucket{}, false
}

func bucketHasAllowance(b domain.CreditBucket) bool {
	if b.Kind == domain.BucketRelaxFree {
		return true
	}
	if b.KnownExact {
		return b.Remaining > 0
	}
	if b.DailySoftLimit > 0 {
		return b.DailyUsed < b.DailySoftLimit
	}
	return true
}

func bucketUrgency(now time.Time, b domain.CreditBucket) float64 {
	if b.ResetsAt == nil || !b.KnownExact || b.Remaining <= 0 {
		return 0
	}
	hoursLeft := math.Max(b.ResetsAt.Sub(now).Hours(), 1.0)
	// 每小时需消耗的剩余积分越高，越应优先烧卡。
	return math.Min(b.Remaining/hoursLeft, 9000.0)
}
