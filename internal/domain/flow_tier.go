package domain

import (
	"fmt"
	"strconv"
	"strings"
)

// FlowTier 表示 Google Flow 账号的订阅等级，遵循严格偏序：Unknown < Free < Plus < Ult < Ultra。
type FlowTier string

const (
	FlowTierUnknown FlowTier = ""
	FlowTierFree    FlowTier = "Free"
	FlowTierPlus    FlowTier = "Plus"
	FlowTierUlt     FlowTier = "Ult"
	FlowTierUltra   FlowTier = "Ultra"
)

// ParseFlowTier 将上游 paygate 枚举、配置字符串或可读标签标准化为 FlowTier。
// 未识别或空值返回 (FlowTierUnknown, false)，绝不静默升级为高等级。
func ParseFlowTier(raw string) (FlowTier, bool) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return FlowTierUnknown, false
	}
	switch strings.ToUpper(cleaned) {
	case "FREE", "PAYGATE_TIER_NOT_PAID", "TIER_NOT_PAID", "NOT_PAID":
		return FlowTierFree, true
	case "PLUS", "PAYGATE_TIER_ONE", "TIER_ONE":
		return FlowTierPlus, true
	case "ULT", "PRO", "PAYGATE_TIER_TWO", "TIER_TWO":
		return FlowTierUlt, true
	case "ULTRA", "PAYGATE_TIER_TIER1P5", "PAYGATE_TIER_ONE_POINT_FIVE", "TIER1P5", "TIER_1P5":
		return FlowTierUltra, true
	default:
		return FlowTierUnknown, false
	}
}

// ParseFlowTierNumber 将 Flow batchexecute nzlxg 返回的数值等级枚举转换为 FlowTier。
func ParseFlowTierNumber(code int) (FlowTier, bool) {
	switch code {
	case 0, 3:
		return FlowTierFree, true
	case 1:
		return FlowTierPlus, true
	case 2:
		return FlowTierUlt, true
	case 8:
		return FlowTierUltra, true
	default:
		return FlowTierUnknown, false
	}
}

// Rank 返回用于偏序比较的等级序号：Unknown(0) < Free(1) < Plus(2) < Ult(3) < Ultra(4)。
func (t FlowTier) Rank() int {
	canonical, ok := ParseFlowTier(string(t))
	if !ok {
		return 0
	}
	switch canonical {
	case FlowTierFree:
		return 1
	case FlowTierPlus:
		return 2
	case FlowTierUlt:
		return 3
	case FlowTierUltra:
		return 4
	default:
		return 0
	}
}

// Canonical 返回标准化后的等级值，未知值归一为 FlowTierUnknown。
func (t FlowTier) Canonical() FlowTier {
	canonical, ok := ParseFlowTier(string(t))
	if !ok {
		return FlowTierUnknown
	}
	return canonical
}

// Display 返回用于日志与错误消息展示的可读等级文本。
func (t FlowTier) Display() string {
	if c := t.Canonical(); c != FlowTierUnknown {
		return string(c)
	}
	return "unknown"
}

// Satisfies 判断当前账号等级是否满足目标任务所需的最低等级。
// 无额外等级门槛（FlowTierUnknown 或 FlowTierFree）的请求允许基础/未同步账号执行；
// Plus / Ult / Ultra 高阶任务严格要求当前已同步等级 >= required。
func (t FlowTier) Satisfies(required FlowTier) bool {
	req := required.Canonical()
	if req == FlowTierUnknown || req == FlowTierFree {
		return true
	}
	return t.Rank() >= req.Rank()
}

// IsFlowZeroCreditJob 判断该任务是否属于 Flow Ult/Ultra 零积分图片生成任务。
// 仅当 provider 为 flow（忽略大小写与首尾空白）、kind 为 image 且等级满足 Ult/Ultra 时返回 true。
// Free、Plus、unknown 以及所有 video 任务严格返回 false。
func IsFlowZeroCreditJob(provider string, tier FlowTier, kind MediaKind) bool {
	return strings.EqualFold(strings.TrimSpace(provider), "flow") &&
		kind == MediaImage &&
		tier.Satisfies(FlowTierUlt)
}

// RequiredFlowTier 根据任务规格推导所需的最低 Flow 账号等级与可读原因。
// 无特殊等级门槛时返回 (FlowTierUnknown, "")。
func RequiredFlowTier(spec JobSpec) (FlowTier, string) {
	model := strings.ToLower(strings.TrimSpace(spec.Model))
	res := strings.ToLower(strings.TrimSpace(spec.Resolution))

	switch spec.Kind {
	case MediaImage:
		if res == "8k" || hasResolutionToken(model, "8k") {
			return FlowTierUltra, "8K image generation requires Flow tier Ultra"
		}
		if res == "4k" || hasResolutionToken(model, "4k") {
			return FlowTierUlt, "4K image generation requires Flow tier Ult or above"
		}
	case MediaVideo:
		if isOmni12FlashModel(model) {
			if dur, extended := resolveExtendedOmniDuration(spec, model); extended {
				if dur >= 11 && dur <= 15 {
					return FlowTierPlus, fmt.Sprintf("%ds omni-1.2-flash video generation requires Flow tier Plus or above", dur)
				}
				return FlowTierPlus, "11-15s omni-1.2-flash video generation requires Flow tier Plus or above"
			}
		}
	}
	return FlowTierUnknown, ""
}

func hasResolutionToken(lowerModel, token string) bool {
	return strings.HasSuffix(lowerModel, "-"+token) ||
		strings.HasSuffix(lowerModel, "_"+token) ||
		strings.Contains(lowerModel, "-"+token+"-") ||
		strings.Contains(lowerModel, "_"+token+"_")
}

func isOmni12FlashModel(lowerModel string) bool {
	switch lowerModel {
	case "omni-1.2-flash", "omni", "omni_portrait", "omni-portrait":
		return true
	}
	return strings.HasPrefix(lowerModel, "omni-1.2-flash-") ||
		strings.HasPrefix(lowerModel, "omni-1.2-flash_") ||
		strings.HasPrefix(lowerModel, "omni_1.2_flash") ||
		strings.HasPrefix(lowerModel, "omni_1_2_flash")
}

func resolveExtendedOmniDuration(spec JobSpec, lowerModel string) (int, bool) {
	dur := spec.DurationSec
	if dur == 0 && len(spec.Extra) > 0 {
		for _, key := range []string{"duration_sec", "durationSeconds", "duration_seconds", "duration"} {
			if raw := strings.TrimSpace(spec.Extra[key]); raw != "" {
				cleaned := strings.TrimSpace(strings.TrimRight(raw, "sS"))
				if n, err := strconv.Atoi(cleaned); err == nil && n > 0 {
					dur = n
					break
				}
			}
		}
	}
	if dur >= 11 && dur <= 15 {
		return dur, true
	}
	if dur > 0 && dur < 11 {
		return dur, false
	}
	for sec := 11; sec <= 15; sec++ {
		token := fmt.Sprintf("%ds", sec)
		if strings.HasSuffix(lowerModel, "-"+token) ||
			strings.HasSuffix(lowerModel, "_"+token) ||
			strings.Contains(lowerModel, "-"+token+"-") ||
			strings.Contains(lowerModel, "_"+token+"_") {
			return sec, true
		}
	}
	return 0, false
}
