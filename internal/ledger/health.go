package ledger

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const healthEWMAAlpha = 0.2

func validateRecordOutcomeArgs(accountID string, latency time.Duration) (time.Duration, error) {
	if strings.TrimSpace(accountID) == "" {
		return 0, fmt.Errorf("%w: accountID must not be empty", ErrAccountNotFound)
	}
	if latency < 0 {
		latency = 0
	}
	return latency, nil
}

func clampUnitInterval(v float64) float64 {
	if math.IsNaN(v) || v <= 0 {
		return 0
	}
	if v >= 1 {
		return 1
	}
	return v
}

func resolveUpsertHealthSamples(
	incoming domain.HealthSnapshot,
	hasExisting bool,
	existing domain.HealthSnapshot,
	existingSamples int64,
) int64 {
	if hasExisting &&
		incoming.SuccessRate == existing.SuccessRate &&
		incoming.EWMALatency == existing.EWMALatency &&
		existingSamples > 0 {
		return existingSamples
	}
	if incoming.SuccessRate > 0 || incoming.EWMALatency > 0 {
		return 1
	}
	return 0
}

func computeNextHealth(
	now time.Time,
	prev domain.HealthSnapshot,
	prevSamples int64,
	prevCooldownReason string,
	succeeded bool,
	latency time.Duration,
) (domain.HealthSnapshot, int64, string) {
	if latency < 0 {
		latency = 0
	}
	if prevSamples < 0 {
		prevSamples = 0
	}

	next := prev
	nextReason := prevCooldownReason

	sample := 0.0
	if succeeded {
		sample = 1.0
	}

	if prevSamples == 0 && prev.SuccessRate == 0 && prev.EWMALatency == 0 {
		next.SuccessRate = sample
	} else {
		rate := (1.0-healthEWMAAlpha)*prev.SuccessRate + healthEWMAAlpha*sample
		next.SuccessRate = clampUnitInterval(rate)
	}
	nextSamples := prevSamples
	if nextSamples < math.MaxInt64 {
		nextSamples++
	}

	if succeeded && latency > 0 {
		if prev.EWMALatency <= 0 {
			next.EWMALatency = latency
		} else {
			ewma := (1.0-healthEWMAAlpha)*float64(prev.EWMALatency) + healthEWMAAlpha*float64(latency)
			rounded := math.Round(ewma)
			if rounded >= float64(math.MaxInt64) {
				next.EWMALatency = time.Duration(math.MaxInt64)
			} else if math.IsNaN(rounded) || rounded <= 0 {
				next.EWMALatency = latency
			} else {
				next.EWMALatency = time.Duration(rounded)
			}
		}
	}

	if succeeded {
		cooldownActive := next.CooldownUntil != nil && now.Before(*next.CooldownUntil)
		if !cooldownActive && (next.RequiresProbe || next.CooldownUntil != nil || nextReason != "") {
			next.RequiresProbe = false
			next.CooldownUntil = nil
			nextReason = ""
		}
	}

	return next, nextSamples, nextReason
}
