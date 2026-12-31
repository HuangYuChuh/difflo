package ledger

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type reservationStatus string

const (
	statusActive    reservationStatus = "active"
	statusCommitted reservationStatus = "committed"
	statusReleased  reservationStatus = "released"
	statusExpired   reservationStatus = "expired"

	balanceEpsilon = 1e-9
)

var reservationSeq atomic.Uint64

type ledgerConfig struct {
	clock         func() time.Time
	reviewCharges chargeReview
}

// 按渠道保留未确认扣款。没有逐笔回执的渠道继续沿用原有的预占释放规则。
type chargeReview map[string]bool

// WithPendingChargeReview 指定释放名额后仍需核实未知扣款的渠道。
func WithPendingChargeReview(providers ...string) Option {
	return func(cfg *ledgerConfig) {
		cfg.reviewCharges = make(chargeReview, len(providers))
		for _, provider := range providers {
			cfg.reviewCharges[provider] = true
		}
	}
}

// Option 配置 MemoryLedger 或 SQLiteLedger 的可选运行参数。
type Option func(*ledgerConfig)

// WithClock 注入自定义时钟函数，用于确定性测试时间推进。
func WithClock(clock func() time.Time) Option {
	return func(cfg *ledgerConfig) {
		if clock != nil {
			cfg.clock = clock
		}
	}
}

func resolveConfig(opts []Option) ledgerConfig {
	cfg := ledgerConfig{
		clock: func() time.Time {
			return time.Now().UTC()
		},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

func normalizeTime(t time.Time) time.Time {
	if t.IsZero() {
		return time.Time{}
	}
	return t.Round(0).UTC()
}

func hasSufficientBalance(remaining, estimated float64) bool {
	return remaining+balanceEpsilon >= estimated
}

func sanitizeBalance(v float64) float64 {
	if v <= balanceEpsilon {
		return 0
	}
	if v < 1e9 {
		rounded := math.Round(v*1e9) / 1e9
		if math.Abs(v-rounded) <= 1e-11 {
			if rounded <= balanceEpsilon {
				return 0
			}
			return rounded
		}
	}
	return v
}

func newReservationID() (string, error) {
	var buf [12]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("ledger: generate reservation ID: %w", err)
	}
	seq := reservationSeq.Add(1)
	return fmt.Sprintf("res_%s_%d", hex.EncodeToString(buf[:]), seq), nil
}

func isValidCost(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

func validateMediaKind(kind domain.MediaKind) error {
	switch kind {
	case "", domain.MediaImage, domain.MediaVideo:
		return nil
	default:
		return fmt.Errorf("%w: unsupported media kind %q", ErrInvalidArgument, kind)
	}
}

func validateAccountState(state domain.AccountState) error {
	if strings.TrimSpace(state.ID) == "" {
		return fmt.Errorf("%w: account ID must not be empty", ErrInvalidArgument)
	}
	if state.MaxConcurrency < 0 {
		return fmt.Errorf("%w: max_concurrency must be >= 0", ErrInvalidArgument)
	}
	if state.ImageConcurrency < 0 {
		return fmt.Errorf("%w: image_concurrency must be >= 0", ErrInvalidArgument)
	}
	if state.VideoConcurrency < 0 {
		return fmt.Errorf("%w: video_concurrency must be >= 0", ErrInvalidArgument)
	}
	if state.ActiveSlots < 0 || state.ActiveImageSlots < 0 || state.ActiveVideoSlots < 0 {
		return fmt.Errorf("%w: active_slots must be >= 0", ErrInvalidArgument)
	}
	if state.ConsecutiveFailures < 0 {
		return fmt.Errorf("%w: consecutive_failures must be >= 0", ErrInvalidArgument)
	}
	seenBuckets := make(map[domain.BucketKind]struct{}, len(state.Buckets))
	for _, b := range state.Buckets {
		if strings.TrimSpace(string(b.Kind)) == "" {
			return fmt.Errorf("%w: bucket kind must not be empty", ErrInvalidArgument)
		}
		if _, dup := seenBuckets[b.Kind]; dup {
			return fmt.Errorf("%w: duplicate bucket kind %q", ErrInvalidArgument, b.Kind)
		}
		seenBuckets[b.Kind] = struct{}{}
		if !isValidCost(b.Remaining) {
			return fmt.Errorf("%w: bucket %q remaining must be finite and >= 0", ErrInvalidArgument, b.Kind)
		}
		if b.DailySoftLimit < 0 || b.DailyUsed < 0 {
			return fmt.Errorf("%w: bucket %q daily limits must be >= 0", ErrInvalidArgument, b.Kind)
		}
	}
	return nil
}

func validateAcquireArgs(accountID string, bucket domain.BucketKind, estimatedCost float64, leaseTTL time.Duration) error {
	if strings.TrimSpace(accountID) == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}
	if strings.TrimSpace(string(bucket)) == "" {
		return fmt.Errorf("%w: bucket kind must not be empty", ErrInvalidArgument)
	}
	if !isValidCost(estimatedCost) {
		return fmt.Errorf("%w: estimatedCost must be finite and >= 0", ErrInvalidArgument)
	}
	if leaseTTL <= 0 {
		return fmt.Errorf("%w: leaseTTL must be > 0", ErrInvalidArgument)
	}
	return nil
}

func validateActualCost(reservationID string, actualCost float64) error {
	if strings.TrimSpace(reservationID) == "" {
		return fmt.Errorf("%w: reservationID must not be empty", ErrInvalidArgument)
	}
	if !isValidCost(actualCost) {
		return fmt.Errorf("%w: actualCost must be finite and >= 0", ErrInvalidArgument)
	}
	return nil
}

func validateCooldownArgs(accountID string, duration time.Duration) error {
	if strings.TrimSpace(accountID) == "" {
		return fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}
	if duration <= 0 {
		return fmt.Errorf("%w: cooldown duration must be > 0", ErrInvalidArgument)
	}
	return nil
}

func cloneTimePtr(src *time.Time) *time.Time {
	if src == nil || src.IsZero() {
		return nil
	}
	copied := normalizeTime(*src)
	return &copied
}

func cloneSliceOrNil[T any](src []T) []T {
	if len(src) == 0 {
		return nil
	}
	return slices.Clone(src)
}

func cloneAccountState(src domain.AccountState) domain.AccountState {
	out := src
	out.Tier = src.Tier.Canonical()
	out.Email = strings.TrimSpace(src.Email)
	out.ProxyURL = vault.RedactURL(src.ProxyURL)
	out.DisabledReason = strings.TrimSpace(vault.Redact(src.DisabledReason))
	out.Capabilities.MediaKinds = cloneSliceOrNil(src.Capabilities.MediaKinds)
	out.Capabilities.Models = cloneSliceOrNil(src.Capabilities.Models)
	out.Capabilities.AspectRatios = cloneSliceOrNil(src.Capabilities.AspectRatios)
	out.Capabilities.Resolutions = cloneSliceOrNil(src.Capabilities.Resolutions)
	if len(src.Buckets) > 0 {
		out.Buckets = make([]domain.CreditBucket, len(src.Buckets))
		for i, b := range src.Buckets {
			out.Buckets[i] = b
			out.Buckets[i].Remaining = sanitizeBalance(b.Remaining)
			out.Buckets[i].ResetsAt = cloneTimePtr(b.ResetsAt)
		}
	} else {
		out.Buckets = nil
	}
	out.Health.CooldownUntil = cloneTimePtr(src.Health.CooldownUntil)
	return out
}
