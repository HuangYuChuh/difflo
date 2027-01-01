package engine

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultPrepareTimeout       = 30 * time.Second
	defaultSubmitTimeout        = 30 * time.Second
	defaultPollInterval         = 2 * time.Second
	defaultPollTimeout          = 5 * time.Minute
	defaultVideoPollTimeout     = 15 * time.Minute
	defaultReconcileTimeout     = 30 * time.Second
	defaultPersistTimeout       = 60 * time.Second
	defaultSettleTimeout        = 5 * time.Second
	defaultLeaseBuffer          = 1 * time.Minute
	defaultLeaseTTL             = 10 * time.Minute
	defaultPrepareCooldown      = 1 * time.Minute
	defaultThrottleCooldown     = 90 * time.Second
	defaultEstimatedCost        = 1.0
	defaultSubscriberBufferSize = 64
)

// MediaPersister 保存符合任务类型的媒体，并返回可长期访问的地址。
type MediaPersister func(ctx context.Context, kind domain.MediaKind, mediaURLs []string) ([]string, error)

// PersistJobMeta 携带落盘媒体时的上游渠道与回执归属元数据，用于区域感知代理选择与错误脱敏。
type PersistJobMeta struct {
	Provider      string
	AccountID     string
	UpstreamJobID string
}

type persistJobMetaKey struct{}

// WithPersistJobMeta 将任务渠道与回执元数据注入落盘上下文。
func WithPersistJobMeta(ctx context.Context, meta PersistJobMeta) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, persistJobMetaKey{}, meta)
}

// PersistJobMetaFromContext 从上下文读取任务渠道与回执元数据。
func PersistJobMetaFromContext(ctx context.Context) (PersistJobMeta, bool) {
	if ctx == nil {
		return PersistJobMeta{}, false
	}
	meta, ok := ctx.Value(persistJobMetaKey{}).(PersistJobMeta)
	return meta, ok
}

// Config 定义状态机超时、轮询间隔、租约与时钟等运行参数。
type Config struct {
	// JournalProviders 即使配置暂时缺失也须保留原任务，等待恢复提交日志。
	JournalProviders     map[string]bool
	LeaseTTL             time.Duration
	PrepareTimeout       time.Duration
	PollInterval         time.Duration
	PollTimeout          time.Duration
	VideoPollTimeout     time.Duration
	PollAttemptTimeout   time.Duration
	SubmitTimeout        time.Duration
	ReconcileTimeout     time.Duration
	PersistTimeout       time.Duration
	PrepareCooldown      time.Duration
	ThrottleCooldown     time.Duration
	SettleTimeout        time.Duration
	DefaultEstimatedCost float64
	SubscriberBufferSize int
	Clock                func() time.Time
	CostEstimator        func(spec domain.JobSpec, decision domain.RouteDecision) float64
	Store                JobStore
	ProbeGranter         func(now time.Time, accounts []domain.AccountState) map[string]bool
	// OnHealthRecordError 在账本健康度回写失败时接收已脱敏（vault.Redact）的错误副本。
	OnHealthRecordError func(jobID string, accountID string, err error)
	// OnAccountDisabled 在账号因连续失败或 429 自动停用时触发同步回调（原因已脱敏）。
	OnAccountDisabled func(accountID string, reason string)
	// MediaPersister 在任务进入 Succeeded 前将上游临时媒体落盘并替换为稳定访问地址。
	MediaPersister MediaPersister
}

// DefaultConfig 返回带安全超时与回退阈值的默认配置。
func DefaultConfig() Config {
	return Config{
		LeaseTTL:             max(defaultLeaseTTL, defaultPrepareTimeout+defaultSubmitTimeout+defaultVideoPollTimeout+defaultReconcileTimeout+defaultSettleTimeout+defaultLeaseBuffer),
		PrepareTimeout:       defaultPrepareTimeout,
		PollInterval:         defaultPollInterval,
		PollTimeout:          defaultPollTimeout,
		VideoPollTimeout:     defaultVideoPollTimeout,
		SubmitTimeout:        defaultSubmitTimeout,
		ReconcileTimeout:     defaultReconcileTimeout,
		PersistTimeout:       defaultPersistTimeout,
		PrepareCooldown:      defaultPrepareCooldown,
		ThrottleCooldown:     defaultThrottleCooldown,
		SettleTimeout:        defaultSettleTimeout,
		DefaultEstimatedCost: defaultEstimatedCost,
		SubscriberBufferSize: defaultSubscriberBufferSize,
		Clock:                time.Now,
	}
}

func normalizeConfig(cfg Config) Config {
	pollWasDefault := cfg.PollTimeout <= 0
	if cfg.PrepareTimeout <= 0 {
		cfg.PrepareTimeout = defaultPrepareTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = defaultPollTimeout
	}
	if cfg.VideoPollTimeout <= 0 {
		if pollWasDefault || cfg.PollTimeout >= defaultPollTimeout {
			cfg.VideoPollTimeout = max(cfg.PollTimeout, defaultVideoPollTimeout)
		} else {
			cfg.VideoPollTimeout = cfg.PollTimeout
		}
	}
	if cfg.SubmitTimeout <= 0 {
		cfg.SubmitTimeout = defaultSubmitTimeout
	}
	if cfg.ReconcileTimeout <= 0 {
		cfg.ReconcileTimeout = defaultReconcileTimeout
	}
	if cfg.PersistTimeout <= 0 {
		cfg.PersistTimeout = defaultPersistTimeout
	}
	if cfg.PrepareCooldown <= 0 {
		cfg.PrepareCooldown = defaultPrepareCooldown
	}
	if cfg.ThrottleCooldown <= 0 {
		cfg.ThrottleCooldown = defaultThrottleCooldown
	}
	if cfg.SettleTimeout <= 0 {
		cfg.SettleTimeout = defaultSettleTimeout
	}
	maxPollTimeout := max(cfg.PollTimeout, cfg.VideoPollTimeout)
	minSafeLease := cfg.PrepareTimeout + cfg.SubmitTimeout + maxPollTimeout + cfg.ReconcileTimeout + cfg.SettleTimeout + defaultLeaseBuffer
	if cfg.LeaseTTL <= 0 {
		cfg.LeaseTTL = max(defaultLeaseTTL, minSafeLease)
	} else if cfg.LeaseTTL < minSafeLease {
		cfg.LeaseTTL = minSafeLease
	}
	if !isFinitePositive(cfg.DefaultEstimatedCost) {
		cfg.DefaultEstimatedCost = defaultEstimatedCost
	}
	if cfg.SubscriberBufferSize <= 0 {
		cfg.SubscriberBufferSize = defaultSubscriberBufferSize
	}
	if cfg.Clock == nil {
		cfg.Clock = time.Now
	}
	if cfg.ProbeGranter == nil {
		cfg.ProbeGranter = DefaultProbeGranter
	}
	return cfg
}

// DefaultProbeGranter 为冷却期已结束且当前无活跃槽位的半开账号授予单槽探活许可。
func DefaultProbeGranter(now time.Time, accounts []domain.AccountState) map[string]bool {
	var granted map[string]bool
	for _, acc := range accounts {
		if !acc.Health.RequiresProbe {
			continue
		}
		if acc.Health.CooldownUntil != nil && acc.Health.CooldownUntil.After(now) {
			continue
		}
		if acc.ActiveSlots > 0 {
			continue
		}
		if granted == nil {
			granted = make(map[string]bool)
		}
		granted[acc.ID] = true
	}
	return granted
}

// Attempt 记录单次候选账号尝试的执行阶段与错误摘要。
type Attempt struct {
	Provider      string            `json:"provider"`
	AccountID     string            `json:"account_id"`
	BucketKind    domain.BucketKind `json:"bucket_kind"`
	ReservationID string            `json:"reservation_id,omitempty"`
	Stage         string            `json:"stage"`
	Error         string            `json:"error,omitempty"`
	StartedAt     time.Time         `json:"started_at"`
	FinishedAt    time.Time         `json:"finished_at,omitempty"`
}

// Job 表示异步任务在某一时刻的并发安全状态快照。
type Job struct {
	ID              string                   `json:"id"`
	Spec            domain.JobSpec           `json:"spec"`
	Phase           domain.JobPhase          `json:"phase"`
	Provider        string                   `json:"provider,omitempty"`
	AccountID       string                   `json:"account_id,omitempty"`
	BucketKind      domain.BucketKind        `json:"bucket_kind,omitempty"`
	ReservationID   string                   `json:"reservation_id,omitempty"`
	SubmitAttempted bool                     `json:"submit_attempted,omitempty"`
	Receipt         *adapter.UpstreamReceipt `json:"receipt,omitempty"`
	Progress        int                      `json:"progress"`
	MediaURLs       []string                 `json:"media_urls,omitempty"`
	ErrorCode       string                   `json:"error_code,omitempty"`
	ErrorText       string                   `json:"error_text,omitempty"`
	CreditCost      float64                  `json:"credit_cost,omitempty"`
	Accounting      *domain.CreditAccounting `json:"accounting,omitempty"`
	Attempts        []Attempt                `json:"attempts,omitempty"`
	CreatedAt       time.Time                `json:"created_at"`
	UpdatedAt       time.Time                `json:"updated_at"`
}

// ReportedAccounting 保留旧回执确认的零费用，未确认时不从账本的数值反推。
func (j Job) ReportedAccounting() *domain.CreditAccounting {
	if r := j.Receipt; r != nil && r.CreditCostKnown {
		return domain.OfficialCredits(r.CreditCost)
	}
	if j.Accounting == nil && (j.Receipt != nil || j.SubmitAttempted) {
		switch j.Phase {
		case domain.PhaseCommitted, domain.PhaseRunning, domain.PhaseReconciling:
			return &domain.CreditAccounting{Status: domain.CreditPendingReview, Reason: "awaiting_completion"}
		case domain.PhaseCanceled, domain.PhaseFailed:
			reason := "task_interrupted"
			if j.Receipt == nil {
				reason = "submit_uncertain"
			}
			return &domain.CreditAccounting{Status: domain.CreditPendingReview, Reason: reason}
		}
	}
	return j.Accounting.Clone()
}

// Event 表示任务状态阶段迁移或进度变化事件。
type Event struct {
	JobID      string                   `json:"job_id"`
	Phase      domain.JobPhase          `json:"phase"`
	Provider   string                   `json:"provider,omitempty"`
	AccountID  string                   `json:"account_id,omitempty"`
	Progress   int                      `json:"progress"`
	MediaURLs  []string                 `json:"media_urls,omitempty"`
	ErrorCode  string                   `json:"error_code,omitempty"`
	ErrorText  string                   `json:"error_text,omitempty"`
	CreditCost float64                  `json:"credit_cost,omitempty"`
	Accounting *domain.CreditAccounting `json:"accounting,omitempty"`
	Timestamp  time.Time                `json:"timestamp"`
}

func isTerminalPhase(phase domain.JobPhase) bool {
	switch phase {
	case domain.PhaseSucceeded, domain.PhaseFailed, domain.PhaseCanceled:
		return true
	default:
		return false
	}
}

func isFinitePositive(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v > 0
}

func isFiniteNonNegative(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) && v >= 0
}

func validateAndCloneSpec(spec domain.JobSpec) (domain.JobSpec, error) {
	switch spec.Kind {
	case domain.MediaImage, domain.MediaVideo:
	case domain.MediaAudio:
		if err := spec.ValidateAudio(); err != nil {
			return domain.JobSpec{}, fmt.Errorf("%w: %w", ErrInvalidJobSpec, err)
		}
	default:
		return domain.JobSpec{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidJobSpec, spec.Kind)
	}
	if d := spec.Draft; d != nil {
		if d.JobID == "" || d.TraceID == "" || d.AccountID == "" || spec.IdempotencyKey != d.FinalKey() ||
			spec.Kind != domain.MediaVideo || spec.Model != domain.KlingPreviewModel || spec.Prompt != "" ||
			len(spec.Extra) != 0 || len(spec.ReferenceIDs) != 0 || spec.Resolution != "" ||
			spec.DurationSec != 0 || spec.AspectRatio != "" || spec.AllowRelax {
			return domain.JobSpec{}, fmt.Errorf("%w: invalid draft finalization", ErrInvalidJobSpec)
		}
	} else if strings.HasPrefix(strings.TrimSpace(spec.IdempotencyKey), domain.FinalKeyPrefix) {
		return domain.JobSpec{}, fmt.Errorf("%w: reserved finalization key", ErrInvalidJobSpec)
	} else if strings.TrimSpace(spec.Prompt) == "" {
		return domain.JobSpec{}, fmt.Errorf("%w: prompt must not be empty", ErrInvalidJobSpec)
	}
	if spec.DurationSec < 0 {
		return domain.JobSpec{}, fmt.Errorf("%w: duration_sec must not be negative", ErrInvalidJobSpec)
	}
	if spec.N < 0 {
		return domain.JobSpec{}, fmt.Errorf("%w: n must not be negative", ErrInvalidJobSpec)
	}

	cloned := spec
	cloned.Draft = spec.Draft.Clone()
	cloned.ReferenceIDs = slices.Clone(spec.ReferenceIDs)
	cloned.Extra = maps.Clone(spec.Extra)
	return cloned, nil
}

func cloneJob(src Job) Job {
	dst := src
	dst.Spec.Draft = src.Spec.Draft.Clone()
	dst.Spec.ReferenceIDs = slices.Clone(src.Spec.ReferenceIDs)
	dst.Spec.Extra = maps.Clone(src.Spec.Extra)
	if src.Receipt != nil {
		receiptCopy := *src.Receipt
		dst.Receipt = &receiptCopy
	}
	dst.Accounting = src.Accounting.Clone()
	dst.MediaURLs = slices.Clone(src.MediaURLs)
	dst.Attempts = slices.Clone(src.Attempts)
	return dst
}

func cloneEvent(src Event) Event {
	dst := src
	dst.MediaURLs = slices.Clone(src.MediaURLs)
	dst.Accounting = src.Accounting.Clone()
	return dst
}

var idSeq atomic.Uint64

func generateUniqueID(prefix string) string {
	var raw [12]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return fmt.Sprintf("%s_%s_%d", prefix, hex.EncodeToString(raw[:]), idSeq.Add(1))
	}
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), idSeq.Add(1))
}

func sanitizeErrorText(msg string) string {
	return vault.Redact(msg)
}

func clampProgress(progress int) int {
	if progress < 0 {
		return 0
	}
	if progress > 100 {
		return 100
	}
	return progress
}
