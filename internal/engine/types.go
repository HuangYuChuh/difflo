package engine

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	defaultPrepareTimeout       = 30 * time.Second
	defaultSubmitTimeout        = 30 * time.Second
	defaultPollInterval         = 2 * time.Second
	defaultPollTimeout          = 5 * time.Minute
	defaultReconcileTimeout     = 30 * time.Second
	defaultSettleTimeout        = 5 * time.Second
	defaultLeaseBuffer          = 1 * time.Minute
	defaultLeaseTTL             = 10 * time.Minute
	defaultPrepareCooldown      = 1 * time.Minute
	defaultEstimatedCost        = 1.0
	defaultSubscriberBufferSize = 64
)

// Config 定义状态机超时、轮询间隔、租约与时钟等运行参数。
type Config struct {
	LeaseTTL             time.Duration
	PrepareTimeout       time.Duration
	PollInterval         time.Duration
	PollTimeout          time.Duration
	PollAttemptTimeout   time.Duration
	SubmitTimeout        time.Duration
	ReconcileTimeout     time.Duration
	PrepareCooldown      time.Duration
	SettleTimeout        time.Duration
	DefaultEstimatedCost float64
	SubscriberBufferSize int
	Clock                func() time.Time
	CostEstimator        func(spec domain.JobSpec, decision domain.RouteDecision) float64
	ProbeGranter         func(now time.Time, accounts []domain.AccountState) map[string]bool
}

// DefaultConfig 返回带安全超时与回退阈值的默认配置。
func DefaultConfig() Config {
	return Config{
		LeaseTTL:             defaultLeaseTTL,
		PrepareTimeout:       defaultPrepareTimeout,
		PollInterval:         defaultPollInterval,
		PollTimeout:          defaultPollTimeout,
		SubmitTimeout:        defaultSubmitTimeout,
		ReconcileTimeout:     defaultReconcileTimeout,
		PrepareCooldown:      defaultPrepareCooldown,
		SettleTimeout:        defaultSettleTimeout,
		DefaultEstimatedCost: defaultEstimatedCost,
		SubscriberBufferSize: defaultSubscriberBufferSize,
		Clock:                time.Now,
	}
}

func normalizeConfig(cfg Config) Config {
	if cfg.PrepareTimeout <= 0 {
		cfg.PrepareTimeout = defaultPrepareTimeout
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = defaultPollInterval
	}
	if cfg.PollTimeout <= 0 {
		cfg.PollTimeout = defaultPollTimeout
	}
	if cfg.SubmitTimeout <= 0 {
		cfg.SubmitTimeout = defaultSubmitTimeout
	}
	if cfg.ReconcileTimeout <= 0 {
		cfg.ReconcileTimeout = defaultReconcileTimeout
	}
	if cfg.PrepareCooldown <= 0 {
		cfg.PrepareCooldown = defaultPrepareCooldown
	}
	if cfg.SettleTimeout <= 0 {
		cfg.SettleTimeout = defaultSettleTimeout
	}
	minSafeLease := cfg.PrepareTimeout + cfg.SubmitTimeout + cfg.PollTimeout + cfg.ReconcileTimeout + cfg.SettleTimeout + defaultLeaseBuffer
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
	return cfg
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
	ID            string                   `json:"id"`
	Spec          domain.JobSpec           `json:"spec"`
	Phase         domain.JobPhase          `json:"phase"`
	Provider      string                   `json:"provider,omitempty"`
	AccountID     string                   `json:"account_id,omitempty"`
	BucketKind    domain.BucketKind        `json:"bucket_kind,omitempty"`
	ReservationID string                   `json:"reservation_id,omitempty"`
	Receipt       *adapter.UpstreamReceipt `json:"receipt,omitempty"`
	Progress      int                      `json:"progress"`
	MediaURLs     []string                 `json:"media_urls,omitempty"`
	ErrorCode     string                   `json:"error_code,omitempty"`
	ErrorText     string                   `json:"error_text,omitempty"`
	CreditCost    float64                  `json:"credit_cost,omitempty"`
	Attempts      []Attempt                `json:"attempts,omitempty"`
	CreatedAt     time.Time                `json:"created_at"`
	UpdatedAt     time.Time                `json:"updated_at"`
}

// Event 表示任务状态阶段迁移或进度变化事件。
type Event struct {
	JobID      string          `json:"job_id"`
	Phase      domain.JobPhase `json:"phase"`
	Provider   string          `json:"provider,omitempty"`
	AccountID  string          `json:"account_id,omitempty"`
	Progress   int             `json:"progress"`
	MediaURLs  []string        `json:"media_urls,omitempty"`
	ErrorCode  string          `json:"error_code,omitempty"`
	ErrorText  string          `json:"error_text,omitempty"`
	CreditCost float64         `json:"credit_cost,omitempty"`
	Timestamp  time.Time       `json:"timestamp"`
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
	default:
		return domain.JobSpec{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidJobSpec, spec.Kind)
	}
	if strings.TrimSpace(spec.Prompt) == "" {
		return domain.JobSpec{}, fmt.Errorf("%w: prompt must not be empty", ErrInvalidJobSpec)
	}
	if spec.DurationSec < 0 {
		return domain.JobSpec{}, fmt.Errorf("%w: duration_sec must not be negative", ErrInvalidJobSpec)
	}

	cloned := spec
	cloned.ReferenceIDs = slices.Clone(spec.ReferenceIDs)
	cloned.Extra = maps.Clone(spec.Extra)
	return cloned, nil
}

func cloneJob(src Job) Job {
	dst := src
	dst.Spec.ReferenceIDs = slices.Clone(src.Spec.ReferenceIDs)
	dst.Spec.Extra = maps.Clone(src.Spec.Extra)
	if src.Receipt != nil {
		receiptCopy := *src.Receipt
		dst.Receipt = &receiptCopy
	}
	dst.MediaURLs = slices.Clone(src.MediaURLs)
	dst.Attempts = slices.Clone(src.Attempts)
	return dst
}

func cloneEvent(src Event) Event {
	dst := src
	dst.MediaURLs = slices.Clone(src.MediaURLs)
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

var (
	authSchemePattern   = regexp.MustCompile(`(?i)\b(Bearer|Basic|Token|Digest)\s+[^\s,;"']+`)
	kvSecretPattern     = regexp.MustCompile(`(?i)(["']?)\b(api[_-]?key|access[_-]?token|refresh[_-]?token|id[_-]?token|client[_-]?secret|secret|token|key|cookie|password|authorization|auth|sig|signature)\b(["']?\s*[:=]\s*["']?)[^\s&;,"'}]+`)
	jwtPattern          = regexp.MustCompile(`\beyJ[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\.[A-Za-z0-9_-]{6,}\b`)
	vendorSecretPattern = regexp.MustCompile(`\b(sk-[A-Za-z0-9_-]{12,}|AIza[0-9A-Za-z_-]{16,}|ya29\.[0-9A-Za-z._-]+|1//[0-9A-Za-z_-]{10,})`)
)

func sanitizeErrorText(msg string) string {
	if msg == "" {
		return ""
	}
	cleaned := authSchemePattern.ReplaceAllString(msg, "${1} [REDACTED]")
	cleaned = jwtPattern.ReplaceAllString(cleaned, "[REDACTED_JWT]")
	cleaned = vendorSecretPattern.ReplaceAllString(cleaned, "[REDACTED_TOKEN]")
	cleaned = kvSecretPattern.ReplaceAllString(cleaned, "${1}${2}${3}[REDACTED]")
	return cleaned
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
