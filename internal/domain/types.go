package domain

import "time"

// MediaKind 标识媒体生成任务类型。
type MediaKind string

const (
	MediaImage MediaKind = "image"
	MediaVideo MediaKind = "video"
	MediaAudio MediaKind = "audio"
)

// RouteMode 标识网关智能路由策略。
type RouteMode string

const (
	RouteSmartBurn  RouteMode = "smart_burn"
	RouteSmartValue RouteMode = "smart_value"
	RouteSmartFast  RouteMode = "smart_fast"
	RouteOrder      RouteMode = "order"
)

// JobPhase 标识两阶段异步任务状态机所处阶段。
type JobPhase string

const (
	PhaseQueued      JobPhase = "queued"
	PhasePreparing   JobPhase = "preparing"
	PhaseCommitted   JobPhase = "committed"
	PhaseRunning     JobPhase = "running"
	PhaseReconciling JobPhase = "reconciling"
	PhaseSucceeded   JobPhase = "succeeded"
	PhaseFailed      JobPhase = "failed"
	PhaseCanceled    JobPhase = "canceled"
)

// BucketKind 标识账号下不同衰减周期的积分桶。
type BucketKind string

const (
	BucketDailyFree  BucketKind = "daily_free"
	BucketMonthlySub BucketKind = "monthly_sub"
	BucketRelaxFree  BucketKind = "relax_free"
	BucketPaygCash   BucketKind = "payg_cash"
)

// ChannelKind 标识上游渠道的接入方式。
type ChannelKind string

const (
	ChannelOfficialMCP ChannelKind = "official_mcp"
	ChannelOfficialCLI ChannelKind = "official_cli"
	ChannelOfficialAPI ChannelKind = "official_api"
	ChannelWebSession  ChannelKind = "web_session"
)

// CreditBucket 描述账号内某一类额度的实时或影子状态。
type CreditBucket struct {
	Kind           BucketKind `json:"kind"`
	Remaining      float64    `json:"remaining"`
	KnownExact     bool       `json:"known_exact"`
	DailySoftLimit int        `json:"daily_soft_limit,omitempty"`
	DailyUsed      int        `json:"daily_used,omitempty"`
	ResetsAt       *time.Time `json:"resets_at,omitempty"`
}

// HealthSnapshot 描述账号或渠道的实时健康与队列状态。
type HealthSnapshot struct {
	SuccessRate   float64       `json:"success_rate"`
	EWMALatency   time.Duration `json:"ewma_latency"`
	QueueDepth    int           `json:"queue_depth"`
	CooldownUntil *time.Time    `json:"cooldown_until,omitempty"`
	RequiresProbe bool          `json:"requires_probe"`
}

// CapabilitySet 描述适配器对媒体参数的支持边界。
type CapabilitySet struct {
	QueryOnly          bool        `json:"query_only,omitempty"`
	MediaKinds         []MediaKind `json:"media_kinds"`
	Models             []string    `json:"models"`
	AspectRatios       []string    `json:"aspect_ratios,omitempty"`
	Resolutions        []string    `json:"resolutions,omitempty"`
	MaxDurationSec     int         `json:"max_duration_sec,omitempty"`
	MaxReferences      int         `json:"max_references"`
	MaxImageReferences int         `json:"max_image_references,omitempty"`
	MaxVideoReferences int         `json:"max_video_references,omitempty"`
	SupportsRelax      bool        `json:"supports_relax"`
}

// MaxReferencesForKind 返回指定媒体类型的最大参考素材数量上限（0 表示不限制）。
func (c CapabilitySet) MaxReferencesForKind(kind MediaKind) int {
	switch kind {
	case MediaImage:
		if c.MaxImageReferences > 0 {
			return c.MaxImageReferences
		}
	case MediaVideo:
		if c.MaxVideoReferences > 0 {
			return c.MaxVideoReferences
		}
	}
	return c.MaxReferences
}

// AccountState 描述路由决策所需的单个账号快照。
type AccountState struct {
	BindingID           string         `json:"-"`
	ID                  string         `json:"id"`
	Provider            string         `json:"provider"`
	Alias               string         `json:"alias"`
	Email               string         `json:"email,omitempty"`
	Tier                FlowTier       `json:"tier,omitempty"`
	ProxyURL            string         `json:"proxy_url,omitempty"`
	Channel             ChannelKind    `json:"channel"`
	Enabled             bool           `json:"enabled"`
	DisabledReason      string         `json:"disabled_reason,omitempty"`
	ConsecutiveFailures int            `json:"consecutive_failures,omitempty"`
	Priority            int            `json:"priority"`
	ActiveSlots         int            `json:"active_slots"`
	MaxConcurrency      int            `json:"max_concurrency"`
	ImageConcurrency    int            `json:"image_concurrency,omitempty"`
	VideoConcurrency    int            `json:"video_concurrency,omitempty"`
	ActiveImageSlots    int            `json:"active_image_slots,omitempty"`
	ActiveVideoSlots    int            `json:"active_video_slots,omitempty"`
	Capabilities        CapabilitySet  `json:"capabilities"`
	Buckets             []CreditBucket `json:"buckets"`
	Health              HealthSnapshot `json:"health"`
}

// JobSpec 描述上游提交的一次标准化媒体生成请求。
type JobSpec struct {
	// Draft 仅由已确认的成片操作从本地回执构造。作品授权引用不进任务库。
	Draft          *DraftSource      `json:"draft,omitempty"`
	IdempotencyKey string            `json:"idempotency_key"`
	Kind           MediaKind         `json:"kind"`
	Model          string            `json:"model"`
	Prompt         string            `json:"prompt"`
	N              int               `json:"n,omitempty"`
	AspectRatio    string            `json:"aspect_ratio,omitempty"`
	Resolution     string            `json:"resolution,omitempty"`
	DurationSec    int               `json:"duration_sec,omitempty"`
	ReferenceIDs   []string          `json:"reference_ids,omitempty"`
	RouteMode      RouteMode         `json:"route_mode"`
	AllowRelax     bool              `json:"allow_relax"`
	Extra          map[string]string `json:"extra,omitempty"`
}

const KlingPreviewModel = "kling-video-v4_5_preview"

type DraftSource struct {
	JobID     string `json:"job_id"`
	AccountID string `json:"account_id"`
	TraceID   string `json:"trace_id"`
}

func (d *DraftSource) Clone() *DraftSource {
	if d == nil {
		return nil
	}
	value := *d
	return &value
}

const FinalKeyPrefix = "difflo:final:"

// 同一个草稿确认多次只对应一个成片任务。
func (d DraftSource) FinalKey() string {
	return FinalKeyPrefix + d.JobID
}

// CreditAccountingStatus 标识单笔任务的积分核算状态。
type CreditAccountingStatus string

const (
	CreditOfficial      CreditAccountingStatus = "official"
	CreditEstimated     CreditAccountingStatus = "estimated"
	CreditPendingReview CreditAccountingStatus = "pending_review"
)

// CreditAccounting 只对外展示单笔金额与依据，账号余额仅保存在提交日志里。
type CreditAccounting struct {
	Status CreditAccountingStatus `json:"status"`
	Amount *float64               `json:"amount,omitempty"`
	Source string                 `json:"source,omitempty"`
	Reason string                 `json:"reason,omitempty"`
}

func OfficialCredits(amount float64) *CreditAccounting {
	return &CreditAccounting{Status: CreditOfficial, Amount: &amount, Source: "receipt_credits_consumed"}
}

// Clone 返回 CreditAccounting 的深拷贝，避免调用方共享指针导致状态污染。
func (a *CreditAccounting) Clone() *CreditAccounting {
	if a == nil {
		return nil
	}
	cp := *a
	if a.Amount != nil {
		v := *a.Amount
		cp.Amount = &v
	}
	return &cp
}

// RouteDecision 描述规划器选出的单跳执行候选。
type RouteDecision struct {
	Provider   string     `json:"provider"`
	AccountID  string     `json:"account_id"`
	BucketKind BucketKind `json:"bucket_kind"`
	UseRelax   bool       `json:"use_relax"`
	IsProbe    bool       `json:"is_probe"`
	Score      float64    `json:"score"`
	Reason     string     `json:"reason"`
}
