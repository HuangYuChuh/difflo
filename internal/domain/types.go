package domain

import "time"

// MediaKind 标识媒体生成任务类型。
type MediaKind string

const (
	MediaImage MediaKind = "image"
	MediaVideo MediaKind = "video"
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

// ChannelKind 标识官方接入方式（严禁网页逆向）。
type ChannelKind string

const (
	ChannelOfficialMCP ChannelKind = "official_mcp"
	ChannelOfficialCLI ChannelKind = "official_cli"
	ChannelOfficialAPI ChannelKind = "official_api"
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
	QueryOnly      bool        `json:"query_only,omitempty"`
	MediaKinds     []MediaKind `json:"media_kinds"`
	Models         []string    `json:"models"`
	AspectRatios   []string    `json:"aspect_ratios,omitempty"`
	Resolutions    []string    `json:"resolutions,omitempty"`
	MaxDurationSec int         `json:"max_duration_sec,omitempty"`
	MaxReferences  int         `json:"max_references"`
	SupportsRelax  bool        `json:"supports_relax"`
}

// AccountState 描述路由决策所需的单个账号快照。
type AccountState struct {
	BindingID      string         `json:"-"`
	ID             string         `json:"id"`
	Provider       string         `json:"provider"`
	Alias          string         `json:"alias"`
	Channel        ChannelKind    `json:"channel"`
	Enabled        bool           `json:"enabled"`
	Priority       int            `json:"priority"`
	ActiveSlots    int            `json:"active_slots"`
	MaxConcurrency int            `json:"max_concurrency"`
	Capabilities   CapabilitySet  `json:"capabilities"`
	Buckets        []CreditBucket `json:"buckets"`
	Health         HealthSnapshot `json:"health"`
}

// JobSpec 描述上游提交的一次标准化媒体生成请求。
type JobSpec struct {
	IdempotencyKey string            `json:"idempotency_key"`
	Kind           MediaKind         `json:"kind"`
	Model          string            `json:"model"`
	Prompt         string            `json:"prompt"`
	AspectRatio    string            `json:"aspect_ratio,omitempty"`
	Resolution     string            `json:"resolution,omitempty"`
	DurationSec    int               `json:"duration_sec,omitempty"`
	ReferenceIDs   []string          `json:"reference_ids,omitempty"`
	RouteMode      RouteMode         `json:"route_mode"`
	AllowRelax     bool              `json:"allow_relax"`
	Extra          map[string]string `json:"extra,omitempty"`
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
