package adapter

import (
	"context"
	"errors"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

var (
	ErrOriginalLoginRequired = errors.New("original account authorization required")
	ErrReceiptIdentity       = errors.New("original receipt identity could not be verified")

	// ErrSubmitUncertain 表示请求可能已经扣费，客户端不得重新发起生成。
	ErrSubmitUncertain = errors.New("submission unconfirmed, do not resubmit")
	// ErrQuotaUnsupported 表示上游官方通道未提供实时余额查询接口（如 LibTV 官方 MCP）。
	ErrQuotaUnsupported = errors.New("provider does not expose live quota endpoint")
	// ErrCandidateIneligible 表示当前账号不满足模型灰度权限或最低实时门槛，引擎应零惩罚跳过该候选切换下一账号。
	ErrCandidateIneligible = errors.New("candidate account is ineligible for job")
	// ErrInvalidSpec 表示任务规格参数或参考素材在准备阶段校验不通过（零扣费、零健康惩罚）。
	ErrInvalidSpec = errors.New("invalid job parameters or reference media")
	// ErrExternalInfraFailed 表示第三方外部基础设施（如打码服务余额不足、接口异常或超时）故障，与渠道账号本身健康无关，引擎应零惩罚处理。
	ErrExternalInfraFailed = errors.New("external infrastructure failed")
	// ErrSubmitRejectedBeforeCommit 表示上游在 Submit 期同步明确拒绝且未建单未扣费，允许释放槽位并安全换号故障转移。
	ErrSubmitRejectedBeforeCommit = errors.New("upstream rejected submit before commit without deduction")
)

// PreparedPayload 保存准备阶段（素材转存与参数标准化）产出的可执行载荷。
type PreparedPayload struct {
	Provider       string
	AccountID      string
	UploadedAssets map[string]string
	Params         map[string]any
}

// UpstreamReceipt 保存上游确认受理后的不可变凭据，用于账号粘性轮询与对账。
type UpstreamReceipt struct {
	Provider      string
	AccountID     string
	UpstreamJobID string
	SubmittedAt   time.Time        `json:"submitted_at,omitzero"`
	MediaKind     domain.MediaKind `json:"media_kind,omitempty"`
	BindingID     string           `json:"binding_id,omitempty"`
	TaskTraceID   string           `json:"task_trace_id,omitempty"`
	// 提交时已知的上游扣费，零积分也必须明确标记。
	CreditCost      float64 `json:"credit_cost,omitempty"`
	CreditCostKnown bool    `json:"credit_cost_known,omitempty"`
}

// AccountingTracker 仅恢复和关闭本地余额观测，不撤销上游任务或改写回执。
type AccountingTracker interface {
	RecoverAccounting(ctx context.Context, activeKeys []string) error
	CloseAccounting(ctx context.Context, accountID, key string, receipt *UpstreamReceipt) error
}

// ReceiptRestorer 从本地提交日志核对或补齐回执。恢复过程中禁止重新提交。
type ReceiptRestorer interface {
	RestoreReceipt(ctx context.Context, accountID, key string, saved *UpstreamReceipt) (UpstreamReceipt, error)
}

// PollPolicy 限定连续两次自动查询的最小间隔。
type PollPolicy interface {
	MinPollInterval(domain.MediaKind) time.Duration
}

// UpstreamStatus 描述上游任务状态与产出的媒体地址。
type UpstreamStatus struct {
	Phase           domain.JobPhase
	Progress        int
	MediaURLs       []string
	ErrorCode       string
	ErrorText       string
	CreditCost      float64
	CreditCostKnown bool
	Accounting      *domain.CreditAccounting
}

// QuotaSnapshot 描述从上游实时读取的账号积分与订阅等级状态。
type QuotaSnapshot struct {
	AccountID string
	Tier      domain.FlowTier
	Email     string
	Buckets   []domain.CreditBucket
}

// ProviderAdapter 定义官方 CLI / Remote MCP / 按量 API 渠道的统一契约。
type ProviderAdapter interface {
	Name() string
	Channel() domain.ChannelKind
	Capabilities() domain.CapabilitySet

	// Prepare 执行参数校验与参考素材预上传；失败无扣费影响，可切换账号重试。
	Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (PreparedPayload, error)
	// Submit 向上游正式提交任务；一旦返回 UpstreamReceipt 即进入已提交态，禁止盲目重发。
	Submit(ctx context.Context, prepared PreparedPayload) (UpstreamReceipt, error)
	// Poll 在原账号上查询上游任务进度。
	Poll(ctx context.Context, receipt UpstreamReceipt) (UpstreamStatus, error)
	// Reconcile 在提交或轮询超时时于原账号对账，防止重复扣积分。
	Reconcile(ctx context.Context, accountID string, idempotencyKey string) (UpstreamStatus, error)
	// Quota 查询账号实时积分；无余额接口的通道返回 ErrQuotaUnsupported。
	Quota(ctx context.Context, accountID string) (QuotaSnapshot, error)
}
