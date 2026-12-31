package ledger

import (
	"context"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const DefaultAutoDisableFailureThreshold = 3

// Reservation 表示为一次任务预占的账号并发槽位与影子积分。
type Reservation struct {
	ID         string
	AccountID  string
	BucketKind domain.BucketKind
	MediaKind  domain.MediaKind
	Estimated  float64
	ReservedAt time.Time
	ExpiresAt  time.Time
}

// Ledger 定义影子积分账本与并发槽位锁的核心接口。
type Ledger interface {
	AcquireSlot(ctx context.Context, accountID string, bucket domain.BucketKind, estimatedCost float64, leaseTTL time.Duration) (Reservation, error)
	Commit(ctx context.Context, reservationID string, actualCost float64) error
	Release(ctx context.Context, reservationID string) error
	ReclaimExpired(ctx context.Context, now time.Time) (int, error)
	MarkCooldown(ctx context.Context, accountID string, duration time.Duration, reason string) error
	Snapshot(ctx context.Context) ([]domain.AccountState, error)
}

// MediaSlotAcquirer 按媒体类型（图片/视频）独立校验并发槽位上限并分配预占租约。
type MediaSlotAcquirer interface {
	AcquireMediaSlot(ctx context.Context, accountID string, mediaKind domain.MediaKind, bucket domain.BucketKind, estimatedCost float64, leaseTTL time.Duration) (Reservation, error)
}

// AccountStatusManager 管理账号连续失败计数、自动停用（3 次连续失败或 429）与手动恢复。
type AccountStatusManager interface {
	RecordAccountFailure(ctx context.Context, accountID string, immediateDisable bool, reason string) (consecutiveFailures int, disabled bool, err error)
	ResetAccountFailures(ctx context.Context, accountID string) error
	DisableAccount(ctx context.Context, accountID string, reason string) error
	EnableAccount(ctx context.Context, accountID string) error
}

// HealthRecorder 记录账号单次任务的成败与端到端耗时，用于驱动 smart_fast 路由的 EWMA 指标。
type HealthRecorder interface {
	RecordOutcome(ctx context.Context, accountID string, succeeded bool, latency time.Duration) error
}

// PendingChargeMarker 在上游已受理但费用仍未知时保留估算额度，等待回执或查账。
type PendingChargeMarker interface {
	MarkReservationPending(ctx context.Context, reservationID string) error
	CommitPending(ctx context.Context, reservationID string) error
}

// SubmittedHoldMarker 标记已成功提交上游并发生预扣费的在途预约，并提供账号状态变更序号防并发 Quota 旧快照倒灌。
type SubmittedHoldMarker interface {
	MarkReservationSubmitted(ctx context.Context, reservationID string, upstreamDeducted float64) error
	AccountMutationEpoch(ctx context.Context, accountID string) (uint64, error)
}
