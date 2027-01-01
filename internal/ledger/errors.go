package ledger

import "errors"

var (
	// ErrAccountNotFound 表示目标账号未在账本中注册。
	ErrAccountNotFound = errors.New("ledger: account not found")
	// ErrAccountDisabled 表示目标账号处于禁用状态。
	ErrAccountDisabled = errors.New("ledger: account is disabled")
	// ErrAccountInCooldown 表示目标账号仍处于生效冷却期内。
	ErrAccountInCooldown = errors.New("ledger: account is in cooldown")
	// ErrAccountProbeBusy 表示目标账号处于半开探针恢复阶段且已有探针槽位在途。
	ErrAccountProbeBusy = errors.New("ledger: account probe already in flight")
	// ErrBucketNotFound 表示目标账号不存在指定类型的积分桶。
	ErrBucketNotFound = errors.New("ledger: credit bucket not found")
	// ErrConcurrencyLimitReached 表示目标账号活跃并发槽位已达上限。
	ErrConcurrencyLimitReached = errors.New("ledger: account concurrency limit reached")
	// ErrInsufficientBalance 表示目标积分桶可用影子余额不足以覆盖预估消耗。
	ErrInsufficientBalance = errors.New("ledger: insufficient bucket balance")
	// ErrDailySoftLimitReached 表示目标积分桶当日已用及在途预占次数已达日软限额。
	ErrDailySoftLimitReached = errors.New("ledger: daily soft limit reached")
	// ErrReservationNotFound 表示指定的预占租约 ID 不存在。
	ErrReservationNotFound = errors.New("ledger: reservation not found")
	// ErrReservationAlreadyCommitted 表示租约已结算提交，无法再次释放。
	ErrReservationAlreadyCommitted = errors.New("ledger: reservation already committed")
	// ErrReservationAlreadyReleased 表示租约已释放回滚，无法再次提交结算。
	ErrReservationAlreadyReleased = errors.New("ledger: reservation already released")
	// ErrReservationExpired 表示租约已过期并被回收，拒绝迟到的提交或释放。
	ErrReservationExpired = errors.New("ledger: reservation expired and reclaimed")
	// ErrInvalidArgument 表示调用参数非法（空 ID、负数费用、非正 TTL、NaN/Inf 等）。
	ErrInvalidArgument = errors.New("ledger: invalid argument")
)
