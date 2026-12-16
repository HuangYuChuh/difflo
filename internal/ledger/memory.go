package ledger

import (
	"context"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type memoryAccountRecord struct {
	state          domain.AccountState
	cooldownReason string
	healthSamples  int64
}

type memoryReservationRecord struct {
	reservation Reservation
	preDeducted float64
	status      reservationStatus
	actualCost  float64
	settledAt   time.Time
}

// MemoryLedger 提供基于内存锁保护的影子积分账本实现。
type MemoryLedger struct {
	mu           sync.Mutex
	clock        func() time.Time
	accounts     map[string]*memoryAccountRecord
	reservations map[string]*memoryReservationRecord
	active       map[string]*memoryReservationRecord
}

// NewMemoryLedger 创建并发安全的内存影子账本。
func NewMemoryLedger(opts ...Option) *MemoryLedger {
	cfg := resolveConfig(opts)
	return &MemoryLedger{
		clock:        cfg.clock,
		accounts:     make(map[string]*memoryAccountRecord),
		reservations: make(map[string]*memoryReservationRecord),
		active:       make(map[string]*memoryReservationRecord),
	}
}

// Close 为与持久化账本保持统一生命周期语义提供的空操作关闭方法。
func (l *MemoryLedger) Close() error {
	return nil
}

// UpsertAccount 注册或更新账号状态（以调用方传入的最新上游额度为基线，自动对齐在途活跃槽位与预扣影子余额）。
func (l *MemoryLedger) UpsertAccount(ctx context.Context, state domain.AccountState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateAccountState(state); err != nil {
		return err
	}

	cloned := cloneAccountState(state)

	l.mu.Lock()
	defer l.mu.Unlock()

	inFlight := l.activeReservationsForAccountLocked(cloned.ID)
	cloned.ActiveSlots = len(inFlight)

	bucketIdxByKind := make(map[domain.BucketKind]int, len(cloned.Buckets))
	for i := range cloned.Buckets {
		bucketIdxByKind[cloned.Buckets[i].Kind] = i
	}
	for _, rec := range inFlight {
		idx, ok := bucketIdxByKind[rec.reservation.BucketKind]
		if !ok {
			rec.preDeducted = 0
			continue
		}
		avail := cloned.Buckets[idx].Remaining
		hold := math.Min(rec.reservation.Estimated, avail)
		cloned.Buckets[idx].Remaining = sanitizeBalance(avail - hold)
		rec.preDeducted = hold
	}

	reason := ""
	var existingHealth domain.HealthSnapshot
	var existingSamples int64
	existing, hasExisting := l.accounts[cloned.ID]
	if hasExisting {
		existingHealth = existing.state.Health
		existingSamples = existing.healthSamples
		if cloned.Health.RequiresProbe || cloned.Health.CooldownUntil != nil {
			reason = existing.cooldownReason
		}
	}

	l.accounts[cloned.ID] = &memoryAccountRecord{
		state:          cloned,
		cooldownReason: reason,
		healthSamples:  resolveUpsertHealthSamples(cloned.Health, hasExisting, existingHealth, existingSamples),
	}
	return nil
}

// CooldownReason 返回账号最近一次被标记冷却时的原因元数据。
func (l *MemoryLedger) CooldownReason(ctx context.Context, accountID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if strings.TrimSpace(accountID) == "" {
		return "", fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	acc, ok := l.accounts[accountID]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	return acc.cooldownReason, nil
}

// AcquireSlot 原子校验账号可用性、并发槽位、桶余额及日软限额，并预占槽位与影子积分。
func (l *MemoryLedger) AcquireSlot(
	ctx context.Context,
	accountID string,
	bucket domain.BucketKind,
	estimatedCost float64,
	leaseTTL time.Duration,
) (Reservation, error) {
	if err := ctx.Err(); err != nil {
		return Reservation{}, err
	}
	if err := validateAcquireArgs(accountID, bucket, estimatedCost, leaseTTL); err != nil {
		return Reservation{}, err
	}

	resID, err := newReservationID()
	if err != nil {
		return Reservation{}, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[accountID]
	if !ok {
		return Reservation{}, fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	acc := &accRec.state

	if !acc.Enabled {
		return Reservation{}, fmt.Errorf("%w: %q", ErrAccountDisabled, accountID)
	}

	now := normalizeTime(l.clock())
	if acc.Health.CooldownUntil != nil && now.Before(*acc.Health.CooldownUntil) {
		return Reservation{}, fmt.Errorf("%w: account %q until %s", ErrAccountInCooldown, accountID, acc.Health.CooldownUntil.Format(time.RFC3339Nano))
	}

	if acc.MaxConcurrency > 0 && acc.ActiveSlots >= acc.MaxConcurrency {
		return Reservation{}, fmt.Errorf("%w: account %q (%d/%d)", ErrConcurrencyLimitReached, accountID, acc.ActiveSlots, acc.MaxConcurrency)
	}

	bucketIdx := -1
	for i := range acc.Buckets {
		if acc.Buckets[i].Kind == bucket {
			bucketIdx = i
			break
		}
	}
	if bucketIdx < 0 {
		return Reservation{}, fmt.Errorf("%w: account %q bucket %q", ErrBucketNotFound, accountID, bucket)
	}

	targetBucket := &acc.Buckets[bucketIdx]
	if estimatedCost > 0 && !hasSufficientBalance(targetBucket.Remaining, estimatedCost) {
		return Reservation{}, fmt.Errorf("%w: account %q bucket %q remaining %.4f < estimated %.4f", ErrInsufficientBalance, accountID, bucket, targetBucket.Remaining, estimatedCost)
	}

	if targetBucket.DailySoftLimit > 0 {
		inFlightBucket := l.countActiveBucketReservationsLocked(accountID, bucket)
		if targetBucket.DailyUsed+inFlightBucket >= targetBucket.DailySoftLimit {
			return Reservation{}, fmt.Errorf("%w: account %q bucket %q (%d+%d/%d)", ErrDailySoftLimitReached, accountID, bucket, targetBucket.DailyUsed, inFlightBucket, targetBucket.DailySoftLimit)
		}
	}

	acc.ActiveSlots++
	preDeducted := 0.0
	if estimatedCost > 0 {
		preDeducted = math.Min(estimatedCost, targetBucket.Remaining)
		targetBucket.Remaining = sanitizeBalance(targetBucket.Remaining - preDeducted)
	}

	res := Reservation{
		ID:         resID,
		AccountID:  accountID,
		BucketKind: bucket,
		Estimated:  estimatedCost,
		ReservedAt: now,
		ExpiresAt:  now.Add(leaseTTL),
	}
	rec := &memoryReservationRecord{
		reservation: res,
		preDeducted: preDeducted,
		status:      statusActive,
	}
	l.reservations[resID] = rec
	l.active[resID] = rec
	return res, nil
}

// Commit 幂等结算预占租约：抵消预估差额（不低于 0）、递增 DailyUsed、释放槽位并在半开探针成功后清除 RequiresProbe。
func (l *MemoryLedger) Commit(ctx context.Context, reservationID string, actualCost float64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateActualCost(reservationID, actualCost); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	rec, ok := l.reservations[reservationID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrReservationNotFound, reservationID)
	}

	switch rec.status {
	case statusCommitted:
		return nil
	case statusReleased:
		return fmt.Errorf("%w: %q", ErrReservationAlreadyReleased, reservationID)
	case statusExpired:
		return fmt.Errorf("%w: %q", ErrReservationExpired, reservationID)
	case statusActive:
	default:
		return fmt.Errorf("ledger: unknown reservation status %q", rec.status)
	}

	now := normalizeTime(l.clock())
	if accRec, exists := l.accounts[rec.reservation.AccountID]; exists {
		acc := &accRec.state
		if acc.ActiveSlots > 0 {
			acc.ActiveSlots--
		}
		for i := range acc.Buckets {
			if acc.Buckets[i].Kind == rec.reservation.BucketKind {
				settled := acc.Buckets[i].Remaining + rec.preDeducted - actualCost
				acc.Buckets[i].Remaining = sanitizeBalance(math.Max(0, settled))
				acc.Buckets[i].DailyUsed++
				break
			}
		}
		if acc.Health.RequiresProbe && (acc.Health.CooldownUntil == nil || !now.Before(*acc.Health.CooldownUntil)) {
			acc.Health.RequiresProbe = false
			acc.Health.CooldownUntil = nil
			accRec.cooldownReason = ""
		}
	}

	delete(l.active, reservationID)
	rec.status = statusCommitted
	rec.actualCost = actualCost
	rec.settledAt = now
	return nil
}

// Release 幂等释放预占租约，归还预扣影子额度并释放活跃槽位。
func (l *MemoryLedger) Release(ctx context.Context, reservationID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(reservationID) == "" {
		return fmt.Errorf("%w: reservationID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	rec, ok := l.reservations[reservationID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrReservationNotFound, reservationID)
	}

	switch rec.status {
	case statusReleased:
		return nil
	case statusCommitted:
		return fmt.Errorf("%w: %q", ErrReservationAlreadyCommitted, reservationID)
	case statusExpired:
		return fmt.Errorf("%w: %q", ErrReservationExpired, reservationID)
	case statusActive:
	default:
		return fmt.Errorf("ledger: unknown reservation status %q", rec.status)
	}

	if accRec, exists := l.accounts[rec.reservation.AccountID]; exists {
		acc := &accRec.state
		if acc.ActiveSlots > 0 {
			acc.ActiveSlots--
		}
		if rec.preDeducted > 0 {
			for i := range acc.Buckets {
				if acc.Buckets[i].Kind == rec.reservation.BucketKind {
					acc.Buckets[i].Remaining = sanitizeBalance(acc.Buckets[i].Remaining + rec.preDeducted)
					break
				}
			}
		}
	}

	delete(l.active, reservationID)
	rec.status = statusReleased
	rec.settledAt = normalizeTime(l.clock())
	return nil
}

// ReclaimExpired 原子回收所有 ExpiresAt <= now 的活跃租约，归还预占额度并标记为已过期。
func (l *MemoryLedger) ReclaimExpired(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	cutoff := normalizeTime(now)

	l.mu.Lock()
	defer l.mu.Unlock()

	reclaimed := 0
	for id, rec := range l.active {
		if rec.reservation.ExpiresAt.After(cutoff) {
			continue
		}

		if accRec, exists := l.accounts[rec.reservation.AccountID]; exists {
			acc := &accRec.state
			if acc.ActiveSlots > 0 {
				acc.ActiveSlots--
			}
			if rec.preDeducted > 0 {
				for i := range acc.Buckets {
					if acc.Buckets[i].Kind == rec.reservation.BucketKind {
						acc.Buckets[i].Remaining = sanitizeBalance(acc.Buckets[i].Remaining + rec.preDeducted)
						break
					}
				}
			}
		}

		delete(l.active, id)
		rec.status = statusExpired
		rec.settledAt = cutoff
		reclaimed++
	}
	return reclaimed, nil
}

// MarkCooldown 将账号置入冷却期并开启半开探针要求（RequiresProbe = true），同时记录冷却原因。
func (l *MemoryLedger) MarkCooldown(ctx context.Context, accountID string, duration time.Duration, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateCooldownArgs(accountID, duration); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[accountID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}

	until := normalizeTime(l.clock()).Add(duration)
	accRec.state.Health.CooldownUntil = &until
	accRec.state.Health.RequiresProbe = true
	accRec.cooldownReason = reason
	return nil
}

// RecordOutcome 按 EWMA（alpha=0.2）更新账号成功率与成功耗时，并在成功时清除半开探针标记。
func (l *MemoryLedger) RecordOutcome(ctx context.Context, accountID string, succeeded bool, latency time.Duration) error {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	clampedLatency, err := validateRecordOutcomeArgs(accountID, latency)
	if err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	accRec, ok := l.accounts[accountID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}

	nextHealth, nextSamples, nextReason := computeNextHealth(
		normalizeTime(l.clock()),
		accRec.state.Health,
		accRec.healthSamples,
		accRec.cooldownReason,
		succeeded,
		clampedLatency,
	)
	accRec.state.Health = nextHealth
	accRec.healthSamples = nextSamples
	accRec.cooldownReason = nextReason
	return nil
}

// Snapshot 返回按账号 ID 排序的全部账号深拷贝快照。
func (l *MemoryLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	out := make([]domain.AccountState, 0, len(l.accounts))
	for _, rec := range l.accounts {
		out = append(out, cloneAccountState(rec.state))
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (l *MemoryLedger) activeReservationsForAccountLocked(accountID string) []*memoryReservationRecord {
	var list []*memoryReservationRecord
	for _, rec := range l.active {
		if rec.reservation.AccountID == accountID {
			list = append(list, rec)
		}
	}
	sort.Slice(list, func(i, j int) bool {
		ti := list[i].reservation.ReservedAt
		tj := list[j].reservation.ReservedAt
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return list[i].reservation.ID < list[j].reservation.ID
	})
	return list
}

func (l *MemoryLedger) countActiveBucketReservationsLocked(accountID string, bucket domain.BucketKind) int {
	count := 0
	for _, rec := range l.active {
		if rec.reservation.AccountID == accountID && rec.reservation.BucketKind == bucket {
			count++
		}
	}
	return count
}

var (
	_ Ledger         = (*MemoryLedger)(nil)
	_ HealthRecorder = (*MemoryLedger)(nil)
)
