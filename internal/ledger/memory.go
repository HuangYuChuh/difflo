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
	mutationEpoch  uint64
}

type memoryReservationRecord struct {
	reservationHold
	status     reservationStatus
	actualCost float64
	settledAt  time.Time
}

// MemoryLedger 提供基于内存锁保护的影子积分账本实现。
type MemoryLedger struct {
	reviewCharges chargeReview
	mu            sync.Mutex
	clock         func() time.Time
	accounts      map[string]*memoryAccountRecord
	reservations  map[string]*memoryReservationRecord
	active        map[string]*memoryReservationRecord
}

// NewMemoryLedger 创建并发安全的内存影子账本。
func NewMemoryLedger(opts ...Option) *MemoryLedger {
	cfg := resolveConfig(opts)
	return &MemoryLedger{
		reviewCharges: cfg.reviewCharges,
		clock:         cfg.clock,
		accounts:      make(map[string]*memoryAccountRecord),
		reservations:  make(map[string]*memoryReservationRecord),
		active:        make(map[string]*memoryReservationRecord),
	}
}

// Close 为与持久化账本保持统一生命周期语义提供的空操作关闭方法。
func (l *MemoryLedger) Close() error {
	return nil
}

// UpsertAccount 注册或更新账号状态（以调用方传入的最新上游额度为基线，还原已提交实扣后自动对齐在途活跃槽位与预扣影子余额）。
func (l *MemoryLedger) UpsertAccount(ctx context.Context, state domain.AccountState) error {
	_, err := l.upsertAccountWithGuard(ctx, state, nil, false)
	return err
}

// UpsertAccountIfEpoch 仅当账号当前变更序号等于 expectedEpoch 时原子写回状态，防止并发 Quota 拉取旧快照倒灌。
func (l *MemoryLedger) UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error) {
	return l.upsertAccountWithGuard(ctx, state, &expectedEpoch, false)
}

// ConfigureAccount 只更新当前版本的配置，保留已冻结的余额和未结算的费用。
func (l *MemoryLedger) ConfigureAccount(ctx context.Context, state domain.AccountState, epoch uint64) (bool, error) {
	return l.upsertAccountWithGuard(ctx, state, &epoch, true)
}

func (l *MemoryLedger) upsertAccountWithGuard(ctx context.Context, state domain.AccountState, expectedEpoch *uint64, configure bool) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := validateAccountState(state); err != nil {
		return false, err
	}

	cloned := cloneAccountState(state)

	l.mu.Lock()
	defer l.mu.Unlock()

	existing, hasExisting := l.accounts[cloned.ID]
	if expectedEpoch != nil {
		if (!hasExisting && *expectedEpoch != 0) || (hasExisting && existing.mutationEpoch != *expectedEpoch) {
			return false, nil
		}
	}

	inFlight := l.activeReservationsForAccountLocked(cloned.ID)
	totalSlots, imgSlots, vidSlots := inFlight.slotCounts()
	cloned.ActiveSlots = totalSlots
	cloned.ActiveImageSlots = imgSlots
	cloned.ActiveVideoSlots = vidSlots

	if configure && hasExisting && existing.state.BindingID == cloned.BindingID && existing.state.Provider == cloned.Provider {
		cloned.Buckets = configuredBuckets(existing.state.Buckets, cloned.Buckets)
	} else if !configure && expectedEpoch != nil && hasExisting {
		if existing.state.BindingID != cloned.BindingID || existing.state.Provider != cloned.Provider {
			return false, nil
		}
		now := normalizeTime(l.clock())
		inFlight.rebase(existing.state.Buckets, cloned.Buckets, true, now)
		buckets := MergeQuotaBuckets(existing.state.Buckets, cloned.Buckets, now)
		incomingTier := cloned.Tier
		incomingEmail := cloned.Email
		cloned = cloneAccountState(existing.state)
		cloned.ActiveSlots = totalSlots
		cloned.ActiveImageSlots = imgSlots
		cloned.ActiveVideoSlots = vidSlots
		if incomingTier != domain.FlowTierUnknown {
			cloned.Tier = incomingTier
		}
		if incomingEmail != "" {
			cloned.Email = incomingEmail
		}
		cloned.Buckets = buckets
	} else {
		inFlight.rebase(nil, cloned.Buckets, false, time.Time{})
	}

	reason := ""
	var existingHealth domain.HealthSnapshot
	var existingSamples int64
	nextEpoch := uint64(1)
	if hasExisting {
		existingHealth = existing.state.Health
		existingSamples = existing.healthSamples
		nextEpoch = existing.mutationEpoch + 1
		if cloned.Health.RequiresProbe || cloned.Health.CooldownUntil != nil {
			reason = existing.cooldownReason
		}
	}

	l.accounts[cloned.ID] = &memoryAccountRecord{
		state:          cloned,
		cooldownReason: reason,
		healthSamples:  resolveUpsertHealthSamples(cloned.Health, hasExisting, existingHealth, existingSamples),
		mutationEpoch:  nextEpoch,
	}
	return true, nil
}

func isBucketWindowRolledOver(prev, incoming domain.CreditBucket, now time.Time) bool {
	if prev.ResetsAt == nil || prev.ResetsAt.IsZero() {
		return false
	}
	if !now.Before(*prev.ResetsAt) {
		return true
	}
	return incoming.ResetsAt != nil && !incoming.ResetsAt.IsZero() && incoming.ResetsAt.After(*prev.ResetsAt)
}

// MergeQuotaBuckets 保留上游没返回的积分桶，避免对本地余额再次预扣。
func MergeQuotaBuckets(existing, live []domain.CreditBucket, now time.Time) []domain.CreditBucket {
	incoming := cloneAccountState(domain.AccountState{Buckets: live}).Buckets
	existingByKind := make(map[domain.BucketKind]domain.CreditBucket, len(existing))
	for _, b := range existing {
		existingByKind[b.Kind] = b
	}
	for i := range incoming {
		prev, ok := existingByKind[incoming[i].Kind]
		if !ok {
			continue
		}
		delete(existingByKind, incoming[i].Kind)
		if incoming[i].DailySoftLimit == 0 && prev.DailySoftLimit > 0 {
			incoming[i].DailySoftLimit = prev.DailySoftLimit
		}
		if incoming[i].DailyUsed == 0 && prev.DailyUsed > 0 && !isBucketWindowRolledOver(prev, incoming[i], now) {
			incoming[i].DailyUsed = prev.DailyUsed
		}
		if incoming[i].ResetsAt == nil && prev.ResetsAt != nil && prev.ResetsAt.After(now) {
			incoming[i].ResetsAt = cloneTimePtr(prev.ResetsAt)
		}
	}
	for _, b := range existing {
		if _, missing := existingByKind[b.Kind]; missing {
			b.ResetsAt = cloneTimePtr(b.ResetsAt)
			incoming = append(incoming, b)
		}
	}
	return incoming
}

func (l *MemoryLedger) MarkReservationPending(ctx context.Context, id string) error {
	return l.markReservation(ctx, id, 0, false)
}

// MarkReservationSubmitted 标记活跃预约已在提交期由上游预扣额度，并递增账号变更序号。
func (l *MemoryLedger) MarkReservationSubmitted(ctx context.Context, reservationID string, upstreamDeducted float64) error {
	return l.markReservation(ctx, reservationID, upstreamDeducted, true)
}

func (l *MemoryLedger) markReservation(ctx context.Context, reservationID string, upstreamDeducted float64, known bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateActualCost(reservationID, upstreamDeducted); err != nil {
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

	if rec.submitted || (!known && rec.chargePending) {
		return nil
	}
	if accRec, exists := l.accounts[rec.reservation.AccountID]; exists {
		for i := range accRec.state.Buckets {
			b := &accRec.state.Buckets[i]
			if b.Kind == rec.reservation.BucketKind {
				if known {
					hs := l.activeReservationsForAccountLocked(accRec.state.ID).forKind(b.Kind)
					hs.charge(b, &rec.reservationHold, upstreamDeducted)
				} else {
					rec.chargePending = true
				}
				break
			}
		}
		accRec.mutationEpoch++
	}
	return nil
}

// AccountMutationEpoch 返回指定账号当前的单调递增状态变更序号。
func (l *MemoryLedger) AccountMutationEpoch(ctx context.Context, accountID string) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if strings.TrimSpace(accountID) == "" {
		return 0, fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	acc, ok := l.accounts[accountID]
	if !ok {
		return 0, fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	return acc.mutationEpoch, nil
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
	return l.AcquireMediaSlot(ctx, accountID, "", bucket, estimatedCost, leaseTTL)
}

// AcquireMediaSlot 按媒体类型（图片/视频）独立校验并发上限并分配预占租约。
func (l *MemoryLedger) AcquireMediaSlot(
	ctx context.Context,
	accountID string,
	mediaKind domain.MediaKind,
	bucket domain.BucketKind,
	estimatedCost float64,
	leaseTTL time.Duration,
) (Reservation, error) {
	if err := ctx.Err(); err != nil {
		return Reservation{}, err
	}
	if err := validateMediaKind(mediaKind); err != nil {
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
	if acc.Health.RequiresProbe && acc.ActiveSlots > 0 {
		return Reservation{}, fmt.Errorf("%w: account %q active_slots=%d", ErrAccountProbeBusy, accountID, acc.ActiveSlots)
	}

	if acc.MaxConcurrency > 0 && acc.ActiveSlots >= acc.MaxConcurrency {
		return Reservation{}, fmt.Errorf("%w: account %q (%d/%d)", ErrConcurrencyLimitReached, accountID, acc.ActiveSlots, acc.MaxConcurrency)
	}
	switch mediaKind {
	case domain.MediaImage:
		if acc.ImageConcurrency > 0 && acc.ActiveImageSlots >= acc.ImageConcurrency {
			return Reservation{}, fmt.Errorf("%w: account %q image (%d/%d)", ErrConcurrencyLimitReached, accountID, acc.ActiveImageSlots, acc.ImageConcurrency)
		}
	case domain.MediaVideo:
		if acc.VideoConcurrency > 0 && acc.ActiveVideoSlots >= acc.VideoConcurrency {
			return Reservation{}, fmt.Errorf("%w: account %q video (%d/%d)", ErrConcurrencyLimitReached, accountID, acc.ActiveVideoSlots, acc.VideoConcurrency)
		}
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
	switch mediaKind {
	case domain.MediaImage:
		acc.ActiveImageSlots++
	case domain.MediaVideo:
		acc.ActiveVideoSlots++
	}
	accRec.mutationEpoch++
	preDeducted := 0.0
	if estimatedCost > 0 {
		preDeducted = math.Min(estimatedCost, targetBucket.Remaining)
		targetBucket.Remaining = sanitizeBalance(targetBucket.Remaining - preDeducted)
	}

	res := Reservation{
		ID:         resID,
		AccountID:  accountID,
		BucketKind: bucket,
		MediaKind:  mediaKind,
		Estimated:  estimatedCost,
		ReservedAt: now,
		ExpiresAt:  now.Add(leaseTTL),
	}
	rec := &memoryReservationRecord{
		reservationHold: reservationHold{reservation: res, preDeducted: preDeducted},
		status:          statusActive,
	}
	l.reservations[resID] = rec
	l.active[resID] = rec
	return res, nil
}

// Commit 幂等结算预占租约：抵消预估差额（不低于 0）、递增 DailyUsed、释放槽位并在半开探针成功后清除 RequiresProbe。
func (l *MemoryLedger) Commit(ctx context.Context, reservationID string, actualCost float64) error {
	return l.commit(ctx, reservationID, actualCost, true)
}

// CommitPending 在完成时仍无费用凭据的情况下释放名额，保留待查账标记。
func (l *MemoryLedger) CommitPending(ctx context.Context, reservationID string) error {
	return l.commit(ctx, reservationID, 0, false)
}

func (l *MemoryLedger) commit(ctx context.Context, reservationID string, actualCost float64, known bool) error {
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
		accRec.mutationEpoch++
		acc := &accRec.state
		acc.ActiveSlots = max(0, acc.ActiveSlots-1)
		switch rec.reservation.MediaKind {
		case domain.MediaImage:
			acc.ActiveImageSlots = max(0, acc.ActiveImageSlots-1)
		case domain.MediaVideo:
			acc.ActiveVideoSlots = max(0, acc.ActiveVideoSlots-1)
		}
		for i := range acc.Buckets {
			if acc.Buckets[i].Kind == rec.reservation.BucketKind {
				hs := l.activeReservationsForAccountLocked(acc.ID).forKind(rec.reservation.BucketKind)
				if known || rec.submitted {
					hs.charge(&acc.Buckets[i], &rec.reservationHold, actualCost)
				} else {
					hs.finishPending(&acc.Buckets[i], &rec.reservationHold)
				}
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

func (l *MemoryLedger) releaseHoldLocked(rec *memoryReservationRecord) {
	acc, ok := l.accounts[rec.reservation.AccountID]
	if !ok {
		return
	}
	acc.mutationEpoch++
	acc.state.ActiveSlots = max(0, acc.state.ActiveSlots-1)
	switch rec.reservation.MediaKind {
	case domain.MediaImage:
		acc.state.ActiveImageSlots = max(0, acc.state.ActiveImageSlots-1)
	case domain.MediaVideo:
		acc.state.ActiveVideoSlots = max(0, acc.state.ActiveVideoSlots-1)
	}
	for i := range acc.state.Buckets {
		b := &acc.state.Buckets[i]
		if b.Kind != rec.reservation.BucketKind {
			continue
		}
		if rec.chargePending && l.reviewCharges[acc.state.Provider] {
			b.KnownExact = false
		}
		if rec.preDeducted > 0 {
			b.Remaining = sanitizeBalance(b.Remaining + rec.preDeducted)
		}
		return
	}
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

	l.releaseHoldLocked(rec)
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

		l.releaseHoldLocked(rec)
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
	accRec.mutationEpoch++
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
	accRec.mutationEpoch++
	accRec.healthSamples = nextSamples
	accRec.cooldownReason = nextReason
	return nil
}

// Snapshot 返回按账号 ID 排序的全部账号深拷贝快照。
func (l *MemoryLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	return l.snapshot(ctx, nil)
}

// QuotaSnapshot 在同一个锁内读取账号和版本，保护多账号同步期间的并发变更。
func (l *MemoryLedger) QuotaSnapshot(ctx context.Context) ([]domain.AccountState, map[string]uint64, error) {
	epochs := make(map[string]uint64)
	accounts, err := l.snapshot(ctx, epochs)
	return accounts, epochs, err
}

func (l *MemoryLedger) snapshot(ctx context.Context, epochs map[string]uint64) ([]domain.AccountState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	out := make([]domain.AccountState, 0, len(l.accounts))
	for _, rec := range l.accounts {
		if epochs != nil {
			epochs[rec.state.ID] = rec.mutationEpoch
		}
		state := cloneAccountState(rec.state)
		if state.ActiveSlots > 0 {
			for _, h := range l.activeReservationsForAccountLocked(state.ID) {
				if h.chargePending {
					for i := range state.Buckets {
						if state.Buckets[i].Kind == h.reservation.BucketKind {
							state.Buckets[i].KnownExact = false
						}
					}
				}
			}
		}
		out = append(out, state)
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].ID < out[j].ID
	})
	return out, nil
}

func (l *MemoryLedger) activeReservationsForAccountLocked(accountID string) accountHolds {
	var list accountHolds
	for _, rec := range l.active {
		if rec.reservation.AccountID == accountID {
			list = append(list, &rec.reservationHold)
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
	_ Ledger               = (*MemoryLedger)(nil)
	_ MediaSlotAcquirer    = (*MemoryLedger)(nil)
	_ AccountStatusManager = (*MemoryLedger)(nil)
	_ HealthRecorder       = (*MemoryLedger)(nil)
	_ SubmittedHoldMarker  = (*MemoryLedger)(nil)
)
