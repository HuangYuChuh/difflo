package engine_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type reservationState int

const (
	resActive reservationState = iota + 1
	resCommitted
	resReleased
)

type trackedReservation struct {
	res        ledger.Reservation
	state      reservationState
	actualCost float64
}

type cooldownRecord struct {
	AccountID string
	Duration  time.Duration
	Reason    string
}

// memoryTestLedger 是具备真实槽位并发锁、影子额度扣减与单次结算不变量校验的内存账本。
type memoryTestLedger struct {
	mu           sync.Mutex
	nowFn        func() time.Time
	accounts     map[string]*domain.AccountState
	accountOrder []string
	reservations map[string]*trackedReservation
	nextResSeq   int
	cooldowns    []cooldownRecord
	doubleSettle int
	snapshotErr  error
	acquireHook  func(ctx context.Context, accountID string) error
	cooldownHook func(ctx context.Context, accountID string) error
}

func newMemoryTestLedger(nowFn func() time.Time, accounts ...domain.AccountState) *memoryTestLedger {
	if nowFn == nil {
		nowFn = time.Now
	}
	l := &memoryTestLedger{
		nowFn:        nowFn,
		accounts:     make(map[string]*domain.AccountState, len(accounts)),
		accountOrder: make([]string, 0, len(accounts)),
		reservations: make(map[string]*trackedReservation),
	}
	for _, acc := range accounts {
		cloned := cloneAccountState(acc)
		l.accounts[acc.ID] = &cloned
		l.accountOrder = append(l.accountOrder, acc.ID)
	}
	return l
}

func cloneAccountState(src domain.AccountState) domain.AccountState {
	dst := src
	dst.Capabilities.MediaKinds = slices.Clone(src.Capabilities.MediaKinds)
	dst.Capabilities.Models = slices.Clone(src.Capabilities.Models)
	dst.Capabilities.AspectRatios = slices.Clone(src.Capabilities.AspectRatios)
	dst.Capabilities.Resolutions = slices.Clone(src.Capabilities.Resolutions)
	dst.Buckets = make([]domain.CreditBucket, len(src.Buckets))
	for i, b := range src.Buckets {
		bc := b
		if b.ResetsAt != nil {
			t := *b.ResetsAt
			bc.ResetsAt = &t
		}
		dst.Buckets[i] = bc
	}
	if src.Health.CooldownUntil != nil {
		t := *src.Health.CooldownUntil
		dst.Health.CooldownUntil = &t
	}
	return dst
}

func (l *memoryTestLedger) AcquireSlot(
	ctx context.Context,
	accountID string,
	bucket domain.BucketKind,
	estimatedCost float64,
	leaseTTL time.Duration,
) (ledger.Reservation, error) {
	if err := ctx.Err(); err != nil {
		return ledger.Reservation{}, err
	}

	l.mu.Lock()
	hook := l.acquireHook
	l.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, accountID); err != nil {
			return ledger.Reservation{}, err
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	acc, ok := l.accounts[accountID]
	if !ok || !acc.Enabled {
		return ledger.Reservation{}, fmt.Errorf("account %q unavailable", accountID)
	}
	if acc.MaxConcurrency > 0 && acc.ActiveSlots >= acc.MaxConcurrency {
		return ledger.Reservation{}, fmt.Errorf("account %q concurrency full (%d/%d)", accountID, acc.ActiveSlots, acc.MaxConcurrency)
	}

	bucketIdx := -1
	for i := range acc.Buckets {
		if acc.Buckets[i].Kind == bucket {
			bucketIdx = i
			break
		}
	}
	if bucketIdx < 0 {
		return ledger.Reservation{}, fmt.Errorf("account %q missing bucket %q", accountID, bucket)
	}
	if acc.Buckets[bucketIdx].KnownExact && bucket != domain.BucketRelaxFree {
		if acc.Buckets[bucketIdx].Remaining < estimatedCost {
			return ledger.Reservation{}, fmt.Errorf("account %q insufficient credits", accountID)
		}
		acc.Buckets[bucketIdx].Remaining -= estimatedCost
	}

	acc.ActiveSlots++
	l.nextResSeq++
	now := l.nowFn()
	res := ledger.Reservation{
		ID:         fmt.Sprintf("res-%d", l.nextResSeq),
		AccountID:  accountID,
		BucketKind: bucket,
		Estimated:  estimatedCost,
		ReservedAt: now,
		ExpiresAt:  now.Add(leaseTTL),
	}
	l.reservations[res.ID] = &trackedReservation{
		res:   res,
		state: resActive,
	}
	return res, nil
}

func (l *memoryTestLedger) Commit(ctx context.Context, reservationID string, actualCost float64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	tr, ok := l.reservations[reservationID]
	if !ok {
		return fmt.Errorf("%w: unknown reservation %q", ledger.ErrReservationNotFound, reservationID)
	}
	if tr.state != resActive {
		l.doubleSettle++
		return fmt.Errorf("reservation %q already settled (state=%d)", reservationID, tr.state)
	}
	tr.state = resCommitted
	tr.actualCost = actualCost

	if acc, exists := l.accounts[tr.res.AccountID]; exists {
		if acc.ActiveSlots > 0 {
			acc.ActiveSlots--
		}
		for i := range acc.Buckets {
			if acc.Buckets[i].Kind == tr.res.BucketKind && acc.Buckets[i].KnownExact && tr.res.BucketKind != domain.BucketRelaxFree {
				delta := actualCost - tr.res.Estimated
				acc.Buckets[i].Remaining -= delta
			}
		}
	}
	return nil
}

func (l *memoryTestLedger) Release(ctx context.Context, reservationID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	tr, ok := l.reservations[reservationID]
	if !ok {
		return fmt.Errorf("%w: unknown reservation %q", ledger.ErrReservationNotFound, reservationID)
	}
	if tr.state != resActive {
		l.doubleSettle++
		return fmt.Errorf("reservation %q already settled (state=%d)", reservationID, tr.state)
	}
	tr.state = resReleased

	if acc, exists := l.accounts[tr.res.AccountID]; exists {
		if acc.ActiveSlots > 0 {
			acc.ActiveSlots--
		}
		for i := range acc.Buckets {
			if acc.Buckets[i].Kind == tr.res.BucketKind && acc.Buckets[i].KnownExact && tr.res.BucketKind != domain.BucketRelaxFree {
				acc.Buckets[i].Remaining += tr.res.Estimated
			}
		}
	}
	return nil
}

func (l *memoryTestLedger) ReclaimExpired(_ context.Context, now time.Time) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()

	reclaimed := 0
	for _, tr := range l.reservations {
		if tr.state == resActive && !tr.res.ExpiresAt.After(now) {
			tr.state = resReleased
			reclaimed++
			if acc, ok := l.accounts[tr.res.AccountID]; ok && acc.ActiveSlots > 0 {
				acc.ActiveSlots--
			}
		}
	}
	return reclaimed, nil
}

func (l *memoryTestLedger) MarkCooldown(ctx context.Context, accountID string, duration time.Duration, reason string) error {
	l.mu.Lock()
	hook := l.cooldownHook
	l.mu.Unlock()
	if hook != nil {
		if err := hook(ctx, accountID); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	l.cooldowns = append(l.cooldowns, cooldownRecord{
		AccountID: accountID,
		Duration:  duration,
		Reason:    reason,
	})
	if acc, ok := l.accounts[accountID]; ok {
		until := l.nowFn().Add(duration)
		acc.Health.CooldownUntil = &until
	}
	return nil
}

func (l *memoryTestLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.snapshotErr != nil {
		return nil, l.snapshotErr
	}
	out := make([]domain.AccountState, 0, len(l.accountOrder))
	for _, id := range l.accountOrder {
		out = append(out, cloneAccountState(*l.accounts[id]))
	}
	return out, nil
}

func (l *memoryTestLedger) activeReservationCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, tr := range l.reservations {
		if tr.state == resActive {
			count++
		}
	}
	return count
}

func (l *memoryTestLedger) totalActiveSlots() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	total := 0
	for _, acc := range l.accounts {
		total += acc.ActiveSlots
	}
	return total
}

func (l *memoryTestLedger) accountRemaining(accountID string, bucket domain.BucketKind) float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	acc, ok := l.accounts[accountID]
	if !ok {
		return 0
	}
	for _, b := range acc.Buckets {
		if b.Kind == bucket {
			return b.Remaining
		}
	}
	return 0
}

func (l *memoryTestLedger) cooldownHistory() []cooldownRecord {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.cooldowns)
}

func (l *memoryTestLedger) reservationSnapshot() []trackedReservation {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]trackedReservation, 0, len(l.reservations))
	for _, tr := range l.reservations {
		out = append(out, *tr)
	}
	return out
}

func (l *memoryTestLedger) doubleSettleCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.doubleSettle
}

type accountCallCounts struct {
	Prepare   int
	Submit    int
	Poll      int
	Reconcile int
}

// scriptedAdapter 是支持按账号精确观测调用次数与注入确定性行为的测试适配器。
type scriptedAdapter struct {
	providerName string
	channelKind  domain.ChannelKind
	caps         domain.CapabilitySet

	mu    sync.Mutex
	calls map[string]accountCallCounts

	prepareFn   func(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error)
	submitFn    func(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error)
	pollFn      func(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error)
	reconcileFn func(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error)
}

func newScriptedAdapter(provider string, mediaKinds ...domain.MediaKind) *scriptedAdapter {
	if len(mediaKinds) == 0 {
		mediaKinds = []domain.MediaKind{domain.MediaImage, domain.MediaVideo}
	}
	return &scriptedAdapter{
		providerName: provider,
		channelKind:  domain.ChannelOfficialMCP,
		caps: domain.CapabilitySet{
			MediaKinds: mediaKinds,
		},
		calls: make(map[string]accountCallCounts),
	}
}

func (a *scriptedAdapter) Name() string                       { return a.providerName }
func (a *scriptedAdapter) Channel() domain.ChannelKind        { return a.channelKind }
func (a *scriptedAdapter) Capabilities() domain.CapabilitySet { return a.caps }

func (a *scriptedAdapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	a.mu.Lock()
	c := a.calls[accountID]
	c.Prepare++
	a.calls[accountID] = c
	fn := a.prepareFn
	a.mu.Unlock()

	if fn != nil {
		return fn(ctx, accountID, spec)
	}
	return adapter.PreparedPayload{
		Provider:  a.providerName,
		AccountID: accountID,
		Params:    map[string]any{"prompt": spec.Prompt},
	}, nil
}

func (a *scriptedAdapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	a.mu.Lock()
	c := a.calls[prepared.AccountID]
	c.Submit++
	a.calls[prepared.AccountID] = c
	callNum := c.Submit
	fn := a.submitFn
	a.mu.Unlock()

	if fn != nil {
		return fn(ctx, prepared)
	}
	return adapter.UpstreamReceipt{
		Provider:      a.providerName,
		AccountID:     prepared.AccountID,
		UpstreamJobID: fmt.Sprintf("up-%s-%d", prepared.AccountID, callNum),
	}, nil
}

func (a *scriptedAdapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	a.mu.Lock()
	c := a.calls[receipt.AccountID]
	c.Poll++
	a.calls[receipt.AccountID] = c
	fn := a.pollFn
	a.mu.Unlock()

	if fn != nil {
		return fn(ctx, receipt)
	}
	return adapter.UpstreamStatus{
		Phase:     domain.PhaseSucceeded,
		Progress:  100,
		MediaURLs: []string{"/v1/media/files/" + receipt.UpstreamJobID + ".png"},
	}, nil
}

func (a *scriptedAdapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	a.mu.Lock()
	c := a.calls[accountID]
	c.Reconcile++
	a.calls[accountID] = c
	fn := a.reconcileFn
	a.mu.Unlock()

	if fn != nil {
		return fn(ctx, accountID, idempotencyKey)
	}
	return adapter.UpstreamStatus{}, errors.New("unexpected reconcile call")
}

func (a *scriptedAdapter) Quota(_ context.Context, _ string) (adapter.QuotaSnapshot, error) {
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
}

func (a *scriptedAdapter) callsFor(accountID string) accountCallCounts {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.calls[accountID]
}

func (a *scriptedAdapter) totalSubmits() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	total := 0
	for _, c := range a.calls {
		total += c.Submit
	}
	return total
}
