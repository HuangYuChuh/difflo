package engine

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

// Engine 编排两阶段异步媒体生成状态机，保证准备期自动故障转移与提交后零双扣费。
type Engine struct {
	ledger   ledger.Ledger
	adapters map[string]adapter.ProviderAdapter
	cfg      Config

	bgCtx    context.Context
	bgCancel context.CancelFunc

	submitMu   sync.Mutex
	mu         sync.RWMutex
	closed     bool
	jobsByID   map[string]*jobEntry
	jobsByIdem map[string]*jobEntry
	pending    map[*jobEntry]*pendingQuery

	wg         sync.WaitGroup
	closeOnce  sync.Once
	allStopped chan struct{}
	execution  io.Closer
	closeErr   error
}

// New 初始化两阶段异步任务状态机。
func New(l ledger.Ledger, adapters map[string]adapter.ProviderAdapter, cfg Config) *Engine {
	bgCtx, bgCancel := context.WithCancel(context.Background())
	return &Engine{
		ledger:     l,
		adapters:   maps.Clone(adapters),
		cfg:        normalizeConfig(cfg),
		bgCtx:      bgCtx,
		bgCancel:   bgCancel,
		jobsByID:   make(map[string]*jobEntry),
		jobsByIdem: make(map[string]*jobEntry),
		pending:    make(map[*jobEntry]*pendingQuery),
		allStopped: make(chan struct{}),
	}
}

// SubmitTimeout 返回引擎当前生效的单次上游提交超时时间。
func (e *Engine) SubmitTimeout() time.Duration {
	if e == nil {
		return 0
	}
	return e.cfg.SubmitTimeout
}

// Submit 校验任务参数、执行幂等键去重（含持久化存储回查）、立即持久化初始任务并启动后台状态机。
func (e *Engine) Submit(ctx context.Context, spec domain.JobSpec) (Job, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if e == nil || e.ledger == nil {
		return Job{}, ErrLedgerRequired
	}

	cleanSpec, err := validateAndCloneSpec(spec)
	if err != nil {
		return Job{}, err
	}

	e.submitMu.Lock()
	defer e.submitMu.Unlock()
	if err := e.claimLocked(ctx); err != nil {
		return Job{}, err
	}

	var previous Job
	idemKey := strings.TrimSpace(cleanSpec.IdempotencyKey)
	if idemKey != "" {
		cleanSpec.IdempotencyKey = idemKey
		previous, err = e.previousSubmission(ctx, idemKey)
		if err != nil {
			return Job{}, err
		}
		if previous.ID != "" && !previous.canRetryFinal(cleanSpec) {
			return previous, nil
		}
	} else {
		idemKey = generateUniqueID("idem")
		cleanSpec.IdempotencyKey = idemKey
	}

	now := e.now()
	initialJob := Job{
		Spec:      cleanSpec,
		Phase:     domain.PhaseQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}
	if previous.ID == "" {
		initialJob.ID = generateUniqueID("job")
	} else {
		// 确认前一次失败已经写入，不能让旧协程覆盖本次准备状态。
		if entry, ok := e.lookupByIdem(idemKey); ok {
			select {
			case <-entry.done:
			case <-ctx.Done():
				return Job{}, ctx.Err()
			}
		}
		initialJob.ID = previous.ID
		initialJob.CreatedAt = previous.CreatedAt
		initialJob.Attempts = previous.Attempts
	}

	if e.cfg.Store != nil {
		if err := e.cfg.Store.Save(ctx, initialJob); err != nil {
			return Job{}, err
		}
	}

	e.mu.Lock()
	jobCtx, jobCancel := context.WithCancel(e.bgCtx)
	entry := newJobEntry(initialJob, now, e.cfg.SubscriberBufferSize, jobCancel)
	e.jobsByID[initialJob.ID] = entry
	e.jobsByIdem[idemKey] = entry
	e.wg.Add(1)
	snap := entry.snapshot()
	e.mu.Unlock()

	go e.runJob(jobCtx, entry)
	return snap, nil
}

func (e *Engine) previousSubmission(ctx context.Context, key string) (Job, error) {
	if entry, ok := e.lookupByIdem(key); ok {
		return entry.snapshot(), nil
	}
	if e.cfg.Store == nil {
		return Job{}, nil
	}
	job, err := e.cfg.Store.GetByIdempotencyKey(ctx, key)
	if errors.Is(err, ErrJobNotFound) {
		return Job{}, nil
	}
	return cloneJob(job), err
}

// 仅接受对同一草稿的再次确认。结果不明或已扣费的任务始终只读。
func (j Job) canRetryFinal(spec domain.JobSpec) bool {
	if spec.Draft == nil || j.Spec.Draft == nil || *j.Spec.Draft != *spec.Draft || j.Spec.Model != spec.Model ||
		j.Phase != domain.PhaseFailed || isSubmitCommittedOrUncertain(j) || j.Accounting != nil || j.CreditCost != 0 {
		return false
	}
	switch j.ErrorCode {
	case "no_eligible_account", "slot_acquire_failed", "prepare_failed", "candidate_ineligible", "submit_rejected":
		return true
	}
	return false
}

// Get 返回指定任务的完整状态快照副本（内存未命中时回查持久化 Store）。
func (e *Engine) Get(jobID string) (Job, error) {
	if e == nil {
		return Job{}, ErrJobNotFound
	}
	trimmed := strings.TrimSpace(jobID)
	if trimmed == "" {
		return Job{}, ErrJobNotFound
	}
	if entry, ok := e.lookupJob(trimmed); ok {
		return entry.snapshot(), nil
	}
	if e.cfg.Store != nil {
		persisted, err := e.cfg.Store.Get(context.Background(), trimmed)
		if err != nil {
			return Job{}, err
		}
		return cloneJob(persisted), nil
	}
	return Job{}, ErrJobNotFound
}

// Cancel 取消未终态任务，中断在途调用并释放未结算预占槽位。
func (e *Engine) Cancel(ctx context.Context, jobID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if e == nil {
		return ErrJobNotFound
	}

	trimmed := strings.TrimSpace(jobID)
	if trimmed == "" {
		return ErrJobNotFound
	}

	entry, ok := e.lookupJob(trimmed)
	if !ok {
		if e.cfg.Store == nil {
			return ErrJobNotFound
		}
		return e.cancelPersistedUnhydrated(ctx, trimmed)
	}
	if !entry.requestCancel() {
		if entry.isShutdownPreserved() {
			return ErrEngineClosed
		}
		return ErrJobAlreadyTerminal
	}

	e.wakeQuery(entry)
	select {
	case <-entry.done:
		finalSnap := entry.snapshot()
		if finalSnap.Phase != domain.PhaseCanceled {
			if entry.isShutdownPreserved() {
				return ErrEngineClosed
			}
			return ErrJobAlreadyTerminal
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) cancelPersistedUnhydrated(ctx context.Context, jobID string) error {
	e.submitMu.Lock()
	if entry, ok := e.lookupJob(jobID); ok {
		e.submitMu.Unlock()
		if !entry.requestCancel() {
			if entry.isShutdownPreserved() {
				return ErrEngineClosed
			}
			return ErrJobAlreadyTerminal
		}
		e.wakeQuery(entry)
		select {
		case <-entry.done:
			if entry.snapshot().Phase != domain.PhaseCanceled {
				return ErrJobAlreadyTerminal
			}
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	defer e.submitMu.Unlock()

	if err := e.claimLocked(ctx); err != nil {
		return err
	}

	persisted, err := e.cfg.Store.Get(ctx, jobID)
	if err != nil {
		return err
	}
	if isTerminalPhase(persisted.Phase) {
		return ErrJobAlreadyTerminal
	}

	provider, account, _, resID := resolveRecoveryAffinity(persisted)
	if restorer, ok := e.adapters[provider].(adapter.ReceiptRestorer); ok && isSubmitCommittedOrUncertain(persisted) {
		r, err := restorer.RestoreReceipt(ctx, account, persisted.Spec.IdempotencyKey, persisted.Receipt)
		if err != nil && !errors.Is(err, adapter.ErrSubmitUncertain) {
			return err
		}
		if err == nil {
			persisted.Receipt = &r
		}
		if r := persisted.Receipt; r != nil && r.CreditCostKnown {
			persisted.CreditCost = r.CreditCost
			if marker, ok := e.ledger.(ledger.SubmittedHoldMarker); ok && resID != "" {
				err := marker.MarkReservationSubmitted(ctx, resID, r.CreditCost)
				if err != nil && !isStaleReservationError(err) {
					return err
				}
			}
		} else if marker, ok := e.ledger.(ledger.PendingChargeMarker); ok && resID != "" {
			err := marker.MarkReservationPending(ctx, resID)
			if err != nil && !isStaleReservationError(err) {
				return err
			}
		}
	}
	e.releaseStaleReservation(resID)
	for _, att := range persisted.Attempts {
		if att.FinishedAt.IsZero() && att.ReservationID != "" && att.ReservationID != resID {
			e.releaseStaleReservation(att.ReservationID)
		}
	}

	now := e.now()
	persisted.Phase = domain.PhaseCanceled
	persisted.ErrorCode = "job_canceled"
	persisted.ErrorText = "job canceled"
	persisted.UpdatedAt = now
	for i := range persisted.Attempts {
		if persisted.Attempts[i].FinishedAt.IsZero() {
			persisted.Attempts[i].Stage = string(domain.PhaseCanceled)
			persisted.Attempts[i].Error = "job canceled"
			persisted.Attempts[i].FinishedAt = now
		}
	}
	if err := e.cfg.Store.Save(ctx, persisted); err != nil {
		return err
	}
	e.closeAccounting(persisted)
	return nil
}

// Subscribe 订阅任务实时阶段变更与进度流，慢消费者不会阻塞状态机推进。
func (e *Engine) Subscribe(jobID string) (<-chan Event, func(), error) {
	if e == nil {
		return nil, nil, ErrJobNotFound
	}
	trimmed := strings.TrimSpace(jobID)
	if trimmed == "" {
		return nil, nil, ErrJobNotFound
	}
	if entry, ok := e.lookupJob(trimmed); ok {
		ch, unsub := entry.subscribe()
		return ch, unsub, nil
	}
	if e.cfg.Store != nil {
		persisted, err := e.cfg.Store.Get(context.Background(), trimmed)
		if err != nil {
			return nil, nil, err
		}
		if isTerminalPhase(persisted.Phase) {
			ch := make(chan Event, 1)
			ts := persisted.UpdatedAt
			if ts.IsZero() {
				ts = e.now()
			}
			ch <- Event{
				JobID:      persisted.ID,
				Phase:      persisted.Phase,
				Provider:   persisted.Provider,
				AccountID:  persisted.AccountID,
				Progress:   persisted.Progress,
				MediaURLs:  slices.Clone(persisted.MediaURLs),
				ErrorCode:  persisted.ErrorCode,
				ErrorText:  persisted.ErrorText,
				CreditCost: persisted.CreditCost,
				Accounting: persisted.ReportedAccounting(),
				Timestamp:  ts,
			}
			close(ch)
			return ch, func() {}, nil
		}
	}
	return nil, nil, ErrJobNotFound
}

// Close 停止接受新任务，中断所有在途后台任务并等待清理退出。
func (e *Engine) Close(ctx context.Context) error {
	if e == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	e.closeOnce.Do(func() {
		e.submitMu.Lock()
		e.mu.Lock()
		e.closed = true
		e.bgCancel()
		for entry := range e.pending {
			e.resumeQueryLocked(entry)
		}
		e.mu.Unlock()
		e.submitMu.Unlock()

		go func() {
			e.wg.Wait()
			if e.execution != nil {
				e.closeErr = e.execution.Close()
			}
			close(e.allStopped)
		}()
	})

	select {
	case <-e.allStopped:
		return e.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown 是 Close 的等价关闭方法。
func (e *Engine) Shutdown(ctx context.Context) error {
	return e.Close(ctx)
}

func (e *Engine) isClosed() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.closed
}

func (e *Engine) lookupJob(jobID string) (*jobEntry, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	entry, ok := e.jobsByID[jobID]
	return entry, ok
}

func (e *Engine) lookupByIdem(idemKey string) (*jobEntry, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	entry, ok := e.jobsByIdem[idemKey]
	return entry, ok
}

func (e *Engine) now() time.Time {
	return e.cfg.Clock()
}

func (e *Engine) estimateCost(spec domain.JobSpec, decision domain.RouteDecision) float64 {
	if e.cfg.CostEstimator != nil {
		if cost := e.cfg.CostEstimator(spec, decision); isFiniteNonNegative(cost) {
			return cost
		}
	}
	return e.cfg.DefaultEstimatedCost
}

func (e *Engine) shouldAbortRun(jobCtx context.Context, entry *jobEntry) bool {
	return entry.isCancelRequested() || jobCtx.Err() != nil
}

func (e *Engine) abortOrCancel(jobCtx context.Context, entry *jobEntry, attemptIdx int, reason string) (persistShutdown bool) {
	if e.cfg.Store != nil && jobCtx.Err() != nil && entry.tryPreserveForShutdown() {
		return true
	}
	entry.finishCanceled(attemptIdx, "job_canceled", reason, e.now())
	_ = e.persistJob(entry)
	return false
}

func (e *Engine) finalizeRunner(jobCtx context.Context, entry *jobEntry) {
	if r := recover(); r != nil {
		entry.finishFailed(-1, "internal_panic", fmt.Sprintf("job execution panicked: %v", r), 0, e.now())
		_ = e.persistJob(entry)
	} else if !entry.isTerminal() {
		if e.scheduleQuery(jobCtx, entry) {
			e.wg.Done()
			return
		}
		if entry.isShutdownPreserved() || (e.cfg.Store != nil && jobCtx.Err() != nil && entry.tryPreserveForShutdown()) {
			entry.closeSubscribers()
		} else if e.shouldAbortRun(jobCtx, entry) {
			if entry.retryQuery {
				e.releaseStaleReservation(entry.snapshot().ReservationID)
			}
			entry.finishCanceled(-1, "job_canceled", "job canceled", e.now())
			_ = e.persistJob(entry)
		} else {
			entry.finishFailed(-1, "internal_error", "job exited without terminal phase", 0, e.now())
			_ = e.persistJob(entry)
		}
	}
	if snap := entry.snapshot(); isTerminalPhase(snap.Phase) {
		e.closeAccounting(snap)
	}
	if entry.cancelFn != nil {
		entry.cancelFn()
	}
	close(entry.done)
	e.wg.Done()
}

func (e *Engine) closeAccounting(job Job) {
	provider, account, _, _ := resolveRecoveryAffinity(job)
	closer, ok := e.adapters[provider].(adapter.AccountingTracker)
	if !ok || (job.Receipt == nil && !job.SubmitAttempted) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), e.cfg.SettleTimeout)
	defer cancel()
	if err := closer.CloseAccounting(ctx, account, job.Spec.IdempotencyKey, job.Receipt); err != nil {
		log.Printf("difflo engine: close accounting: %s", sanitizeErrorText(err.Error()))
	}
}

func (e *Engine) persistJob(entry *jobEntry) error {
	if e == nil || e.cfg.Store == nil || entry == nil {
		return nil
	}
	entry.persistMu.Lock()
	defer entry.persistMu.Unlock()

	snap := entry.snapshot()
	timeout := e.cfg.SettleTimeout
	if timeout <= 0 {
		timeout = defaultSettleTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := e.cfg.Store.Save(ctx, snap); err != nil {
		log.Printf("difflo engine: persist job %s (phase=%s) failed: %s", snap.ID, snap.Phase, sanitizeErrorText(err.Error()))
		return err
	}
	return nil
}

func (e *Engine) recordHealthOutcome(jobID string, accountID string, succeeded bool, latency time.Duration) {
	recorder, ok := e.ledger.(ledger.HealthRecorder)
	if !ok || strings.TrimSpace(accountID) == "" {
		return
	}
	if latency < 0 {
		latency = 0
	}
	timeout := e.cfg.SettleTimeout
	if timeout <= 0 {
		timeout = defaultSettleTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	if err := recorder.RecordOutcome(ctx, accountID, succeeded, latency); err != nil {
		cleanMsg := sanitizeErrorText(err.Error())
		log.Printf("difflo engine: health outcome writeback failed (job=%s account=%s succeeded=%t): %s", jobID, accountID, succeeded, cleanMsg)
		if e.cfg.OnHealthRecordError != nil {
			func() {
				defer func() {
					if r := recover(); r != nil {
						log.Printf("difflo engine: OnHealthRecordError callback panicked (job=%s account=%s): %s", jobID, accountID, sanitizeErrorText(fmt.Sprint(r)))
					}
				}()
				e.cfg.OnHealthRecordError(jobID, accountID, errors.New(cleanMsg))
			}()
		}
	}
}
