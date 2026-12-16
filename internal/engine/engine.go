package engine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"maps"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/router"
)

// Engine 编排两阶段异步媒体生成状态机，保证准备期自动故障转移与提交后零双扣费。
type Engine struct {
	ledger   ledger.Ledger
	adapters map[string]adapter.ProviderAdapter
	cfg      Config

	bgCtx    context.Context
	bgCancel context.CancelFunc

	mu         sync.RWMutex
	closed     bool
	jobsByID   map[string]*jobEntry
	jobsByIdem map[string]*jobEntry

	wg         sync.WaitGroup
	closeOnce  sync.Once
	allStopped chan struct{}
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
		allStopped: make(chan struct{}),
	}
}

// Submit 校验任务参数、执行幂等键并发去重并启动后台状态机。
func (e *Engine) Submit(ctx context.Context, spec domain.JobSpec) (Job, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return Job{}, err
		}
	}
	if e == nil || e.ledger == nil {
		return Job{}, ErrLedgerRequired
	}

	cleanSpec, err := validateAndCloneSpec(spec)
	if err != nil {
		return Job{}, err
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return Job{}, ErrEngineClosed
	}

	idemKey := strings.TrimSpace(cleanSpec.IdempotencyKey)
	if idemKey != "" {
		cleanSpec.IdempotencyKey = idemKey
		if existing, ok := e.jobsByIdem[idemKey]; ok {
			e.mu.Unlock()
			return existing.snapshot(), nil
		}
	} else {
		idemKey = generateUniqueID("idem")
		cleanSpec.IdempotencyKey = idemKey
	}

	now := e.now()
	jobID := generateUniqueID("job")
	jobCtx, jobCancel := context.WithCancel(e.bgCtx)
	initialJob := Job{
		ID:        jobID,
		Spec:      cleanSpec,
		Phase:     domain.PhaseQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}
	entry := newJobEntry(initialJob, now, e.cfg.SubscriberBufferSize, jobCancel)
	e.jobsByID[jobID] = entry
	e.jobsByIdem[idemKey] = entry
	e.wg.Add(1)
	snap := entry.snapshot()
	e.mu.Unlock()

	go e.runJob(jobCtx, entry)
	return snap, nil
}

// Get 返回指定任务的完整状态快照副本。
func (e *Engine) Get(jobID string) (Job, error) {
	if e == nil {
		return Job{}, ErrJobNotFound
	}
	entry, ok := e.lookupJob(jobID)
	if !ok {
		return Job{}, ErrJobNotFound
	}
	return entry.snapshot(), nil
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

	entry, ok := e.lookupJob(jobID)
	if !ok {
		return ErrJobNotFound
	}
	if !entry.requestCancel() {
		return ErrJobAlreadyTerminal
	}

	select {
	case <-entry.done:
		finalSnap := entry.snapshot()
		if finalSnap.Phase != domain.PhaseCanceled {
			return ErrJobAlreadyTerminal
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Subscribe 订阅任务实时阶段变更与进度流，慢消费者不会阻塞状态机推进。
func (e *Engine) Subscribe(jobID string) (<-chan Event, func(), error) {
	if e == nil {
		return nil, nil, ErrJobNotFound
	}
	entry, ok := e.lookupJob(jobID)
	if !ok {
		return nil, nil, ErrJobNotFound
	}
	ch, unsub := entry.subscribe()
	return ch, unsub, nil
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
		e.mu.Lock()
		e.closed = true
		e.mu.Unlock()

		e.bgCancel()
		go func() {
			e.wg.Wait()
			close(e.allStopped)
		}()
	})

	select {
	case <-e.allStopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown 是 Close 的等价关闭方法。
func (e *Engine) Shutdown(ctx context.Context) error {
	return e.Close(ctx)
}

func (e *Engine) lookupJob(jobID string) (*jobEntry, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	entry, ok := e.jobsByID[jobID]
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

func (e *Engine) isJobCanceled(jobCtx context.Context, entry *jobEntry) bool {
	return entry.isCancelRequested() || jobCtx.Err() != nil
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

type preparedCandidate struct {
	attemptIdx int
	startedAt  time.Time
	decision   domain.RouteDecision
	adapter    adapter.ProviderAdapter
	settler    *reservationSettler
	prepared   adapter.PreparedPayload
}

type accountBucketKey struct {
	accountID  string
	bucketKind domain.BucketKind
}

func (e *Engine) runJob(jobCtx context.Context, entry *jobEntry) {
	defer func() {
		if r := recover(); r != nil {
			entry.finishFailed(-1, "internal_panic", fmt.Sprintf("job execution panicked: %v", r), 0, e.now())
		}
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(-1, "job_canceled", "job canceled", e.now())
		} else {
			entry.finishFailed(-1, "internal_error", "job exited without terminal phase", 0, e.now())
		}
		if entry.cancelFn != nil {
			entry.cancelFn()
		}
		close(entry.done)
		e.wg.Done()
	}()

	if e.isJobCanceled(jobCtx, entry) {
		entry.finishCanceled(-1, "job_canceled", "job canceled before preparation", e.now())
		return
	}

	entry.transitionPhase(domain.PhasePreparing, e.now())

	cand, ok := e.prepareWithFailover(jobCtx, entry)
	if !ok {
		return
	}

	e.commitAndConverge(jobCtx, entry, cand)
}

func (e *Engine) prepareWithFailover(jobCtx context.Context, entry *jobEntry) (preparedCandidate, bool) {
	accounts, err := e.ledger.Snapshot(jobCtx)
	if err != nil {
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(-1, "job_canceled", "job canceled during ledger snapshot", e.now())
			return preparedCandidate{}, false
		}
		entry.finishFailed(-1, "ledger_snapshot_error", fmt.Sprintf("snapshot accounts failed: %v", err), 0, e.now())
		return preparedCandidate{}, false
	}

	now := e.now()
	planSpec := entry.specSnapshot()
	var probeGranted map[string]bool
	if e.cfg.ProbeGranter != nil {
		probeGranted = e.cfg.ProbeGranter(now, accounts)
	}

	candidates := router.Plan(now, planSpec, accounts, probeGranted)
	if len(candidates) == 0 {
		entry.finishFailed(-1, "no_eligible_account", "no eligible provider account matched job requirements", 0, e.now())
		return preparedCandidate{}, false
	}

	failedAccounts := make(map[string]bool, len(candidates))
	triedAccountBuckets := make(map[accountBucketKey]bool, len(candidates))
	triedCount := 0
	var lastErr error
	var lastCode string

	for _, decision := range candidates {
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(-1, "job_canceled", "job canceled during candidate selection", e.now())
			return preparedCandidate{}, false
		}
		if failedAccounts[decision.AccountID] {
			continue
		}
		abKey := accountBucketKey{accountID: decision.AccountID, bucketKind: decision.BucketKind}
		if triedAccountBuckets[abKey] {
			continue
		}
		triedAccountBuckets[abKey] = true
		triedCount++

		cand, blacklistAccount, code, attemptErr, ok := e.tryPrepareCandidate(jobCtx, entry, decision)
		if ok {
			return cand, true
		}
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(-1, "job_canceled", "job canceled during candidate failover", e.now())
			return preparedCandidate{}, false
		}
		if blacklistAccount {
			failedAccounts[decision.AccountID] = true
		}
		if code != "" {
			lastCode = code
		}
		if attemptErr != nil {
			lastErr = attemptErr
		}
	}

	if e.isJobCanceled(jobCtx, entry) {
		entry.finishCanceled(-1, "job_canceled", "job canceled", e.now())
		return preparedCandidate{}, false
	}

	if lastCode == "" {
		lastCode = "all_candidates_failed"
	}
	errMsg := "all candidate accounts failed during preparation"
	if lastErr != nil {
		errMsg = fmt.Sprintf("all %d candidate attempt(s) failed during preparation: %v", triedCount, lastErr)
	}
	entry.finishFailed(-1, lastCode, errMsg, 0, e.now())
	return preparedCandidate{}, false
}

func (e *Engine) tryPrepareCandidate(
	jobCtx context.Context,
	entry *jobEntry,
	decision domain.RouteDecision,
) (cand preparedCandidate, blacklistAccount bool, errCode string, attemptErr error, ok bool) {
	attemptStartedAt := e.now()
	attemptIdx := entry.startAttempt(decision, attemptStartedAt)

	adp, hasAdapter := e.adapters[decision.Provider]
	if !hasAdapter || adp == nil {
		errMsg := fmt.Sprintf("provider adapter %q is not registered", decision.Provider)
		entry.finishAttemptError(attemptIdx, "lookup_adapter", errMsg, e.now())
		return preparedCandidate{}, true, "adapter_not_found", errors.New(errMsg), false
	}

	spec := entry.specSnapshot()
	estimatedCost := e.estimateCost(spec, decision)
	res, acqErr := e.ledger.AcquireSlot(jobCtx, decision.AccountID, decision.BucketKind, estimatedCost, e.cfg.LeaseTTL)
	if acqErr != nil {
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled while acquiring slot", e.now())
			return preparedCandidate{}, false, "", nil, false
		}
		entry.finishAttemptError(attemptIdx, "acquire_slot", acqErr.Error(), e.now())
		return preparedCandidate{}, false, "slot_acquire_failed", acqErr, false
	}

	settler := newReservationSettler(e.ledger, res, e.cfg.SettleTimeout)
	handedOff := false
	defer func() {
		if !handedOff {
			_ = settler.Release()
		}
	}()

	entry.updateAttemptStage(attemptIdx, "prepare", res.ID, e.now())

	prepCtx, prepCancel := context.WithTimeout(jobCtx, e.cfg.PrepareTimeout)
	prepared, prepErr := adp.Prepare(prepCtx, decision.AccountID, spec)
	prepCancel()

	if prepErr != nil {
		relErr := settler.Release()
		if e.isJobCanceled(jobCtx, entry) {
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled during preparation", e.now())
			return preparedCandidate{}, false, "", nil, false
		}

		finishTime := e.now()
		cleanReason := sanitizeErrorText(prepErr.Error())
		attemptNote := cleanReason
		if relErr != nil {
			attemptNote = fmt.Sprintf("%s (slot release error: %s)", cleanReason, sanitizeErrorText(relErr.Error()))
		}
		entry.finishAttemptError(attemptIdx, "prepare", attemptNote, finishTime)
		if !errors.Is(prepErr, context.Canceled) {
			e.recordHealthOutcome(entry.id(), decision.AccountID, false, finishTime.Sub(attemptStartedAt))
			if e.cfg.PrepareCooldown > 0 {
				_ = e.ledger.MarkCooldown(jobCtx, decision.AccountID, e.cfg.PrepareCooldown, cleanReason)
			}
		}
		return preparedCandidate{}, true, "prepare_failed", prepErr, false
	}

	if e.isJobCanceled(jobCtx, entry) {
		_ = settler.Release()
		entry.finishCanceled(attemptIdx, "job_canceled", "job canceled after preparation", e.now())
		return preparedCandidate{}, false, "", nil, false
	}

	prepared.Provider = decision.Provider
	prepared.AccountID = decision.AccountID
	handedOff = true

	return preparedCandidate{
		attemptIdx: attemptIdx,
		startedAt:  attemptStartedAt,
		decision:   decision,
		adapter:    adp,
		settler:    settler,
		prepared:   prepared,
	}, false, "", nil, true
}

func (e *Engine) commitAndConverge(jobCtx context.Context, entry *jobEntry, cand preparedCandidate) {
	defer func() {
		_ = cand.settler.Release()
	}()

	if e.isJobCanceled(jobCtx, entry) {
		_ = cand.settler.Release()
		entry.finishCanceled(cand.attemptIdx, "job_canceled", "job canceled before submit", e.now())
		return
	}

	entry.updateAttemptStage(cand.attemptIdx, "submit", cand.settler.res.ID, e.now())

	submitCtx, submitCancel := context.WithTimeout(jobCtx, e.cfg.SubmitTimeout)
	receipt, submitErr := cand.adapter.Submit(submitCtx, cand.prepared)
	submitCancel()

	if submitErr != nil {
		if e.isJobCanceled(jobCtx, entry) {
			_ = cand.settler.Release()
			entry.finishCanceled(cand.attemptIdx, "job_canceled", "job canceled during submit", e.now())
			return
		}
		entry.updateAttemptStage(cand.attemptIdx, string(domain.PhaseReconciling), cand.settler.res.ID, e.now())
		entry.transitionPhase(domain.PhaseReconciling, e.now())
		e.reconcileOnSameAccount(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, cand.decision.AccountID, cand.settler, submitErr)
		return
	}

	if strings.TrimSpace(receipt.UpstreamJobID) == "" {
		if e.isJobCanceled(jobCtx, entry) {
			_ = cand.settler.Release()
			entry.finishCanceled(cand.attemptIdx, "job_canceled", "job canceled during submit", e.now())
			return
		}
		entry.updateAttemptStage(cand.attemptIdx, string(domain.PhaseReconciling), cand.settler.res.ID, e.now())
		entry.transitionPhase(domain.PhaseReconciling, e.now())
		e.reconcileOnSameAccount(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, cand.decision.AccountID, cand.settler, errors.New("upstream receipt missing job id"))
		return
	}

	receipt.Provider = cand.decision.Provider
	receipt.AccountID = cand.decision.AccountID

	entry.markCommitted(cand.attemptIdx, receipt, e.now())

	if e.isJobCanceled(jobCtx, entry) {
		_ = cand.settler.Release()
		entry.finishCanceled(cand.attemptIdx, "job_canceled", "job canceled after commit", e.now())
		return
	}

	e.pollLoop(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, receipt, cand.settler)
}

func (e *Engine) pollLoop(
	jobCtx context.Context,
	entry *jobEntry,
	attemptIdx int,
	attemptStartedAt time.Time,
	adp adapter.ProviderAdapter,
	receipt adapter.UpstreamReceipt,
	settler *reservationSettler,
) {
	pollWindowCtx, pollWindowCancel := context.WithTimeout(jobCtx, e.cfg.PollTimeout)
	defer pollWindowCancel()

	for {
		if e.isJobCanceled(jobCtx, entry) {
			_ = settler.Release()
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled before poll", e.now())
			return
		}

		callCtx := pollWindowCtx
		var callCancel context.CancelFunc
		if e.cfg.PollAttemptTimeout > 0 {
			callCtx, callCancel = context.WithTimeout(pollWindowCtx, e.cfg.PollAttemptTimeout)
		}
		status, pollErr := adp.Poll(callCtx, receipt)
		if callCancel != nil {
			callCancel()
		}

		if e.isJobCanceled(jobCtx, entry) {
			_ = settler.Release()
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled during poll", e.now())
			return
		}

		if pollErr != nil {
			entry.updateAttemptStage(attemptIdx, string(domain.PhaseReconciling), settler.res.ID, e.now())
			entry.transitionPhase(domain.PhaseReconciling, e.now())
			e.reconcileOnSameAccount(jobCtx, entry, attemptIdx, attemptStartedAt, adp, receipt.AccountID, settler, pollErr)
			return
		}

		if e.settleIfTerminal(entry, attemptIdx, attemptStartedAt, status, settler) {
			return
		}

		entry.updateNonTerminalProgress(attemptIdx, domain.PhaseRunning, status.Progress, e.now())

		timer := time.NewTimer(e.cfg.PollInterval)
		select {
		case <-jobCtx.Done():
			timer.Stop()
			_ = settler.Release()
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled while awaiting next poll", e.now())
			return
		case <-pollWindowCtx.Done():
			timer.Stop()
			if e.isJobCanceled(jobCtx, entry) {
				_ = settler.Release()
				entry.finishCanceled(attemptIdx, "job_canceled", "job canceled", e.now())
				return
			}
			entry.updateAttemptStage(attemptIdx, string(domain.PhaseReconciling), settler.res.ID, e.now())
			entry.transitionPhase(domain.PhaseReconciling, e.now())
			e.reconcileOnSameAccount(jobCtx, entry, attemptIdx, attemptStartedAt, adp, receipt.AccountID, settler, pollWindowCtx.Err())
			return
		case <-timer.C:
		}
	}
}

func (e *Engine) reconcileOnSameAccount(
	jobCtx context.Context,
	entry *jobEntry,
	attemptIdx int,
	attemptStartedAt time.Time,
	adp adapter.ProviderAdapter,
	accountID string,
	settler *reservationSettler,
	triggerErr error,
) {
	ledgerAccountID := accountID
	if settler != nil && strings.TrimSpace(settler.res.AccountID) != "" {
		ledgerAccountID = settler.res.AccountID
	}

	if e.isJobCanceled(jobCtx, entry) {
		_ = settler.Release()
		entry.finishCanceled(attemptIdx, "job_canceled", "job canceled before reconciliation", e.now())
		return
	}

	reconcileCtx, reconcileCancel := context.WithTimeout(jobCtx, e.cfg.ReconcileTimeout)
	defer reconcileCancel()

	idemKey := entry.specSnapshot().IdempotencyKey

	for {
		status, recErr := adp.Reconcile(reconcileCtx, accountID, idemKey)
		if e.isJobCanceled(jobCtx, entry) {
			_ = settler.Release()
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled during reconciliation", e.now())
			return
		}

		if recErr != nil {
			_ = settler.Release()
			errCode := "reconcile_error"
			if errors.Is(recErr, context.DeadlineExceeded) || errors.Is(reconcileCtx.Err(), context.DeadlineExceeded) {
				errCode = "reconcile_timeout"
			}
			msg := fmt.Sprintf("reconcile on account %q failed: %v", accountID, recErr)
			if triggerErr != nil {
				msg = fmt.Sprintf("reconcile on account %q failed after %v: %v", accountID, triggerErr, recErr)
			}
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), ledgerAccountID, false, finishTime.Sub(attemptStartedAt))
			entry.finishFailed(attemptIdx, errCode, msg, 0, finishTime)
			return
		}

		if e.settleIfTerminal(entry, attemptIdx, attemptStartedAt, status, settler) {
			return
		}

		entry.updateNonTerminalProgress(attemptIdx, domain.PhaseReconciling, status.Progress, e.now())

		timer := time.NewTimer(e.cfg.PollInterval)
		select {
		case <-jobCtx.Done():
			timer.Stop()
			_ = settler.Release()
			entry.finishCanceled(attemptIdx, "job_canceled", "job canceled while reconciling", e.now())
			return
		case <-reconcileCtx.Done():
			timer.Stop()
			if e.isJobCanceled(jobCtx, entry) {
				_ = settler.Release()
				entry.finishCanceled(attemptIdx, "job_canceled", "job canceled", e.now())
				return
			}
			_ = settler.Release()
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), ledgerAccountID, false, finishTime.Sub(attemptStartedAt))
			entry.finishFailed(
				attemptIdx,
				"reconcile_timeout",
				fmt.Sprintf("reconcile on account %q timed out while upstream remained non-terminal", accountID),
				status.Progress,
				finishTime,
			)
			return
		case <-timer.C:
		}
	}
}

func (e *Engine) settleIfTerminal(
	entry *jobEntry,
	attemptIdx int,
	attemptStartedAt time.Time,
	status adapter.UpstreamStatus,
	settler *reservationSettler,
) bool {
	switch status.Phase {
	case domain.PhaseSucceeded:
		actualCost := settler.res.Estimated
		if isFinitePositive(status.CreditCost) {
			actualCost = status.CreditCost
		}
		if err := settler.Commit(actualCost); err != nil {
			entry.finishFailed(attemptIdx, "ledger_commit_error", fmt.Sprintf("commit reservation %q failed: %v", settler.res.ID, err), status.Progress, e.now())
			return true
		}
		mediaURLs := status.MediaURLs
		if e.cfg.MediaPersister != nil && len(mediaURLs) > 0 {
			persistCtx, cancel := context.WithTimeout(e.bgCtx, e.cfg.PersistTimeout)
			persisted, pErr := e.cfg.MediaPersister(persistCtx, mediaURLs)
			cancel()
			if pErr != nil {
				finishTime := e.now()
				e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
				entry.finishFailed(attemptIdx, "media_persist_failed", fmt.Sprintf("persist generated media failed: %v", pErr), status.Progress, finishTime)
				return true
			}
			mediaURLs = persisted
		}
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
		entry.finishSucceeded(attemptIdx, mediaURLs, actualCost, finishTime)
		return true

	case domain.PhaseFailed:
		_ = settler.Release()
		errCode := status.ErrorCode
		if errCode == "" {
			errCode = "upstream_failed"
		}
		errText := status.ErrorText
		if errText == "" {
			errText = "upstream job failed"
		}
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), settler.res.AccountID, false, finishTime.Sub(attemptStartedAt))
		entry.finishFailed(attemptIdx, errCode, errText, status.Progress, finishTime)
		return true

	case domain.PhaseCanceled:
		_ = settler.Release()
		entry.finishCanceled(attemptIdx, status.ErrorCode, status.ErrorText, e.now())
		return true

	default:
		return false
	}
}
