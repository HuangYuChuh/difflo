package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

// Recover 从 Store 加载所有未终态任务并按阶段幂等分流恢复：
// - 已提交或提交不确定态：锁定原账号进入 PhaseReconciling 对账（必要时衔接 Poll），绝不换号重发；
// - 准备期未提交态：释放残留预占槽位并重新从 Phase 1 执行。
func (e *Engine) Recover(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if e == nil || e.ledger == nil {
		return ErrLedgerRequired
	}
	if e.cfg.Store == nil {
		return nil
	}

	e.submitMu.Lock()
	defer e.submitMu.Unlock()

	if err := e.claimLocked(ctx); err != nil {
		return err
	}

	nonTerminal, err := e.cfg.Store.ListNonTerminal(ctx)
	if err != nil {
		return err
	}
	e.mu.RLock()
	starting := len(e.jobsByID) == 0
	e.mu.RUnlock()
	for name, provider := range e.adapters {
		tracker, ok := provider.(adapter.AccountingTracker)
		if !ok || !starting {
			continue
		}
		var keys []string
		for _, job := range nonTerminal {
			channel, _, _, _ := resolveRecoveryAffinity(job)
			if channel == name && isSubmitCommittedOrUncertain(job) {
				keys = append(keys, job.Spec.IdempotencyKey)
			}
		}
		if err := tracker.RecoverAccounting(ctx, keys); err != nil {
			return fmt.Errorf("engine: recover %s accounting: %w", name, err)
		}
	}
	if len(nonTerminal) == 0 {
		return nil
	}

	type scheduledRecovery struct {
		jobID     string
		idemKey   string
		jobCtx    context.Context
		jobCancel context.CancelFunc
		entry     *jobEntry
		committed bool
		adp       adapter.ProviderAdapter
		provider  string
		accountID string
		receipt   *adapter.UpstreamReceipt
		attempt   int
		startedAt time.Time
		settler   *reservationSettler
	}

	scheduled := make([]scheduledRecovery, 0, len(nonTerminal))
	rollbackScheduled := func() {
		if len(scheduled) == 0 {
			return
		}
		e.mu.Lock()
		for _, item := range scheduled {
			delete(e.jobsByID, item.jobID)
			if item.idemKey != "" {
				delete(e.jobsByIdem, item.idemKey)
			}
			if item.jobCancel != nil {
				item.jobCancel()
			}
			item.entry.closeSubscribers()
			close(item.entry.done)
		}
		e.mu.Unlock()
	}

	for _, persisted := range nonTerminal {
		if err := ctx.Err(); err != nil {
			rollbackScheduled()
			return err
		}

		cloned := cloneJob(persisted)
		origIdemKey := strings.TrimSpace(cloned.Spec.IdempotencyKey)
		cloned.Spec.IdempotencyKey = origIdemKey
		committedOrUncertain := isSubmitCommittedOrUncertain(cloned)

		idemKeyForIndex := origIdemKey
		if !committedOrUncertain && idemKeyForIndex == "" {
			idemKeyForIndex = generateUniqueID("idem")
			cloned.Spec.IdempotencyKey = idemKeyForIndex
		}

		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			rollbackScheduled()
			return ErrEngineClosed
		}
		if active, exists := e.jobsByID[cloned.ID]; exists {
			e.resumeQueryLocked(active)
			e.mu.Unlock()
			continue
		}
		if idemKeyForIndex != "" {
			if _, exists := e.jobsByIdem[idemKeyForIndex]; exists {
				e.mu.Unlock()
				continue
			}
		}

		now := e.now()
		jobCtx, jobCancel := context.WithCancel(e.bgCtx)
		entry := newJobEntry(cloned, now, e.cfg.SubscriberBufferSize, jobCancel)
		e.jobsByID[cloned.ID] = entry
		if idemKeyForIndex != "" {
			e.jobsByIdem[idemKeyForIndex] = entry
		}
		e.mu.Unlock()

		if committedOrUncertain {
			provider, accountID, bucketKind, reservationID := resolveRecoveryAffinity(cloned)
			estimatedCost := e.estimateCost(cloned.Spec, domain.RouteDecision{
				Provider:   provider,
				AccountID:  accountID,
				BucketKind: bucketKind,
			})
			if isFinitePositive(cloned.CreditCost) {
				estimatedCost = cloned.CreditCost
			}
			settler := newRecoveredReservationSettler(e.ledger, ledger.Reservation{
				ID:         reservationID,
				AccountID:  accountID,
				BucketKind: bucketKind,
				Estimated:  estimatedCost,
			}, e.cfg.SettleTimeout)

			attemptIdx, startedAt := entry.prepareForCommittedRecovery(provider, accountID, bucketKind, reservationID, now)

			if provider == "" || accountID == "" {
				_ = settler.Release()
				entry.finishFailed(attemptIdx, "recover_missing_affinity", "cannot reconcile committed job without bound provider and account", cloned.Progress, e.now())
				_ = e.persistJob(entry)
				jobCancel()
				close(entry.done)
				continue
			}

			adp := e.adapters[provider]
			if adp == nil && !e.cfg.JournalProviders[provider] {
				_ = settler.Release()
				entry.finishFailed(attemptIdx, "adapter_not_found", fmt.Sprintf("provider adapter %q is not registered for recovery", provider), cloned.Progress, e.now())
				_ = e.persistJob(entry)
				jobCancel()
				close(entry.done)
				continue
			}

			_ = e.persistJob(entry)
			var receiptCopy *adapter.UpstreamReceipt
			if cloned.Receipt != nil {
				rc := *cloned.Receipt
				receiptCopy = &rc
			}

			scheduled = append(scheduled, scheduledRecovery{
				jobID:     cloned.ID,
				idemKey:   idemKeyForIndex,
				jobCtx:    jobCtx,
				jobCancel: jobCancel,
				entry:     entry,
				committed: true,
				adp:       adp,
				provider:  provider,
				accountID: accountID,
				receipt:   receiptCopy,
				attempt:   attemptIdx,
				startedAt: startedAt,
				settler:   settler,
			})
			continue
		}

		residualIDs := entry.resetForUnsubmittedRecovery(now)
		for _, resID := range residualIDs {
			e.releaseStaleReservation(resID)
		}
		_ = e.persistJob(entry)

		scheduled = append(scheduled, scheduledRecovery{
			jobID:     cloned.ID,
			idemKey:   idemKeyForIndex,
			jobCtx:    jobCtx,
			jobCancel: jobCancel,
			entry:     entry,
			committed: false,
		})
	}

	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		rollbackScheduled()
		return ErrEngineClosed
	}
	e.wg.Add(len(scheduled))
	e.mu.Unlock()

	for _, item := range scheduled {
		if item.committed {
			go e.runRecoveredCommittedJob(
				item.jobCtx,
				item.entry,
				item.adp,
				item.provider,
				item.accountID,
				item.receipt,
				item.attempt,
				item.startedAt,
				item.settler,
			)
		} else {
			go e.runJob(item.jobCtx, item.entry)
		}
	}

	return nil
}

func isSubmitCommittedOrUncertain(j Job) bool {
	switch j.Phase {
	case domain.PhaseCommitted, domain.PhaseRunning, domain.PhaseReconciling:
		return true
	}
	return j.Receipt != nil || j.SubmitAttempted
}

func resolveRecoveryAffinity(j Job) (provider string, accountID string, bucketKind domain.BucketKind, reservationID string) {
	provider = strings.TrimSpace(j.Provider)
	accountID = strings.TrimSpace(j.AccountID)
	bucketKind = j.BucketKind
	reservationID = strings.TrimSpace(j.ReservationID)

	if j.Receipt != nil {
		if provider == "" {
			provider = strings.TrimSpace(j.Receipt.Provider)
		}
		if accountID == "" {
			accountID = strings.TrimSpace(j.Receipt.AccountID)
		}
	}

	for i := len(j.Attempts) - 1; i >= 0; i-- {
		att := j.Attempts[i]
		if provider == "" && strings.TrimSpace(att.Provider) != "" {
			provider = strings.TrimSpace(att.Provider)
		}
		if accountID == "" && strings.TrimSpace(att.AccountID) != "" {
			accountID = strings.TrimSpace(att.AccountID)
		}
		if bucketKind == "" && att.BucketKind != "" {
			bucketKind = att.BucketKind
		}
		if reservationID == "" && strings.TrimSpace(att.ReservationID) != "" {
			reservationID = strings.TrimSpace(att.ReservationID)
		}
	}
	return provider, accountID, bucketKind, reservationID
}

func (e *Engine) releaseStaleReservation(reservationID string) {
	trimmed := strings.TrimSpace(reservationID)
	if trimmed == "" || e == nil || e.ledger == nil {
		return
	}
	settler := newRecoveredReservationSettler(e.ledger, ledger.Reservation{ID: trimmed}, e.cfg.SettleTimeout)
	_ = settler.Release()
}

func (e *Engine) runRecoveredCommittedJob(
	jobCtx context.Context,
	entry *jobEntry,
	adp adapter.ProviderAdapter,
	provider string,
	accountID string,
	receipt *adapter.UpstreamReceipt,
	attemptIdx int,
	attemptStartedAt time.Time,
	settler *reservationSettler,
) {
	// Register finalizeRunner FIRST so LIFO defer executes settler.Release() BEFORE finalizeRunner calls wg.Done().
	defer e.finalizeRunner(jobCtx, entry)

	keepReservationForRecovery := false
	defer func() {
		if !keepReservationForRecovery && !entry.retryQuery {
			_ = settler.Release()
		}
	}()

	if adp == nil {
		if receipt != nil && receipt.AccountID == accountID && receipt.Provider == provider {
			settler.markSubmitted(receipt.CreditCost, receipt.CreditCostKnown)
		}
		e.pauseQuery(entry, "adapter_pending", "restore the original provider configuration to resume this task")
		return
	}
	if restorer, ok := adp.(adapter.ReceiptRestorer); ok {
		r, err := e.restoreReceipt(jobCtx, entry, attemptIdx, restorer, settler, receipt)
		if err != nil {
			return
		}
		keepReservationForRecovery = e.pollLoop(jobCtx, entry, attemptIdx, attemptStartedAt, adp, r, settler)
		return
	}

	if e.shouldAbortRun(jobCtx, entry) {
		if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled before recovery reconciliation") {
			keepReservationForRecovery = true
			return
		}
		_ = settler.Release()
		return
	}

	hasReceipt := receipt != nil && strings.TrimSpace(receipt.UpstreamJobID) != ""
	var pinnedReceipt adapter.UpstreamReceipt
	if hasReceipt {
		pinnedReceipt = *receipt
		pinnedReceipt.Provider = provider
		pinnedReceipt.AccountID = accountID
		settler.markSubmitted(pinnedReceipt.CreditCost, pinnedReceipt.CreditCostKnown)
	}

	idemKey := strings.TrimSpace(entry.specSnapshot().IdempotencyKey)
	if idemKey == "" {
		if hasReceipt {
			if entry.updateNonTerminalProgress(attemptIdx, domain.PhaseRunning, entry.snapshot().Progress, e.now()) {
				_ = e.persistJob(entry)
			}
			keepReservationForRecovery = e.pollLoop(jobCtx, entry, attemptIdx, attemptStartedAt, adp, pinnedReceipt, settler)
			return
		}
		_ = settler.Release()
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), accountID, false, finishTime.Sub(attemptStartedAt))
		entry.finishFailed(
			attemptIdx,
			"reconcile_missing_idempotency_key",
			fmt.Sprintf("reconcile on account %q failed: missing idempotency key and upstream receipt", accountID),
			0,
			finishTime,
		)
		_ = e.persistJob(entry)
		return
	}

	reconcileCtx, reconcileCancel := context.WithTimeout(jobCtx, e.cfg.ReconcileTimeout)
	defer reconcileCancel()

	for {
		status, recErr := adp.Reconcile(reconcileCtx, accountID, idemKey)
		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled during recovery reconciliation") {
				keepReservationForRecovery = true
				return
			}
			_ = settler.Release()
			return
		}

		if recErr != nil {
			timedOut := errors.Is(recErr, context.DeadlineExceeded) || errors.Is(reconcileCtx.Err(), context.DeadlineExceeded)
			if hasReceipt && !timedOut {
				if entry.updateNonTerminalProgress(attemptIdx, domain.PhaseRunning, entry.snapshot().Progress, e.now()) {
					_ = e.persistJob(entry)
				}
				keepReservationForRecovery = e.pollLoop(jobCtx, entry, attemptIdx, attemptStartedAt, adp, pinnedReceipt, settler)
				return
			}

			_ = settler.Release()
			errCode := "reconcile_error"
			if errors.Is(recErr, adapter.ErrSubmitUncertain) {
				errCode = "submit_uncertain"
			} else if timedOut {
				errCode = "reconcile_timeout"
			}
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), accountID, false, finishTime.Sub(attemptStartedAt))
			entry.finishFailed(
				attemptIdx,
				errCode,
				fmt.Sprintf("reconcile on account %q failed: %v", accountID, recErr),
				0,
				finishTime,
			)
			_ = e.persistJob(entry)
			return
		}

		if e.settleIfTerminal(entry, attemptIdx, attemptStartedAt, status, settler) {
			return
		}

		if hasReceipt {
			nextPhase := domain.PhaseRunning
			if status.Phase == domain.PhaseCommitted {
				nextPhase = domain.PhaseCommitted
			}
			if entry.updateNonTerminalProgress(attemptIdx, nextPhase, status.Progress, e.now()) {
				_ = e.persistJob(entry)
			}
			keepReservationForRecovery = e.pollLoop(jobCtx, entry, attemptIdx, attemptStartedAt, adp, pinnedReceipt, settler)
			return
		}

		if status.Phase == domain.PhaseQueued || status.Phase == domain.PhaseCommitted || status.Phase == domain.PhaseRunning {
			settler.markSubmitted(status.CreditCost, status.CreditCostKnown)
		}
		if entry.updateNonTerminalProgress(attemptIdx, domain.PhaseReconciling, status.Progress, e.now()) {
			_ = e.persistJob(entry)
		}

		timer := time.NewTimer(e.cfg.PollInterval)
		select {
		case <-jobCtx.Done():
			timer.Stop()
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled while reconciling") {
				keepReservationForRecovery = true
				return
			}
			_ = settler.Release()
			return
		case <-reconcileCtx.Done():
			timer.Stop()
			if e.shouldAbortRun(jobCtx, entry) {
				if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled") {
					keepReservationForRecovery = true
					return
				}
				_ = settler.Release()
				return
			}
			_ = settler.Release()
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), accountID, false, finishTime.Sub(attemptStartedAt))
			entry.finishFailed(
				attemptIdx,
				"reconcile_timeout",
				fmt.Sprintf("reconcile on account %q timed out while upstream remained non-terminal", accountID),
				status.Progress,
				finishTime,
			)
			_ = e.persistJob(entry)
			return
		case <-timer.C:
		}
	}
}
