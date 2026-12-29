package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/router"
)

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
	defer e.finalizeRunner(jobCtx, entry)

	if e.shouldAbortRun(jobCtx, entry) {
		e.abortOrCancel(jobCtx, entry, -1, "job canceled before preparation")
		return
	}

	if entry.transitionPhase(domain.PhasePreparing, e.now()) {
		_ = e.persistJob(entry)
	}

	e.executeWithPreCommitFailover(jobCtx, entry)
}

func (e *Engine) executeWithPreCommitFailover(jobCtx context.Context, entry *jobEntry) {
	accounts, err := e.ledger.Snapshot(jobCtx)
	if err != nil {
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, -1, "job canceled during ledger snapshot")
			return
		}
		entry.finishFailed(-1, "ledger_snapshot_error", fmt.Sprintf("snapshot accounts failed: %v", err), 0, e.now())
		_ = e.persistJob(entry)
		return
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
		_ = e.persistJob(entry)
		return
	}

	failedAccounts := make(map[string]bool, len(candidates))
	triedAccountBuckets := make(map[accountBucketKey]bool, len(candidates))
	triedCount := 0
	var lastErr error
	var lastCode string
	failedStage := "preparation"

	for _, decision := range candidates {
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, -1, "job canceled during candidate selection")
			return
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

		cand, blacklistAccount, code, attemptErr, ok := e.tryPrepareCandidate(jobCtx, entry, decision, accounts)
		if !ok {
			if e.shouldAbortRun(jobCtx, entry) {
				e.abortOrCancel(jobCtx, entry, -1, "job canceled during candidate failover")
				return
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
			continue
		}

		rejectedBeforeCommit, rejectErr := e.commitAndConverge(jobCtx, entry, cand)
		if !rejectedBeforeCommit {
			return
		}
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, -1, "job canceled during pre-commit failover")
			return
		}
		failedAccounts[decision.AccountID] = true
		lastCode = "submit_rejected"
		failedStage = "pre-commit submission"
		if rejectErr != nil {
			lastErr = rejectErr
		}
	}

	if e.shouldAbortRun(jobCtx, entry) {
		e.abortOrCancel(jobCtx, entry, -1, "job canceled")
		return
	}

	if lastCode == "" {
		lastCode = "all_candidates_failed"
	}
	errMsg := fmt.Sprintf("all candidate accounts failed during %s", failedStage)
	if lastErr != nil {
		errMsg = fmt.Sprintf("all %d candidate attempt(s) failed during %s: %v", triedCount, failedStage, lastErr)
	}
	entry.finishFailed(-1, lastCode, errMsg, 0, e.now())
	_ = e.persistJob(entry)
}

func (e *Engine) estimateReservationCost(spec domain.JobSpec, decision domain.RouteDecision, accounts []domain.AccountState) float64 {
	if e.cfg.CostEstimator == nil {
		if decision.UseRelax || decision.BucketKind == domain.BucketRelaxFree {
			return 0
		}
		for _, acc := range accounts {
			if acc.ID != decision.AccountID {
				continue
			}
			for _, b := range acc.Buckets {
				if b.Kind == decision.BucketKind && !b.KnownExact && b.Remaining <= 0 {
					return 0
				}
			}
			break
		}
	}
	return e.estimateCost(spec, decision)
}

func (e *Engine) tryPrepareCandidate(
	jobCtx context.Context,
	entry *jobEntry,
	decision domain.RouteDecision,
	accounts []domain.AccountState,
) (cand preparedCandidate, blacklistAccount bool, errCode string, attemptErr error, ok bool) {
	attemptStartedAt := e.now()
	attemptIdx := entry.startAttempt(decision, attemptStartedAt)
	_ = e.persistJob(entry)

	adp, hasAdapter := e.adapters[decision.Provider]
	if !hasAdapter || adp == nil {
		errMsg := fmt.Sprintf("provider adapter %q is not registered", decision.Provider)
		entry.finishAttemptError(attemptIdx, "lookup_adapter", errMsg, e.now())
		_ = e.persistJob(entry)
		return preparedCandidate{}, true, "adapter_not_found", errors.New(errMsg), false
	}

	spec := entry.specSnapshot()
	estimatedCost := e.estimateReservationCost(spec, decision, accounts)
	res, acqErr := e.ledger.AcquireSlot(jobCtx, decision.AccountID, decision.BucketKind, estimatedCost, e.cfg.LeaseTTL)
	if acqErr != nil {
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled while acquiring slot")
			return preparedCandidate{}, false, "", nil, false
		}
		entry.finishAttemptError(attemptIdx, "acquire_slot", acqErr.Error(), e.now())
		_ = e.persistJob(entry)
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
	_ = e.persistJob(entry)

	prepCtx, prepCancel := context.WithTimeout(jobCtx, e.cfg.PrepareTimeout)
	prepared, prepErr := adp.Prepare(prepCtx, decision.AccountID, spec)
	prepCancel()

	if prepErr != nil {
		relErr := settler.Release()
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled during preparation")
			return preparedCandidate{}, false, "", nil, false
		}

		finishTime := e.now()
		cleanReason := sanitizeErrorText(prepErr.Error())
		attemptNote := cleanReason
		if relErr != nil {
			attemptNote = fmt.Sprintf("%s (slot release error: %s)", cleanReason, sanitizeErrorText(relErr.Error()))
		}

		if errors.Is(prepErr, adapter.ErrCandidateIneligible) {
			entry.finishAttemptError(attemptIdx, "prepare_ineligible", attemptNote, finishTime)
			_ = e.persistJob(entry)
			return preparedCandidate{}, true, "candidate_ineligible", prepErr, false
		}

		entry.finishAttemptError(attemptIdx, "prepare", attemptNote, finishTime)
		_ = e.persistJob(entry)
		if !errors.Is(prepErr, context.Canceled) {
			e.recordHealthOutcome(entry.id(), decision.AccountID, false, finishTime.Sub(attemptStartedAt))
			if e.cfg.PrepareCooldown > 0 {
				_ = e.ledger.MarkCooldown(jobCtx, decision.AccountID, e.cfg.PrepareCooldown, cleanReason)
			}
		}
		return preparedCandidate{}, true, "prepare_failed", prepErr, false
	}

	if e.shouldAbortRun(jobCtx, entry) {
		_ = settler.Release()
		e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled after preparation")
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

func (e *Engine) commitAndConverge(jobCtx context.Context, entry *jobEntry, cand preparedCandidate) (rejectedBeforeCommit bool, rejectErr error) {
	keepReservationForRecovery := false
	defer func() {
		if !keepReservationForRecovery && !entry.retryQuery {
			_ = cand.settler.Release()
		}
	}()

	if e.shouldAbortRun(jobCtx, entry) {
		_ = cand.settler.Release()
		e.abortOrCancel(jobCtx, entry, cand.attemptIdx, "job canceled before submit")
		return false, nil
	}

	entry.markSubmitAttempted(cand.attemptIdx, cand.decision, cand.settler.res.ID, e.now())
	if err := e.persistJob(entry); err != nil {
		entry.revertSubmitAttempted(e.now())
		_ = cand.settler.Release()
		entry.finishFailed(cand.attemptIdx, "store_persist_error", fmt.Sprintf("persist pre-submit checkpoint failed: %v", err), 0, e.now())
		_ = e.persistJob(entry)
		return false, nil
	}

	submitCtx, submitCancel := context.WithTimeout(jobCtx, e.cfg.SubmitTimeout)
	receipt, submitErr := cand.adapter.Submit(submitCtx, cand.prepared)
	submitCancel()

	// 已有任务编号时，上游可能已扣费。即使同时返回错误，也必须绑定原账号查询。
	if submitErr != nil && strings.TrimSpace(receipt.UpstreamJobID) == "" {
		if _, ok := cand.adapter.(adapter.AccountingTracker); ok && errors.Is(submitErr, adapter.ErrSubmitUncertain) {
			cand.settler.markSubmitted(0, false)
		}
		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, cand.attemptIdx, "job canceled during submit") {
				keepReservationForRecovery = true
				return false, nil
			}
			_ = cand.settler.Release()
			return false, nil
		}

		if errors.Is(submitErr, adapter.ErrSubmitRejectedBeforeCommit) {
			entry.revertSubmitAttempted(e.now())
			relErr := cand.settler.Release()
			finishTime := e.now()
			cleanReason := sanitizeErrorText(submitErr.Error())
			attemptNote := cleanReason
			if relErr != nil {
				attemptNote = fmt.Sprintf("%s (slot release error: %s)", cleanReason, sanitizeErrorText(relErr.Error()))
			}
			entry.finishAttemptError(cand.attemptIdx, "submit_rejected", attemptNote, finishTime)
			_ = e.persistJob(entry)
			if !errors.Is(submitErr, context.Canceled) && !errors.Is(submitErr, adapter.ErrCandidateIneligible) {
				e.recordHealthOutcome(entry.id(), cand.decision.AccountID, false, finishTime.Sub(cand.startedAt))
				if e.cfg.PrepareCooldown > 0 {
					_ = e.ledger.MarkCooldown(jobCtx, cand.decision.AccountID, e.cfg.PrepareCooldown, cleanReason)
				}
			}
			return true, submitErr
		}

		entry.updateAttemptStage(cand.attemptIdx, string(domain.PhaseReconciling), cand.settler.res.ID, e.now())
		entry.transitionPhase(domain.PhaseReconciling, e.now())
		_ = e.persistJob(entry)
		keepReservationForRecovery = e.reconcileOnSameAccount(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, cand.decision.AccountID, cand.settler, submitErr)
		return false, nil
	}

	if strings.TrimSpace(receipt.UpstreamJobID) == "" {
		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, cand.attemptIdx, "job canceled during submit") {
				keepReservationForRecovery = true
				return false, nil
			}
			_ = cand.settler.Release()
			return false, nil
		}
		entry.updateAttemptStage(cand.attemptIdx, string(domain.PhaseReconciling), cand.settler.res.ID, e.now())
		entry.transitionPhase(domain.PhaseReconciling, e.now())
		_ = e.persistJob(entry)
		keepReservationForRecovery = e.reconcileOnSameAccount(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, cand.decision.AccountID, cand.settler, errors.New("upstream receipt missing job id"))
		return false, nil
	}

	receipt.Provider = cand.decision.Provider
	receipt.AccountID = cand.decision.AccountID

	entry.markCommitted(cand.attemptIdx, receipt, e.now())
	_ = e.persistJob(entry)
	cand.settler.markSubmitted(receipt.CreditCost, receipt.CreditCostKnown)

	if e.shouldAbortRun(jobCtx, entry) {
		if e.abortOrCancel(jobCtx, entry, cand.attemptIdx, "job canceled after commit") {
			keepReservationForRecovery = true
			return false, nil
		}
		_ = cand.settler.Release()
		return false, nil
	}

	keepReservationForRecovery = e.pollLoop(jobCtx, entry, cand.attemptIdx, cand.startedAt, cand.adapter, receipt, cand.settler)
	return false, nil
}

func (e *Engine) pollTimeoutFor(kind domain.MediaKind) time.Duration {
	if kind == domain.MediaVideo && e.cfg.VideoPollTimeout > 0 {
		return e.cfg.VideoPollTimeout
	}
	return e.cfg.PollTimeout
}

func (e *Engine) pollLoop(
	jobCtx context.Context,
	entry *jobEntry,
	attemptIdx int,
	attemptStartedAt time.Time,
	adp adapter.ProviderAdapter,
	receipt adapter.UpstreamReceipt,
	settler *reservationSettler,
) (keepReservation bool) {
	pollWindowCtx, pollWindowCancel := context.WithTimeout(jobCtx, e.pollTimeoutFor(entry.specSnapshot().Kind))
	defer pollWindowCancel()

	for {
		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled before poll") {
				return true
			}
			_ = settler.Release()
			return false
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

		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled during poll") {
				return true
			}
			_ = settler.Release()
			return false
		}

		if pollErr != nil {
			if _, resumable := adp.(adapter.ReceiptRestorer); resumable {
				e.deferPoll(entry, pollErr)
				return true
			}
			entry.updateAttemptStage(attemptIdx, string(domain.PhaseReconciling), settler.res.ID, e.now())
			entry.transitionPhase(domain.PhaseReconciling, e.now())
			_ = e.persistJob(entry)
			return e.reconcileOnSameAccount(jobCtx, entry, attemptIdx, attemptStartedAt, adp, receipt.AccountID, settler, pollErr)
		}

		if e.settleIfTerminal(entry, attemptIdx, attemptStartedAt, status, settler) {
			return false
		}

		if status.CreditCostKnown {
			settler.markSubmitted(status.CreditCost, true)
		}
		if entry.updateNonTerminalProgress(attemptIdx, domain.PhaseRunning, status.Progress, e.now()) {
			_ = e.persistJob(entry)
		}

		timer := time.NewTimer(e.cfg.PollInterval)
		select {
		case <-jobCtx.Done():
			timer.Stop()
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled while awaiting next poll") {
				return true
			}
			_ = settler.Release()
			return false
		case <-pollWindowCtx.Done():
			timer.Stop()
			if e.shouldAbortRun(jobCtx, entry) {
				if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled") {
					return true
				}
				_ = settler.Release()
				return false
			}
			if _, resumable := adp.(adapter.ReceiptRestorer); resumable {
				e.pauseQuery(entry, "query_pending", "upstream task still pending after polling window")
				return true
			}
			entry.updateAttemptStage(attemptIdx, string(domain.PhaseReconciling), settler.res.ID, e.now())
			entry.transitionPhase(domain.PhaseReconciling, e.now())
			_ = e.persistJob(entry)
			return e.reconcileOnSameAccount(jobCtx, entry, attemptIdx, attemptStartedAt, adp, receipt.AccountID, settler, pollWindowCtx.Err())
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
) (keepReservation bool) {
	ledgerAccountID := accountID
	if settler != nil && strings.TrimSpace(settler.res.AccountID) != "" {
		ledgerAccountID = settler.res.AccountID
	}

	if e.shouldAbortRun(jobCtx, entry) {
		if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled before reconciliation") {
			return true
		}
		_ = settler.Release()
		return false
	}

	if restorer, ok := adp.(adapter.ReceiptRestorer); ok {
		r, err := e.restoreReceipt(jobCtx, entry, attemptIdx, restorer, settler, nil)
		if err != nil {
			return entry.retryQuery
		}
		return e.pollLoop(jobCtx, entry, attemptIdx, attemptStartedAt, adp, r, settler)
	}

	reconcileCtx, reconcileCancel := context.WithTimeout(jobCtx, e.cfg.ReconcileTimeout)
	defer reconcileCancel()

	idemKey := entry.specSnapshot().IdempotencyKey

	for {
		status, recErr := adp.Reconcile(reconcileCtx, accountID, idemKey)
		if e.shouldAbortRun(jobCtx, entry) {
			if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled during reconciliation") {
				return true
			}
			_ = settler.Release()
			return false
		}

		if recErr != nil {
			_ = settler.Release()
			errCode := "reconcile_error"
			if errors.Is(recErr, adapter.ErrSubmitUncertain) || errors.Is(triggerErr, adapter.ErrSubmitUncertain) {
				errCode = "submit_uncertain"
			} else if errors.Is(recErr, context.DeadlineExceeded) || errors.Is(reconcileCtx.Err(), context.DeadlineExceeded) {
				errCode = "reconcile_timeout"
			}
			msg := fmt.Sprintf("reconcile on account %q failed: %v", accountID, recErr)
			if triggerErr != nil {
				msg = fmt.Sprintf("reconcile on account %q failed after %v: %v", accountID, triggerErr, recErr)
			}
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), ledgerAccountID, false, finishTime.Sub(attemptStartedAt))
			entry.finishFailed(attemptIdx, errCode, msg, 0, finishTime)
			_ = e.persistJob(entry)
			return false
		}

		if e.settleIfTerminal(entry, attemptIdx, attemptStartedAt, status, settler) {
			return false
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
				return true
			}
			_ = settler.Release()
			return false
		case <-reconcileCtx.Done():
			timer.Stop()
			if e.shouldAbortRun(jobCtx, entry) {
				if e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled") {
					return true
				}
				_ = settler.Release()
				return false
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
			_ = e.persistJob(entry)
			return false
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
	if isTerminalPhase(status.Phase) && status.Accounting != nil {
		entry.recordAccounting(status.Accounting)
	}
	switch status.Phase {
	case domain.PhaseSucceeded:
		job := entry.snapshot()
		_, resumable := e.adapters[job.Provider].(adapter.ReceiptRestorer)
		resumable = resumable && job.Receipt != nil
		actualCost := settler.res.Estimated
		if resumable && job.Receipt.CreditCostKnown && isFiniteNonNegative(job.Receipt.CreditCost) {
			actualCost = job.Receipt.CreditCost
		} else if status.CreditCostKnown && isFiniteNonNegative(status.CreditCost) {
			actualCost = status.CreditCost
		} else if isFinitePositive(status.CreditCost) {
			actualCost = status.CreditCost
		}
		known := !resumable || job.Receipt.CreditCostKnown || status.CreditCostKnown || isFinitePositive(status.CreditCost)
		if !known {
			actualCost = 0
		}
		if err := settler.commit(actualCost, known); err != nil {
			if resumable {
				e.pauseQuery(entry, "settlement_pending", "unable to settle original reservation")
				return true
			}
			entry.finishFailed(attemptIdx, "ledger_commit_error", fmt.Sprintf("commit reservation %q failed: %v", settler.res.ID, err), status.Progress, e.now())
			_ = e.persistJob(entry)
			return true
		}
		mediaURLs := status.MediaURLs
		if e.cfg.MediaPersister != nil && len(mediaURLs) > 0 {
			persistCtx, cancel := context.WithTimeout(e.bgCtx, e.cfg.PersistTimeout)
			persisted, pErr := e.cfg.MediaPersister(persistCtx, mediaURLs)
			cancel()
			if pErr != nil {
				if resumable {
					e.pauseQuery(entry, "media_pending", "media download pending, retrying original task")
					return true
				}
				finishTime := e.now()
				e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
				entry.finishFailed(attemptIdx, "media_persist_failed", fmt.Sprintf("persist generated media failed: %v", pErr), status.Progress, finishTime)
				_ = e.persistJob(entry)
				return true
			}
			mediaURLs = persisted
		}
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
		entry.finishSucceeded(attemptIdx, mediaURLs, actualCost, finishTime)
		_ = e.persistJob(entry)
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
		_ = e.persistJob(entry)
		return true

	case domain.PhaseCanceled:
		_ = settler.Release()
		entry.finishCanceled(attemptIdx, status.ErrorCode, status.ErrorText, e.now())
		_ = e.persistJob(entry)
		return true

	default:
		return false
	}
}
