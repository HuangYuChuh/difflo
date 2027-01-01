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
		code, msg := e.diagnoseNoEligibleAccount(planSpec, accounts)
		entry.finishFailed(-1, code, msg, 0, e.now())
		_ = e.persistJob(entry)
		return
	}

	failedAccounts := make(map[string]bool, len(candidates))
	invalidSpecProviders := make(map[string]bool)
	triedAccountBuckets := make(map[accountBucketKey]bool, len(candidates))
	triedCount := 0
	ineligibleCount := 0
	var invalidSpecErr error
	var lastErr error
	var lastCode string
	failedStage := "preparation"

	for _, decision := range candidates {
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, -1, "job canceled during candidate selection")
			return
		}
		if failedAccounts[decision.AccountID] || invalidSpecProviders[decision.Provider] {
			continue
		}
		abKey := accountBucketKey{accountID: decision.AccountID, bucketKind: decision.BucketKind}
		if triedAccountBuckets[abKey] {
			continue
		}
		triedAccountBuckets[abKey] = true
		triedCount++

		cand, blacklistAccount, code, attemptErr, ok := e.tryPrepareCandidate(jobCtx, entry, decision)
		if !ok {
			if e.shouldAbortRun(jobCtx, entry) {
				e.abortOrCancel(jobCtx, entry, -1, "job canceled during candidate failover")
				return
			}
			if blacklistAccount {
				failedAccounts[decision.AccountID] = true
			}
			if code == "invalid_parameter" || errors.Is(attemptErr, adapter.ErrInvalidSpec) {
				invalidSpecProviders[decision.Provider] = true
				if invalidSpecErr == nil && attemptErr != nil {
					invalidSpecErr = attemptErr
				}
			}
			if code == "candidate_ineligible" {
				ineligibleCount++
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
		if errors.Is(rejectErr, adapter.ErrInvalidSpec) {
			invalidSpecProviders[decision.Provider] = true
			if invalidSpecErr == nil {
				invalidSpecErr = rejectErr
			}
			lastCode = "invalid_parameter"
		} else if errors.Is(rejectErr, adapter.ErrCandidateIneligible) {
			ineligibleCount++
			lastCode = "candidate_ineligible"
		} else if isTransientThrottleError(rejectErr) {
			lastCode = "flow_rate_limited"
		} else {
			lastCode = "submit_rejected"
		}
		failedStage = "pre-commit submission"
		if rejectErr != nil {
			lastErr = rejectErr
		}
	}

	if e.shouldAbortRun(jobCtx, entry) {
		e.abortOrCancel(jobCtx, entry, -1, "job canceled")
		return
	}

	if triedCount > 0 && ineligibleCount == triedCount {
		if reqTier, tierReason := domain.RequiredFlowTier(planSpec); reqTier != domain.FlowTierUnknown {
			msg := fmt.Sprintf("no eligible Flow account satisfies required tier %s: %s", reqTier, tierReason)
			if lastErr != nil {
				msg = fmt.Sprintf("no eligible Flow account satisfies required tier %s (%s): %s", reqTier, tierReason, sanitizeErrorText(lastErr.Error()))
			}
			entry.finishFailed(-1, "insufficient_tier", msg, 0, e.now())
			_ = e.persistJob(entry)
			return
		}
	}

	if invalidSpecErr != nil && failedStage == "preparation" {
		lastCode = "invalid_parameter"
		lastErr = invalidSpecErr
	}
	if lastCode == "" {
		lastCode = "all_candidates_failed"
	}
	errMsg := fmt.Sprintf("all candidate accounts failed during %s", failedStage)
	if lastErr != nil {
		errMsg = fmt.Sprintf("all %d candidate attempt(s) failed during %s: %s", triedCount, failedStage, sanitizeErrorText(lastErr.Error()))
	}
	entry.finishFailed(-1, lastCode, errMsg, 0, e.now())
	_ = e.persistJob(entry)
}

func (e *Engine) tryPrepareCandidate(
	jobCtx context.Context,
	entry *jobEntry,
	decision domain.RouteDecision,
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
	estimatedCost := e.estimateCost(spec, decision)
	res, acqErr := e.acquireAccountSlot(jobCtx, decision.AccountID, spec.Kind, decision.BucketKind, estimatedCost)
	if acqErr != nil {
		if e.shouldAbortRun(jobCtx, entry) {
			e.abortOrCancel(jobCtx, entry, attemptIdx, "job canceled while acquiring slot")
			return preparedCandidate{}, false, "", nil, false
		}
		entry.finishAttemptError(attemptIdx, "acquire_slot", sanitizeErrorText(acqErr.Error()), e.now())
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

		if errors.Is(prepErr, adapter.ErrInvalidSpec) {
			entry.finishAttemptError(attemptIdx, "prepare_invalid", attemptNote, finishTime)
			_ = e.persistJob(entry)
			return preparedCandidate{}, true, "invalid_parameter", prepErr, false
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
			if isTransientThrottleError(prepErr) {
				e.markThrottleCooldown(jobCtx, entry.id(), decision.AccountID, cleanReason)
			} else {
				e.recordAccountFailure(entry.id(), decision.AccountID, isRateLimitError(prepErr), cleanReason)
				if e.cfg.PrepareCooldown > 0 {
					_ = e.ledger.MarkCooldown(jobCtx, decision.AccountID, e.cfg.PrepareCooldown, cleanReason)
				}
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
			stage := "submit_rejected"
			if errors.Is(submitErr, adapter.ErrCandidateIneligible) {
				stage = "prepare_ineligible"
			}
			entry.finishAttemptError(cand.attemptIdx, stage, attemptNote, finishTime)
			_ = e.persistJob(entry)
			if !errors.Is(submitErr, context.Canceled) && !errors.Is(submitErr, adapter.ErrCandidateIneligible) {
				e.recordHealthOutcome(entry.id(), cand.decision.AccountID, false, finishTime.Sub(cand.startedAt))
				if isTransientThrottleError(submitErr) {
					e.markThrottleCooldown(jobCtx, entry.id(), cand.decision.AccountID, cleanReason)
				} else {
					e.recordAccountFailure(entry.id(), cand.decision.AccountID, isRateLimitError(submitErr), cleanReason)
					if e.cfg.PrepareCooldown > 0 {
						_ = e.ledger.MarkCooldown(jobCtx, cand.decision.AccountID, e.cfg.PrepareCooldown, cleanReason)
					}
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

func (e *Engine) pollIntervalFor(adp adapter.ProviderAdapter, kind domain.MediaKind) time.Duration {
	if policy, ok := adp.(adapter.PollPolicy); ok {
		return max(policy.MinPollInterval(kind), e.cfg.PollInterval)
	}
	return e.cfg.PollInterval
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
	kind := entry.specSnapshot().Kind
	interval := e.pollIntervalFor(adp, kind)
	pollWindowCtx, pollWindowCancel := context.WithTimeout(jobCtx, e.pollTimeoutFor(kind))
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

		timer := time.NewTimer(interval)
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
			msg := fmt.Sprintf("reconcile on account %q failed: %s", accountID, sanitizeErrorText(recErr.Error()))
			if triggerErr != nil {
				msg = fmt.Sprintf("reconcile on account %q failed after %s: %s", accountID, sanitizeErrorText(triggerErr.Error()), sanitizeErrorText(recErr.Error()))
			}
			finishTime := e.now()
			e.recordHealthOutcome(entry.id(), ledgerAccountID, false, finishTime.Sub(attemptStartedAt))
			hasHardRateLimit := (isRateLimitError(triggerErr) && !isTransientThrottleError(triggerErr)) ||
				(isRateLimitError(recErr) && !isTransientThrottleError(recErr))
			if !hasHardRateLimit && (isTransientThrottleError(triggerErr) || isTransientThrottleError(recErr)) {
				e.markThrottleCooldown(context.Background(), entry.id(), ledgerAccountID, msg)
			} else {
				e.recordAccountFailure(entry.id(), ledgerAccountID, hasHardRateLimit, msg)
			}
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
			timeoutMsg := fmt.Sprintf("reconcile on account %q timed out while upstream remained non-terminal", accountID)
			e.recordHealthOutcome(entry.id(), ledgerAccountID, false, finishTime.Sub(attemptStartedAt))
			if isTransientThrottleError(triggerErr) {
				e.markThrottleCooldown(context.Background(), entry.id(), ledgerAccountID, timeoutMsg)
			} else {
				e.recordAccountFailure(entry.id(), ledgerAccountID, isRateLimitError(triggerErr), timeoutMsg)
			}
			entry.finishFailed(
				attemptIdx,
				"reconcile_timeout",
				timeoutMsg,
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
			persisted, pErr := e.cfg.MediaPersister(persistCtx, job.Spec.Kind, mediaURLs)
			cancel()
			if pErr != nil {
				if resumable {
					e.pauseQuery(entry, "media_pending", "media download pending, retrying original task")
					return true
				}
				finishTime := e.now()
				e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
				e.resetAccountFailures(entry.id(), settler.res.AccountID)
				entry.finishFailed(attemptIdx, "media_persist_failed", fmt.Sprintf("persist generated media failed: %s", sanitizeErrorText(pErr.Error())), status.Progress, finishTime)
				_ = e.persistJob(entry)
				return true
			}
			mediaURLs = persisted
		}
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), settler.res.AccountID, true, finishTime.Sub(attemptStartedAt))
		e.resetAccountFailures(entry.id(), settler.res.AccountID)
		entry.finishSucceeded(attemptIdx, mediaURLs, actualCost, finishTime)
		_ = e.persistJob(entry)
		return true

	case domain.PhaseFailed:
		_ = settler.Release()
		errCode := status.ErrorCode
		if errCode == "" {
			errCode = "upstream_failed"
		}
		errText := sanitizeErrorText(status.ErrorText)
		if errText == "" {
			errText = "upstream job failed"
		}
		finishTime := e.now()
		e.recordHealthOutcome(entry.id(), settler.res.AccountID, false, finishTime.Sub(attemptStartedAt))
		if isTransientThrottleStatus(status) {
			e.markThrottleCooldown(context.Background(), entry.id(), settler.res.AccountID, fmt.Sprintf("%s: %s", errCode, errText))
		} else {
			e.recordAccountFailure(entry.id(), settler.res.AccountID, isRateLimitStatus(status), fmt.Sprintf("%s: %s", errCode, errText))
		}
		entry.finishFailed(attemptIdx, errCode, errText, status.Progress, finishTime)
		_ = e.persistJob(entry)
		return true

	case domain.PhaseCanceled:
		_ = settler.Release()
		entry.finishCanceled(attemptIdx, status.ErrorCode, sanitizeErrorText(status.ErrorText), e.now())
		_ = e.persistJob(entry)
		return true

	default:
		return false
	}
}
