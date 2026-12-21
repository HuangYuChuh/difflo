package kling

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	accountingSourceBalanceDelta  = "balance_delta_single_task"
	accountingReasonLegacy        = "legacy_missing_evidence"
	accountingReasonConcurrent    = "concurrent_activity"
	accountingReasonMissingBefore = "missing_balance_before"
	accountingReasonMissingAfter  = "missing_balance_after"
	accountingReasonQueryFailed   = "balance_query_failed"
	accountingReasonNotDecreased  = "balance_not_decreased"
	accountingReasonIncreased     = "balance_increased"
	accountingReasonConflict      = "conflicting_evidence"
	accountingReasonIdentity      = "identity_unverified"
	accountingReasonInterrupted   = "task_interrupted"
	accountingReasonUncertain     = "submit_uncertain"
	accountingReasonStore         = "evidence_unavailable"
)

func pendingReview(reason string) *domain.CreditAccounting {
	return &domain.CreditAccounting{Status: domain.CreditPendingReview, Reason: reason}
}

func (p *Provider) CloseAccounting(ctx context.Context, account, key string, r *adapter.UpstreamReceipt) error {
	c, err := p.account(account)
	if err != nil {
		return err
	}
	if r != nil {
		if r.AccountID != account {
			return ErrJournalAffinity
		}
		_, err = p.finishAccounting(ctx, c.region, *r, domain.PhaseCanceled)
		return err
	}
	rec, err := p.journal.Lookup(ctx, c.region, account, key)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = p.journal.completeObservation(ctx, c.region, account, rec.TaskTraceID.String(), nil, accountingReasonUncertain)
	return err
}

func (p *Provider) finishAccounting(ctx context.Context, region Region, r adapter.UpstreamReceipt, phase domain.JobPhase) (*domain.CreditAccounting, error) {
	if r.TaskTraceID == "" {
		return pendingReview(accountingReasonLegacy), nil
	}
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	row := p.journal.db.QueryRowContext(readCtx, journalSelect+" WHERE j.trace_id=?", r.TaskTraceID)
	rec, err := readRecord(row, region, r.AccountID)
	if errors.Is(err, sql.ErrNoRows) {
		return pendingReview(accountingReasonLegacy), nil
	}
	if err != nil {
		return nil, err
	}
	if r.Provider != ProviderName || rec.BindingID != r.BindingID || r.UpstreamJobID != string(region)+":"+rec.GenerationID {
		return nil, ErrJournalAffinity
	}
	if rec.closed {
		return rec.Accounting(), nil
	}
	reason := rec.Accounting().Reason
	if phase != domain.PhaseSucceeded {
		reason = accountingReasonInterrupted
	} else if !r.CreditCostKnown && reason == accountingReasonMissingAfter {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		c, err := p.account(r.AccountID)
		if err != nil {
			return nil, err
		}
		b, accessErr := c.accessFor(ctx, r.AccountID, "account.credit.read")
		switch {
		case errors.Is(accessErr, ErrJournalAffinity):
			reason = accountingReasonIdentity
		case accessErr != nil:
			reason = accountingReasonQueryFailed
		case r.BindingID != c.store.BindingID(c.prefix, b.Subject):
			reason = accountingReasonIdentity
		default:
			after, err := c.balance(ctx, r.AccountID, b)
			if err == nil {
				return p.journal.RecordBalanceAfter(ctx, region, r.AccountID, r.TaskTraceID, after)
			}
			reason = accountingReasonQueryFailed
		}
	}
	return p.journal.completeObservation(ctx, region, r.AccountID, r.TaskTraceID, nil, reason)
}

// Accounting 只在同一身份、无重叠的完整窗口内展示余额净减少额。
func (r JournalRecord) Accounting() *domain.CreditAccounting {
	switch {
	case r.Credits != nil:
		return domain.OfficialCredits(*r.Credits)
	case r.reason == accountingReasonConflict || r.reason == accountingReasonLegacy || r.reason == accountingReasonUncertain:
		return pendingReview(r.reason)
	case strings.TrimSpace(r.BindingID) == "":
		return pendingReview(accountingReasonIdentity)
	case r.balanceBefore == nil:
		return pendingReview(accountingReasonMissingBefore)
	case r.concurrent:
		return pendingReview(accountingReasonConcurrent)
	case r.reason != "":
		return pendingReview(r.reason)
	case !r.closed || r.balanceAfter == nil:
		return pendingReview(accountingReasonMissingAfter)
	}
	delta := *r.balanceBefore - *r.balanceAfter
	if delta < -1e-9 {
		return pendingReview(accountingReasonIncreased)
	}
	if delta <= 1e-9 {
		return pendingReview(accountingReasonNotDecreased)
	}
	if rounded := math.Round(delta*1e9) / 1e9; math.Abs(delta-rounded) <= 1e-11 {
		delta = rounded
	}
	return &domain.CreditAccounting{Status: domain.CreditEstimated, Amount: &delta, Source: accountingSourceBalanceDelta}
}
