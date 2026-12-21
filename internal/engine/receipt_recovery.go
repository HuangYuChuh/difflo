package engine

import (
	"context"
	"errors"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type pendingQuery struct {
	ctx   context.Context
	timer *time.Timer
}

func (e *Engine) pauseQuery(entry *jobEntry, code, message string) {
	entry.mu.Lock()
	entry.retryQuery = true
	j := &entry.job
	changed := j.Phase != domain.PhaseReconciling || j.ErrorCode != code || j.ErrorText != message
	j.Phase, j.ErrorCode, j.ErrorText = domain.PhaseReconciling, code, message
	j.UpdatedAt = e.now()
	if changed {
		entry.emitLocked(j.UpdatedAt)
	}
	entry.mu.Unlock()
	_ = e.persistJob(entry)
}

func (e *Engine) deferPoll(entry *jobEntry, err error) {
	switch {
	case errors.Is(err, adapter.ErrReceiptIdentity):
		e.pauseQuery(entry, "identity_pending", "cannot verify original account and region for this receipt")
	case errors.Is(err, adapter.ErrOriginalLoginRequired):
		e.pauseQuery(entry, "authorization_pending", "authorize the original account to resume this task")
	default:
		e.pauseQuery(entry, "query_pending", "upstream query unavailable, retrying original task")
	}
}

// 等待授权或取回作品期间保留任务、订阅和幂等键。等待者不占用执行协程。
func (e *Engine) scheduleQuery(ctx context.Context, entry *jobEntry) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if !entry.retryQuery || entry.cancelRequested || e.closed || ctx.Err() != nil {
		return false
	}
	p := &pendingQuery{ctx: ctx}
	e.pending[entry] = p
	p.timer = time.AfterFunc(30*time.Second, func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if e.pending[entry] == p {
			e.resumeQueryLocked(entry)
		}
	})
	return true
}

func (e *Engine) wakeQuery(entry *jobEntry) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.resumeQueryLocked(entry)
}

// 即使恰好收到关机或取消信号，也要先登记已落盘的扣款。
func (e *Engine) restoreReceipt(ctx context.Context, entry *jobEntry, idx int, restorer adapter.ReceiptRestorer,
	settler *reservationSettler, saved *adapter.UpstreamReceipt) (adapter.UpstreamReceipt, error) {
	readCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.SettleTimeout)
	defer cancel()
	r, err := restorer.RestoreReceipt(readCtx, settler.res.AccountID, entry.specSnapshot().IdempotencyKey, saved)
	if err != nil {
		if errors.Is(err, adapter.ErrSubmitUncertain) && saved == nil {
			// 无回执时也可能已扣款，释放名额不能令余额恢复精确。
			settler.markSubmitted(0, false)
			entry.finishFailed(idx, "submit_uncertain", "submission unconfirmed, do not resubmit", entry.snapshot().Progress, e.now())
			_ = e.persistJob(entry)
		} else {
			e.pauseQuery(entry, "receipt_pending", sanitizeErrorText(err.Error()))
		}
		return adapter.UpstreamReceipt{}, err
	}
	settler.markSubmitted(r.CreditCost, r.CreditCostKnown)
	if saved == nil || *saved != r {
		entry.markCommitted(idx, r, e.now())
		if err := e.persistJob(entry); err != nil {
			e.pauseQuery(entry, "receipt_pending", "could not persist recovered receipt")
			return adapter.UpstreamReceipt{}, err
		}
	}
	return r, nil
}

func (e *Engine) resumeQueryLocked(entry *jobEntry) {
	p := e.pending[entry]
	if p == nil {
		return
	}
	p.timer.Stop()
	delete(e.pending, entry)
	entry.mu.Lock()
	entry.retryQuery = false
	j := entry.job
	entry.mu.Unlock()
	idx := len(j.Attempts) - 1
	start := j.CreatedAt
	if idx >= 0 {
		start = j.Attempts[idx].StartedAt
	}
	s := newRecoveredReservationSettler(e.ledger, ledger.Reservation{
		ID: j.ReservationID, AccountID: j.AccountID, BucketKind: j.BucketKind,
		Estimated: e.cfg.DefaultEstimatedCost,
	}, e.cfg.SettleTimeout)
	e.wg.Add(1)
	go e.runRecoveredCommittedJob(p.ctx, entry, e.adapters[j.Provider], j.Provider, j.AccountID, j.Receipt, idx, start, s)
}
