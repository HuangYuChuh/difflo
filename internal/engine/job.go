package engine

import (
	"context"
	"errors"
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

type jobEntry struct {
	mu                sync.Mutex
	persistMu         sync.Mutex
	job               Job
	events            []Event
	subscribers       map[uint64]chan Event
	nextSubID         uint64
	subBufSize        int
	cancelRequested   bool
	retryQuery        bool
	shutdownPreserved bool
	cancelFn          context.CancelFunc
	done              chan struct{}
}

func newJobEntry(job Job, now time.Time, subBufSize int, cancelFn context.CancelFunc) *jobEntry {
	cloned := cloneJob(job)
	evTime := now
	if !cloned.UpdatedAt.IsZero() {
		evTime = cloned.UpdatedAt
	}
	initialEvent := Event{
		JobID:      cloned.ID,
		Phase:      cloned.Phase,
		Provider:   cloned.Provider,
		AccountID:  cloned.AccountID,
		Progress:   cloned.Progress,
		MediaURLs:  slices.Clone(cloned.MediaURLs),
		ErrorCode:  cloned.ErrorCode,
		ErrorText:  cloned.ErrorText,
		CreditCost: cloned.CreditCost,
		Accounting: cloned.ReportedAccounting(),
		Timestamp:  evTime,
	}
	return &jobEntry{
		job:         cloned,
		events:      []Event{initialEvent},
		subscribers: make(map[uint64]chan Event),
		subBufSize:  subBufSize,
		cancelFn:    cancelFn,
		done:        make(chan struct{}),
	}
}

func (e *jobEntry) id() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.job.ID
}

func (e *jobEntry) isTerminal() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return isTerminalPhase(e.job.Phase)
}

func (e *jobEntry) snapshot() Job {
	e.mu.Lock()
	defer e.mu.Unlock()
	return cloneJob(e.job)
}

func (e *jobEntry) specSnapshot() domain.JobSpec {
	e.mu.Lock()
	defer e.mu.Unlock()
	spec := e.job.Spec
	spec.Draft = e.job.Spec.Draft.Clone()
	spec.ReferenceIDs = slices.Clone(e.job.Spec.ReferenceIDs)
	spec.Extra = maps.Clone(e.job.Spec.Extra)
	return spec
}

func (e *jobEntry) isCancelRequested() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancelRequested
}

func (e *jobEntry) isShutdownPreserved() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.shutdownPreserved
}

func (e *jobEntry) tryPreserveForShutdown() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) || e.cancelRequested {
		return false
	}
	e.shutdownPreserved = true
	e.closeSubscribersLocked()
	return true
}

func (e *jobEntry) requestCancel() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) || e.shutdownPreserved {
		return false
	}
	e.cancelRequested = true
	if e.cancelFn != nil {
		e.cancelFn()
	}
	return true
}

func (e *jobEntry) closeSubscribers() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closeSubscribersLocked()
}

func (e *jobEntry) subscribe() (<-chan Event, func()) {
	e.mu.Lock()
	defer e.mu.Unlock()

	ch := make(chan Event, e.subBufSize)
	start := 0
	if len(e.events) > e.subBufSize {
		start = len(e.events) - e.subBufSize
	}
	for _, ev := range e.events[start:] {
		sendNonBlocking(ch, cloneEvent(ev))
	}

	if isTerminalPhase(e.job.Phase) || e.shutdownPreserved {
		close(ch)
		return ch, func() {}
	}

	e.nextSubID++
	subID := e.nextSubID
	e.subscribers[subID] = ch

	unsub := func() {
		e.mu.Lock()
		defer e.mu.Unlock()
		if existing, ok := e.subscribers[subID]; ok {
			delete(e.subscribers, subID)
			close(existing)
		}
	}
	return ch, unsub
}

func (e *jobEntry) startAttempt(decision domain.RouteDecision, now time.Time) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.job.Provider = decision.Provider
	e.job.AccountID = decision.AccountID
	e.job.BucketKind = decision.BucketKind
	e.job.ReservationID = ""
	e.job.UpdatedAt = now
	e.job.Attempts = append(e.job.Attempts, Attempt{
		Provider:   decision.Provider,
		AccountID:  decision.AccountID,
		BucketKind: decision.BucketKind,
		Stage:      "acquire_slot",
		StartedAt:  now,
	})
	return len(e.job.Attempts) - 1
}

func (e *jobEntry) updateAttemptStage(idx int, stage string, reservationID string, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if idx >= 0 && idx < len(e.job.Attempts) {
		e.job.Attempts[idx].Stage = stage
		if reservationID != "" {
			e.job.Attempts[idx].ReservationID = reservationID
			e.job.ReservationID = reservationID
		}
	}
	e.job.UpdatedAt = now
}

func (e *jobEntry) markSubmitAttempted(idx int, decision domain.RouteDecision, reservationID string, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.job.Provider = decision.Provider
	e.job.AccountID = decision.AccountID
	e.job.BucketKind = decision.BucketKind
	e.job.ReservationID = reservationID
	e.job.SubmitAttempted = true
	if idx >= 0 && idx < len(e.job.Attempts) {
		e.job.Attempts[idx].Stage = "submit"
		if reservationID != "" {
			e.job.Attempts[idx].ReservationID = reservationID
		}
	}
	e.job.UpdatedAt = now
}

func (e *jobEntry) revertSubmitAttempted(now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.job.SubmitAttempted = false
	e.job.UpdatedAt = now
}

func (e *jobEntry) finishAttemptError(idx int, stage string, errText string, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	clean := sanitizeErrorText(errText)
	if idx >= 0 && idx < len(e.job.Attempts) {
		if stage != "" {
			e.job.Attempts[idx].Stage = stage
		}
		e.job.Attempts[idx].Error = clean
		e.job.Attempts[idx].FinishedAt = now
	}
	e.job.Provider = ""
	e.job.AccountID = ""
	e.job.BucketKind = ""
	e.job.ReservationID = ""
	e.job.UpdatedAt = now
}

func (e *jobEntry) transitionPhase(phase domain.JobPhase, now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return false
	}
	changed := e.job.Phase != phase
	e.job.Phase = phase
	e.job.UpdatedAt = now
	if changed {
		e.emitLocked(now)
	}
	return changed
}

func (e *jobEntry) markCommitted(attemptIdx int, receipt adapter.UpstreamReceipt, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	receiptCopy := receipt
	e.job.Phase = domain.PhaseCommitted
	e.job.Provider = receipt.Provider
	e.job.AccountID = receipt.AccountID
	e.job.SubmitAttempted = true
	e.job.Receipt = &receiptCopy
	if receipt.CreditCostKnown {
		e.job.CreditCost = receipt.CreditCost
	}
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(domain.PhaseCommitted)
	}
	e.emitLocked(now)
}

func (e *jobEntry) updateNonTerminalProgress(attemptIdx int, phase domain.JobPhase, progress int, now time.Time) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return false
	}
	clamped := clampProgress(progress)
	if clamped < e.job.Progress {
		clamped = e.job.Progress
	}
	changed := e.job.Phase != phase || e.job.Progress != clamped
	if e.job.ErrorCode != "" {
		e.job.ErrorCode, e.job.ErrorText = "", ""
		changed = true
	}
	e.job.Phase = phase
	e.job.Progress = clamped
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		if e.job.Attempts[attemptIdx].Stage != string(phase) {
			e.job.Attempts[attemptIdx].Stage = string(phase)
			changed = true
		}
	}
	if changed {
		e.emitLocked(now)
	}
	return changed
}

func (e *jobEntry) prepareForCommittedRecovery(
	provider string,
	accountID string,
	bucketKind domain.BucketKind,
	reservationID string,
	now time.Time,
) (int, time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()

	e.job.Provider = provider
	e.job.AccountID = accountID
	if bucketKind != "" {
		e.job.BucketKind = bucketKind
	}
	if reservationID != "" {
		e.job.ReservationID = reservationID
	}
	e.job.SubmitAttempted = true
	if e.job.Receipt != nil {
		if e.job.Receipt.Provider == "" {
			e.job.Receipt.Provider = provider
		}
		if e.job.Receipt.AccountID == "" {
			e.job.Receipt.AccountID = accountID
		}
	}

	attemptIdx := -1
	startedAt := e.job.CreatedAt
	if startedAt.IsZero() {
		startedAt = now
	}

	if n := len(e.job.Attempts); n > 0 {
		last := &e.job.Attempts[n-1]
		if last.AccountID == accountID && last.FinishedAt.IsZero() {
			attemptIdx = n - 1
			last.Stage = string(domain.PhaseReconciling)
			if reservationID != "" && last.ReservationID == "" {
				last.ReservationID = reservationID
			}
			if !last.StartedAt.IsZero() {
				startedAt = last.StartedAt
			}
		}
	}
	if attemptIdx < 0 {
		e.job.Attempts = append(e.job.Attempts, Attempt{
			Provider:      provider,
			AccountID:     accountID,
			BucketKind:    e.job.BucketKind,
			ReservationID: e.job.ReservationID,
			Stage:         string(domain.PhaseReconciling),
			StartedAt:     startedAt,
		})
		attemptIdx = len(e.job.Attempts) - 1
	}

	changed := e.job.Phase != domain.PhaseReconciling
	e.job.Phase = domain.PhaseReconciling
	e.job.UpdatedAt = now
	if changed {
		e.emitLocked(now)
	}
	return attemptIdx, startedAt
}

func (e *jobEntry) resetForUnsubmittedRecovery(now time.Time) []string {
	e.mu.Lock()
	defer e.mu.Unlock()

	var residual []string
	addRes := func(id string) {
		trimmed := strings.TrimSpace(id)
		if trimmed != "" && !slices.Contains(residual, trimmed) {
			residual = append(residual, trimmed)
		}
	}

	addRes(e.job.ReservationID)
	for i := range e.job.Attempts {
		if e.job.Attempts[i].FinishedAt.IsZero() {
			addRes(e.job.Attempts[i].ReservationID)
			e.job.Attempts[i].Error = "interrupted by restart before submit"
			e.job.Attempts[i].FinishedAt = now
		}
	}

	e.job.Provider = ""
	e.job.AccountID = ""
	e.job.BucketKind = ""
	e.job.ReservationID = ""
	e.job.SubmitAttempted = false
	e.job.Receipt = nil
	e.job.UpdatedAt = now
	return residual
}

func (e *jobEntry) recordAccounting(accounting *domain.CreditAccounting) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !isTerminalPhase(e.job.Phase) {
		e.job.Accounting = accounting.Clone()
	}
}

func (e *jobEntry) finishSucceeded(attemptIdx int, mediaURLs []string, creditCost float64, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	e.job.Phase = domain.PhaseSucceeded
	e.job.Progress = 100
	e.job.MediaURLs = slices.Clone(mediaURLs)
	e.job.CreditCost = creditCost
	e.job.ErrorCode = ""
	e.job.ErrorText = ""
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(domain.PhaseSucceeded)
		e.job.Attempts[attemptIdx].Error = ""
		e.job.Attempts[attemptIdx].FinishedAt = now
	}
	e.emitLocked(now)
	e.closeSubscribersLocked()
}

func (e *jobEntry) finishFailed(attemptIdx int, errCode string, errText string, progress int, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	cleanCode := sanitizeErrorText(errCode)
	cleanErr := sanitizeErrorText(errText)
	if cleanCode == "" {
		cleanCode = "job_failed"
	}
	if cleanErr == "" {
		cleanErr = "job failed"
	}
	if clamped := clampProgress(progress); clamped > e.job.Progress {
		e.job.Progress = clamped
	}
	e.job.Phase = domain.PhaseFailed
	e.job.ErrorCode = cleanCode
	e.job.ErrorText = cleanErr
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(domain.PhaseFailed)
		e.job.Attempts[attemptIdx].Error = cleanErr
		e.job.Attempts[attemptIdx].FinishedAt = now
	}
	e.emitLocked(now)
	e.closeSubscribersLocked()
}

func (e *jobEntry) finishCanceled(attemptIdx int, errCode string, errText string, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	cleanCode := sanitizeErrorText(errCode)
	cleanErr := sanitizeErrorText(errText)
	if cleanCode == "" {
		cleanCode = "job_canceled"
	}
	if cleanErr == "" {
		cleanErr = "job canceled"
	}
	e.job.Phase = domain.PhaseCanceled
	e.job.ErrorCode = cleanCode
	e.job.ErrorText = cleanErr
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(domain.PhaseCanceled)
		e.job.Attempts[attemptIdx].Error = cleanErr
		e.job.Attempts[attemptIdx].FinishedAt = now
	}
	e.emitLocked(now)
	e.closeSubscribersLocked()
}

func (e *jobEntry) emitLocked(now time.Time) {
	ev := Event{
		JobID:      e.job.ID,
		Phase:      e.job.Phase,
		Provider:   e.job.Provider,
		AccountID:  e.job.AccountID,
		Progress:   e.job.Progress,
		MediaURLs:  slices.Clone(e.job.MediaURLs),
		ErrorCode:  e.job.ErrorCode,
		ErrorText:  e.job.ErrorText,
		CreditCost: e.job.CreditCost,
		Accounting: e.job.ReportedAccounting(),
		Timestamp:  now,
	}
	e.events = append(e.events, ev)
	for _, ch := range e.subscribers {
		sendNonBlocking(ch, cloneEvent(ev))
	}
}

func (e *jobEntry) closeSubscribersLocked() {
	for id, ch := range e.subscribers {
		delete(e.subscribers, id)
		close(ch)
	}
}

func sendNonBlocking(ch chan Event, ev Event) {
	select {
	case ch <- ev:
		return
	default:
	}
	select {
	case <-ch:
	default:
	}
	select {
	case ch <- ev:
	default:
	}
}

type reservationSettler struct {
	mu            sync.Mutex
	submitted     bool
	settled       bool
	tolerateStale bool
	ledger        ledger.Ledger
	res           ledger.Reservation
	timeout       time.Duration
}

func newReservationSettler(l ledger.Ledger, res ledger.Reservation, timeout time.Duration) *reservationSettler {
	return &reservationSettler{
		ledger:  l,
		res:     res,
		timeout: timeout,
	}
}

func newRecoveredReservationSettler(l ledger.Ledger, res ledger.Reservation, timeout time.Duration) *reservationSettler {
	return &reservationSettler{
		tolerateStale: true,
		ledger:        l,
		res:           res,
		timeout:       timeout,
	}
}

func isStaleReservationError(err error) bool {
	return errors.Is(err, ledger.ErrReservationNotFound) ||
		errors.Is(err, ledger.ErrReservationExpired) ||
		errors.Is(err, ledger.ErrReservationAlreadyReleased) ||
		errors.Is(err, ledger.ErrReservationAlreadyCommitted)
}

// 上游确认受理后只登记一次。账本写入失败仍须跟踪原任务，禁止换号重发。
func (s *reservationSettler) markSubmitted(cost float64, known bool) {
	if s == nil || strings.TrimSpace(s.res.ID) == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.submitted || s.settled {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	if !known || !isFiniteNonNegative(cost) {
		if marker, ok := s.ledger.(ledger.PendingChargeMarker); ok {
			if err := marker.MarkReservationPending(ctx, s.res.ID); err != nil {
				log.Printf("difflo engine: ledger pending mark failed for reservation %s: %s", s.res.ID, sanitizeErrorText(err.Error()))
			}
		}
		return
	}
	s.res.Estimated = cost
	marker, ok := s.ledger.(ledger.SubmittedHoldMarker)
	if !ok {
		return
	}
	if err := marker.MarkReservationSubmitted(ctx, s.res.ID, s.res.Estimated); err != nil {
		log.Printf("difflo engine: ledger submit mark failed for reservation %s: %s", s.res.ID, sanitizeErrorText(err.Error()))
		return
	}
	s.submitted = true
}

func (s *reservationSettler) Commit(actualCost float64) error {
	return s.commit(actualCost, true)
}

func (s *reservationSettler) commit(actualCost float64, known bool) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled {
		return nil
	}

	if strings.TrimSpace(s.res.ID) == "" {
		s.settled = true
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	var err error
	if known {
		err = s.ledger.Commit(ctx, s.res.ID, actualCost)
	} else if marker, ok := s.ledger.(ledger.PendingChargeMarker); ok {
		err = marker.CommitPending(ctx, s.res.ID)
	} else {
		return errors.New("ledger cannot settle an unconfirmed charge")
	}
	if err == nil {
		s.settled = true
		return nil
	}
	if s.tolerateStale && isStaleReservationError(err) {
		s.settled = true
		log.Printf("difflo engine: recovered job reservation %s no longer active on commit (%s); continuing terminal convergence", s.res.ID, sanitizeErrorText(err.Error()))
		return nil
	}
	return err
}

func (s *reservationSettler) Release() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settled {
		return nil
	}

	if strings.TrimSpace(s.res.ID) == "" {
		s.settled = true
		return nil
	}

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	err := s.ledger.Release(ctx, s.res.ID)
	if err == nil || (s.tolerateStale && isStaleReservationError(err)) {
		s.settled = true
		return nil
	}
	return err
}
