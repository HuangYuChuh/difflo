package engine

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type jobEntry struct {
	mu              sync.Mutex
	job             Job
	events          []Event
	subscribers     map[uint64]chan Event
	nextSubID       uint64
	subBufSize      int
	cancelRequested bool
	cancelFn        context.CancelFunc
	done            chan struct{}
}

func newJobEntry(job Job, now time.Time, subBufSize int, cancelFn context.CancelFunc) *jobEntry {
	initialEvent := Event{
		JobID:     job.ID,
		Phase:     job.Phase,
		Progress:  job.Progress,
		Timestamp: now,
	}
	return &jobEntry{
		job:         job,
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

func (e *jobEntry) snapshot() Job {
	e.mu.Lock()
	defer e.mu.Unlock()
	return cloneJob(e.job)
}

func (e *jobEntry) specSnapshot() domain.JobSpec {
	e.mu.Lock()
	defer e.mu.Unlock()
	spec := e.job.Spec
	spec.ReferenceIDs = slices.Clone(e.job.Spec.ReferenceIDs)
	spec.Extra = maps.Clone(e.job.Spec.Extra)
	return spec
}

func (e *jobEntry) isCancelRequested() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.cancelRequested
}

func (e *jobEntry) requestCancel() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return false
	}
	e.cancelRequested = true
	if e.cancelFn != nil {
		e.cancelFn()
	}
	return true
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

	if isTerminalPhase(e.job.Phase) {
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

func (e *jobEntry) transitionPhase(phase domain.JobPhase, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	changed := e.job.Phase != phase
	e.job.Phase = phase
	e.job.UpdatedAt = now
	if changed {
		e.emitLocked(now)
	}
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
	e.job.Receipt = &receiptCopy
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(domain.PhaseCommitted)
	}
	e.emitLocked(now)
}

func (e *jobEntry) updateNonTerminalProgress(attemptIdx int, phase domain.JobPhase, progress int, now time.Time) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if isTerminalPhase(e.job.Phase) {
		return
	}
	clamped := clampProgress(progress)
	if clamped < e.job.Progress {
		clamped = e.job.Progress
	}
	changed := e.job.Phase != phase || e.job.Progress != clamped
	e.job.Phase = phase
	e.job.Progress = clamped
	e.job.UpdatedAt = now
	if attemptIdx >= 0 && attemptIdx < len(e.job.Attempts) {
		e.job.Attempts[attemptIdx].Stage = string(phase)
	}
	if changed {
		e.emitLocked(now)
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
	mu      sync.Mutex
	settled bool
	ledger  ledger.Ledger
	res     ledger.Reservation
	timeout time.Duration
}

func newReservationSettler(l ledger.Ledger, res ledger.Reservation, timeout time.Duration) *reservationSettler {
	return &reservationSettler{
		ledger:  l,
		res:     res,
		timeout: timeout,
	}
}

func (s *reservationSettler) Commit(actualCost float64) error {
	s.mu.Lock()
	if s.settled {
		s.mu.Unlock()
		return nil
	}
	s.settled = true
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	return s.ledger.Commit(ctx, s.res.ID, actualCost)
}

func (s *reservationSettler) Release() error {
	s.mu.Lock()
	if s.settled {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), s.timeout)
	defer cancel()
	err := s.ledger.Release(ctx, s.res.ID)
	if err == nil {
		s.mu.Lock()
		s.settled = true
		s.mu.Unlock()
	}
	return err
}
