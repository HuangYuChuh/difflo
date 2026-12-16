package gateway

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type subscriberEntry struct {
	id    int64
	jobID string
	ch    chan JobEvent
}

type fakeJobService struct {
	mu           sync.Mutex
	nextID       int64
	nextSubID    int64
	jobs         map[string]*JobRecord
	sequences    map[string]int64
	lastSpec     domain.JobSpec
	subscribers  map[int64]*subscriberEntry
	subscribedCh chan string
	unsubCh      chan string
	submitHook   func(svc *fakeJobService, rec *JobRecord, spec domain.JobSpec)
	submitErr    error
}

func newFakeJobService() *fakeJobService {
	return &fakeJobService{
		jobs:         make(map[string]*JobRecord),
		sequences:    make(map[string]int64),
		subscribers:  make(map[int64]*subscriberEntry),
		subscribedCh: make(chan string, 32),
		unsubCh:      make(chan string, 32),
	}
}

func (f *fakeJobService) SubmitJob(_ context.Context, spec domain.JobSpec) (*JobRecord, error) {
	f.mu.Lock()
	if f.submitErr != nil {
		err := f.submitErr
		f.mu.Unlock()
		return nil, err
	}
	f.nextID++
	jobID := fmt.Sprintf("job-%d", f.nextID)
	now := time.Date(2026, 12, 16, 1, 0, 0, 0, time.UTC)
	rec := &JobRecord{
		JobID:          jobID,
		IdempotencyKey: spec.IdempotencyKey,
		Kind:           spec.Kind,
		Model:          spec.Model,
		Provider:       "libtv",
		AccountID:      "acc-primary",
		Phase:          domain.PhaseQueued,
		Progress:       0,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	f.jobs[jobID] = CloneJobRecord(rec)
	f.lastSpec = spec
	hook := f.submitHook
	f.mu.Unlock()

	if hook != nil {
		hook(f, CloneJobRecord(rec), spec)
	}

	f.mu.Lock()
	latest := CloneJobRecord(f.jobs[jobID])
	f.mu.Unlock()
	return latest, nil
}

func (f *fakeJobService) GetJob(_ context.Context, jobID string) (*JobRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.jobs[jobID]
	if !ok {
		return nil, ErrJobNotFound
	}
	return CloneJobRecord(rec), nil
}

func (f *fakeJobService) CancelJob(_ context.Context, jobID string) (*JobRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.jobs[jobID]
	if !ok {
		return nil, ErrJobNotFound
	}
	if rec.IsTerminal() {
		return nil, ErrJobNotCancelable
	}
	rec.Phase = domain.PhaseCanceled
	rec.Message = "canceled by operator"
	rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
	f.sequences[jobID]++
	seq := f.sequences[jobID]
	ev := JobEventFromRecord(rec, seq)
	for _, s := range f.subscribers {
		if s.jobID == jobID {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
	return CloneJobRecord(rec), nil
}

func (f *fakeJobService) SubscribeJob(_ context.Context, jobID string) (<-chan JobEvent, func(), error) {
	f.mu.Lock()
	if _, ok := f.jobs[jobID]; !ok {
		f.mu.Unlock()
		return nil, nil, ErrJobNotFound
	}
	f.nextSubID++
	subID := f.nextSubID
	ch := make(chan JobEvent, 16)
	f.subscribers[subID] = &subscriberEntry{
		id:    subID,
		jobID: jobID,
		ch:    ch,
	}
	f.mu.Unlock()

	select {
	case f.subscribedCh <- jobID:
	default:
	}

	var once atomic.Bool
	unsub := func() {
		if !once.CompareAndSwap(false, true) {
			return
		}
		f.mu.Lock()
		if entry, exists := f.subscribers[subID]; exists {
			delete(f.subscribers, subID)
			close(entry.ch)
		}
		f.mu.Unlock()
		select {
		case f.unsubCh <- jobID:
		default:
		}
	}
	return ch, unsub, nil
}

func (f *fakeJobService) PushUpdate(jobID string, phase domain.JobPhase, progress int, msg string, urls []string, assets []MediaAsset, jobErr *JobError) {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.jobs[jobID]
	if !ok {
		return
	}
	rec.Phase = phase
	rec.Progress = progress
	rec.Message = msg
	if urls != nil {
		rec.MediaURLs = append([]string(nil), urls...)
	}
	if assets != nil {
		rec.Assets = append([]MediaAsset(nil), assets...)
	}
	if jobErr != nil {
		cpErr := *jobErr
		rec.Error = &cpErr
	}
	rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
	f.sequences[jobID]++
	seq := f.sequences[jobID]
	ev := JobEvent{
		Sequence:  seq,
		JobID:     jobID,
		Phase:     phase,
		Progress:  progress,
		Message:   msg,
		MediaURLs: urls,
		Assets:    assets,
		Error:     jobErr,
		Timestamp: rec.UpdatedAt,
	}
	for _, s := range f.subscribers {
		if s.jobID == jobID {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
}

func (f *fakeJobService) ActiveSubscriberCount(jobID string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, s := range f.subscribers {
		if s.jobID == jobID {
			count++
		}
	}
	return count
}

func (f *fakeJobService) LastSpec() domain.JobSpec {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.lastSpec
}
