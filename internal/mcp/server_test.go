package mcp

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type memSubscriber struct {
	id    int64
	jobID string
	ch    chan gateway.JobEvent
}

type memJobService struct {
	mu           sync.Mutex
	seq          int64
	subSeq       int64
	jobs         map[string]*gateway.JobRecord
	eventSeq     map[string]int64
	subs         map[int64]*memSubscriber
	subscribedCh chan string
	unsubCh      chan string
	onSubmit     func(svc *memJobService, rec *gateway.JobRecord, spec domain.JobSpec)
}

func newMemJobService() *memJobService {
	return &memJobService{
		jobs:         make(map[string]*gateway.JobRecord),
		eventSeq:     make(map[string]int64),
		subs:         make(map[int64]*memSubscriber),
		subscribedCh: make(chan string, 32),
		unsubCh:      make(chan string, 32),
	}
}

func (m *memJobService) SubmitJob(_ context.Context, spec domain.JobSpec) (*gateway.JobRecord, error) {
	m.mu.Lock()
	m.seq++
	jobID := fmt.Sprintf("mcp-job-%d", m.seq)
	now := time.Date(2026, 12, 16, 2, 0, 0, 0, time.UTC)
	rec := &gateway.JobRecord{
		JobID:          jobID,
		IdempotencyKey: spec.IdempotencyKey,
		Kind:           spec.Kind,
		Model:          spec.Model,
		Provider:       "dreamina",
		AccountID:      "acc-dreamina-1",
		Phase:          domain.PhaseQueued,
		Progress:       0,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.jobs[jobID] = gateway.CloneJobRecord(rec)
	hook := m.onSubmit
	m.mu.Unlock()

	if hook != nil {
		hook(m, gateway.CloneJobRecord(rec), spec)
	}

	m.mu.Lock()
	out := gateway.CloneJobRecord(m.jobs[jobID])
	m.mu.Unlock()
	return out, nil
}

func (m *memJobService) GetJob(_ context.Context, jobID string) (*gateway.JobRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[jobID]
	if !ok {
		return nil, gateway.ErrJobNotFound
	}
	return gateway.CloneJobRecord(rec), nil
}

func (m *memJobService) CancelJob(_ context.Context, jobID string) (*gateway.JobRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[jobID]
	if !ok {
		return nil, gateway.ErrJobNotFound
	}
	if rec.IsTerminal() {
		return nil, gateway.ErrJobNotCancelable
	}
	rec.Phase = domain.PhaseCanceled
	return gateway.CloneJobRecord(rec), nil
}

func (m *memJobService) SubscribeJob(_ context.Context, jobID string) (<-chan gateway.JobEvent, func(), error) {
	m.mu.Lock()
	if _, ok := m.jobs[jobID]; !ok {
		m.mu.Unlock()
		return nil, nil, gateway.ErrJobNotFound
	}
	m.subSeq++
	id := m.subSeq
	ch := make(chan gateway.JobEvent, 16)
	m.subs[id] = &memSubscriber{id: id, jobID: jobID, ch: ch}
	m.mu.Unlock()

	select {
	case m.subscribedCh <- jobID:
	default:
	}

	var once atomic.Bool
	unsub := func() {
		if !once.CompareAndSwap(false, true) {
			return
		}
		m.mu.Lock()
		if sub, exists := m.subs[id]; exists {
			delete(m.subs, id)
			close(sub.ch)
		}
		m.mu.Unlock()
		select {
		case m.unsubCh <- jobID:
		default:
		}
	}
	return ch, unsub, nil
}

func (m *memJobService) Emit(jobID string, phase domain.JobPhase, progress int, msg string, urls []string, jobErr *gateway.JobError) {
	m.mu.Lock()
	rec, ok := m.jobs[jobID]
	if !ok {
		m.mu.Unlock()
		return
	}
	rec.Phase = phase
	rec.Progress = progress
	rec.Message = msg
	if urls != nil {
		rec.MediaURLs = append([]string(nil), urls...)
	}
	if jobErr != nil {
		cp := *jobErr
		rec.Error = &cp
	}
	rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
	m.eventSeq[jobID]++
	seq := m.eventSeq[jobID]
	ev := gateway.JobEvent{
		Sequence:  seq,
		JobID:     jobID,
		Phase:     phase,
		Progress:  progress,
		Message:   msg,
		MediaURLs: urls,
		Error:     jobErr,
		Timestamp: rec.UpdatedAt,
	}
	for _, s := range m.subs {
		if s.jobID == jobID {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
	m.mu.Unlock()
}

func (m *memJobService) ActiveSubscribers() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.subs)
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (sb *safeBuffer) Write(p []byte) (int, error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Write(p)
}

type streamRecorder struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCh    chan int
	wroteHeader chan struct{}
}

func newStreamRecorder() (*streamRecorder, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &streamRecorder{
		header:      make(http.Header),
		pw:          pw,
		statusCh:    make(chan int, 1),
		wroteHeader: make(chan struct{}),
	}, pr
}

func (sr *streamRecorder) Header() http.Header { return sr.header }

func (sr *streamRecorder) WriteHeader(code int) {
	select {
	case <-sr.wroteHeader:
	default:
		sr.statusCh <- code
		close(sr.wroteHeader)
	}
}

func (sr *streamRecorder) Write(p []byte) (int, error) {
	sr.WriteHeader(http.StatusOK)
	return sr.pw.Write(p)
}

func (sr *streamRecorder) Flush() {
	sr.WriteHeader(http.StatusOK)
}
