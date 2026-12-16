package gateway

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

const defaultEngineEventBuffer = 64

// EngineJobService 将 internal/engine.Engine 桥接为 gateway.JobService。
type EngineJobService struct {
	engine *engine.Engine
}

// NewEngineJobService 创建基于 Engine 的 JobService 实现。
func NewEngineJobService(eng *engine.Engine) *EngineJobService {
	return &EngineJobService{engine: eng}
}

func (s *EngineJobService) SubmitJob(ctx context.Context, spec domain.JobSpec) (*JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, ErrServiceUnavailable
	}
	job, err := s.engine.Submit(ctx, spec)
	if err != nil {
		return nil, mapEngineError(err)
	}
	return jobToRecord(job), nil
}

func (s *EngineJobService) GetJob(ctx context.Context, jobID string) (*JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, ErrServiceUnavailable
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	job, err := s.engine.Get(jobID)
	if err != nil {
		return nil, mapEngineError(err)
	}
	return jobToRecord(job), nil
}

func (s *EngineJobService) CancelJob(ctx context.Context, jobID string) (*JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, ErrServiceUnavailable
	}
	if err := s.engine.Cancel(ctx, jobID); err != nil {
		return nil, mapEngineError(err)
	}
	job, err := s.engine.Get(jobID)
	if err != nil {
		return nil, mapEngineError(err)
	}
	return jobToRecord(job), nil
}

func (s *EngineJobService) SubscribeJob(ctx context.Context, jobID string) (<-chan JobEvent, func(), error) {
	if s == nil || s.engine == nil {
		return nil, nil, ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	srcCh, srcUnsub, err := s.engine.Subscribe(jobID)
	if err != nil {
		return nil, nil, mapEngineError(err)
	}

	outCh := make(chan JobEvent, defaultEngineEventBuffer)
	stopCh := make(chan struct{})
	var stopOnce sync.Once
	unsubscribe := func() {
		stopOnce.Do(func() {
			close(stopCh)
			if srcUnsub != nil {
				srcUnsub()
			}
		})
	}

	go func() {
		defer close(outCh)
		defer unsubscribe()

		var seq int64
		for {
			select {
			case <-ctx.Done():
				return
			case <-stopCh:
				return
			case ev, ok := <-srcCh:
				if !ok {
					return
				}
				seq++
				mapped := eventToJobEvent(seq, ev)
				select {
				case outCh <- mapped:
				case <-ctx.Done():
					return
				case <-stopCh:
					return
				}
			}
		}
	}()

	return outCh, unsubscribe, nil
}

func mapEngineError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, engine.ErrInvalidJobSpec):
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	case errors.Is(err, engine.ErrJobNotFound):
		return ErrJobNotFound
	case errors.Is(err, engine.ErrJobAlreadyTerminal):
		return ErrJobNotCancelable
	case errors.Is(err, engine.ErrEngineClosed), errors.Is(err, engine.ErrLedgerRequired):
		return fmt.Errorf("%w: %v", ErrServiceUnavailable, err)
	default:
		return err
	}
}

func jobToRecord(j engine.Job) *JobRecord {
	rec := &JobRecord{
		JobID:          j.ID,
		IdempotencyKey: j.Spec.IdempotencyKey,
		Kind:           j.Spec.Kind,
		Model:          j.Spec.Model,
		Provider:       j.Provider,
		AccountID:      j.AccountID,
		Phase:          j.Phase,
		Progress:       j.Progress,
		MediaURLs:      append([]string(nil), j.MediaURLs...),
		Assets:         urlsToAssets(j.MediaURLs),
		Error:          buildJobError(j.ErrorCode, j.ErrorText),
		CreatedAt:      j.CreatedAt,
		UpdatedAt:      j.UpdatedAt,
	}
	return CloneJobRecord(rec)
}

func eventToJobEvent(seq int64, ev engine.Event) JobEvent {
	return NormalizeJobEvent(JobEvent{
		Sequence:  seq,
		JobID:     ev.JobID,
		Phase:     ev.Phase,
		Progress:  ev.Progress,
		MediaURLs: append([]string(nil), ev.MediaURLs...),
		Assets:    urlsToAssets(ev.MediaURLs),
		Error:     buildJobError(ev.ErrorCode, ev.ErrorText),
		Timestamp: ev.Timestamp,
	})
}

func urlsToAssets(urls []string) []MediaAsset {
	if len(urls) == 0 {
		return nil
	}
	assets := make([]MediaAsset, 0, len(urls))
	for _, u := range urls {
		if trimmed := strings.TrimSpace(u); trimmed != "" {
			assets = append(assets, MediaAsset{URL: trimmed})
		}
	}
	if len(assets) == 0 {
		return nil
	}
	return assets
}

func buildJobError(code, text string) *JobError {
	cleanCode := strings.TrimSpace(code)
	cleanText := strings.TrimSpace(text)
	if cleanCode == "" && cleanText == "" {
		return nil
	}
	if cleanCode == "" {
		cleanCode = "job_failed"
	}
	return &JobError{
		Code:    cleanCode,
		Message: cleanText,
	}
}
