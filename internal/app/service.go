package app

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const defaultEventBuffer = 64

type EngineJobService struct {
	engine      *engine.Engine
	baseURLFn   func() string
	requestLogs *flowRequestLogStore
}

func NewEngineJobService(eng *engine.Engine) *EngineJobService {
	return &EngineJobService{engine: eng}
}

func (s *EngineJobService) record(job engine.Job) *gateway.JobRecord {
	rewriteLocalAssetURLs(job.MediaURLs, s.baseURLFn)
	return jobToRecord(job)
}

func (s *EngineJobService) SubmitJob(ctx context.Context, spec domain.JobSpec) (*gateway.JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	job, err := s.engine.Submit(ctx, spec)
	if err != nil {
		return nil, mapEngineError(err)
	}
	if s.requestLogs != nil {
		source := gateway.RequestSourceFromContext(ctx)
		if spec.Draft != nil {
			source = "finalize"
		}
		s.watchJobForRequestLog(job, source)
	}
	return s.record(job), nil
}

func (s *EngineJobService) watchJobForRequestLog(job engine.Job, source string) {
	if s.requestLogs == nil || s.engine == nil {
		return
	}
	if job.Phase == domain.PhaseSucceeded || job.Phase == domain.PhaseFailed || job.Phase == domain.PhaseCanceled {
		s.recordJobLog(job.Provider, job.AccountID, job.Spec.Model, string(job.Spec.Kind), string(job.Phase), source, job.ErrorText, job.CreatedAt, job.UpdatedAt)
		return
	}
	srcCh, unsub, err := s.engine.Subscribe(job.ID)
	if err != nil {
		return
	}
	go func() {
		defer unsub()
		for ev := range srcCh {
			if ev.Phase != domain.PhaseSucceeded && ev.Phase != domain.PhaseFailed && ev.Phase != domain.PhaseCanceled {
				continue
			}
			provider := ev.Provider
			if provider == "" {
				provider = job.Provider
			}
			s.recordJobLog(provider, job.AccountID, job.Spec.Model, string(job.Spec.Kind), string(ev.Phase), source, ev.ErrorText, job.CreatedAt, ev.Timestamp)
			return
		}
	}()
}

func (s *EngineJobService) recordJobLog(provider, account, model, kind, status, source, errText string, startedAt, finishedAt time.Time) {
	prov := strings.ToLower(strings.TrimSpace(provider))
	if prov != flow.ProviderName && prov != kling.ProviderName {
		return
	}
	var durMS int64
	if !startedAt.IsZero() && !finishedAt.IsZero() && finishedAt.After(startedAt) {
		durMS = finishedAt.Sub(startedAt).Milliseconds()
	}
	_, _ = s.requestLogs.Record(context.Background(), flow.RequestLogEntry{
		Provider:   prov,
		Model:      model,
		Account:    account,
		Status:     status,
		DurationMS: durMS,
		Error:      errText,
		Kind:       kind,
		Source:     source,
		CreatedAt:  finishedAt,
	})
}

func (s *EngineJobService) GetJob(ctx context.Context, jobID string) (*gateway.JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	job, err := s.engine.Get(jobID)
	if err != nil {
		return nil, mapEngineError(err)
	}
	return s.record(job), nil
}

func (s *EngineJobService) CancelJob(ctx context.Context, jobID string) (*gateway.JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := s.engine.Cancel(ctx, jobID); err != nil {
		return nil, mapEngineError(err)
	}
	job, err := s.engine.Get(jobID)
	if err != nil {
		return nil, mapEngineError(err)
	}
	return s.record(job), nil
}

func (s *EngineJobService) SubscribeJob(ctx context.Context, jobID string) (<-chan gateway.JobEvent, func(), error) {
	if s == nil || s.engine == nil {
		return nil, nil, gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}

	var spec domain.JobSpec
	if snap, err := s.engine.Get(jobID); err == nil {
		spec = snap.Spec
	}

	srcCh, srcUnsub, err := s.engine.Subscribe(jobID)
	if err != nil {
		return nil, nil, mapEngineError(err)
	}

	outCh := make(chan gateway.JobEvent, defaultEventBuffer)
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
			default:
			}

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
				rewriteLocalAssetURLs(ev.MediaURLs, s.baseURLFn)
				mapped := eventToJobEvent(seq, spec, ev)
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
	case errors.Is(err, context.Canceled):
		return context.Canceled
	case errors.Is(err, context.DeadlineExceeded):
		return context.DeadlineExceeded
	case errors.Is(err, engine.ErrInvalidJobSpec):
		return fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, gateway.SanitizeMessage(err.Error()))
	case errors.Is(err, engine.ErrJobNotFound):
		return gateway.ErrJobNotFound
	case errors.Is(err, engine.ErrJobAlreadyTerminal):
		return gateway.ErrJobNotCancelable
	case errors.Is(err, engine.ErrEngineClosed), errors.Is(err, engine.ErrLedgerRequired):
		return fmt.Errorf("%w: %s", gateway.ErrServiceUnavailable, gateway.SanitizeMessage(err.Error()))
	default:
		return errors.New(gateway.SanitizeMessage(err.Error()))
	}
}

func jobToRecord(j engine.Job) *gateway.JobRecord {
	urls := cleanURLs(j.MediaURLs)
	progress := gateway.ClampProgress(j.Progress)
	if j.Phase == domain.PhaseSucceeded {
		progress = 100
	}
	rec := &gateway.JobRecord{
		JobID:          j.ID,
		IdempotencyKey: j.Spec.IdempotencyKey,
		Kind:           j.Spec.Kind,
		Model:          j.Spec.Model,
		Provider:       j.Provider,
		AccountID:      j.AccountID,
		Phase:          j.Phase,
		Progress:       progress,
		Message:        buildStatusMessage(j.Phase, j.ErrorText),
		MediaURLs:      urls,
		Assets:         buildMediaAssets(j.Spec, urls),
		Accounting:     resolveJobAccounting(j.Provider, j.Phase, j.ReportedAccounting()),
		Error:          buildJobError(j.Phase, j.Provider, j.ErrorCode, j.ErrorText),
		CreatedAt:      j.CreatedAt,
		UpdatedAt:      j.UpdatedAt,
	}
	return gateway.CloneJobRecord(rec)
}

func resolveJobAccounting(provider string, phase domain.JobPhase, evidence *domain.CreditAccounting) *domain.CreditAccounting {
	if provider != kling.ProviderName {
		return nil
	}
	if evidence != nil {
		return evidence
	}
	if phase == domain.PhaseSucceeded {
		return &domain.CreditAccounting{
			Status: domain.CreditPendingReview,
			Reason: "legacy_missing_evidence",
		}
	}
	return nil
}

func eventToJobEvent(seq int64, spec domain.JobSpec, ev engine.Event) gateway.JobEvent {
	urls := cleanURLs(ev.MediaURLs)
	progress := gateway.ClampProgress(ev.Progress)
	if ev.Phase == domain.PhaseSucceeded {
		progress = 100
	}
	return gateway.NormalizeJobEvent(gateway.JobEvent{
		Sequence:   seq,
		JobID:      ev.JobID,
		Phase:      ev.Phase,
		Progress:   progress,
		Message:    buildStatusMessage(ev.Phase, ev.ErrorText),
		MediaURLs:  urls,
		Assets:     buildMediaAssets(spec, urls),
		Accounting: resolveJobAccounting(ev.Provider, ev.Phase, ev.Accounting),
		Error:      buildJobError(ev.Phase, ev.Provider, ev.ErrorCode, ev.ErrorText),
		Timestamp:  ev.Timestamp,
	})
}

func buildStatusMessage(phase domain.JobPhase, errText string) string {
	if (phase == domain.PhaseFailed || phase == domain.PhaseCanceled || phase == domain.PhaseReconciling) && strings.TrimSpace(errText) != "" {
		return gateway.SanitizeMessage(strings.TrimSpace(errText))
	}
	return string(phase)
}

func cleanURLs(urls []string) []string {
	if len(urls) == 0 {
		return nil
	}
	out := make([]string, 0, len(urls))
	for _, raw := range urls {
		if trimmed := strings.TrimSpace(raw); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func buildMediaAssets(spec domain.JobSpec, urls []string) []gateway.MediaAsset {
	if len(urls) == 0 {
		return nil
	}
	width, height := parseDimensions(spec.Resolution)
	assets := make([]gateway.MediaAsset, 0, len(urls))
	for _, u := range urls {
		mime := inferMimeType(u)
		duration := 0
		if spec.Kind == domain.MediaVideo && spec.DurationSec > 0 && !strings.HasPrefix(mime, "image/") {
			duration = spec.DurationSec
		}
		assets = append(assets, gateway.MediaAsset{
			URL:         u,
			MimeType:    mime,
			Width:       width,
			Height:      height,
			DurationSec: duration,
		})
	}
	return assets
}

func parseDimensions(resolution string) (int, int) {
	parts := strings.Split(strings.ToLower(strings.TrimSpace(resolution)), "x")
	if len(parts) != 2 {
		return 0, 0
	}
	w, wErr := strconv.Atoi(parts[0])
	h, hErr := strconv.Atoi(parts[1])
	if wErr != nil || hErr != nil || w <= 0 || h <= 0 {
		return 0, 0
	}
	return w, h
}

func inferMimeType(rawURL string) string {
	ext := ""
	if parsed, err := url.Parse(rawURL); err == nil {
		ext = strings.ToLower(path.Ext(parsed.Path))
	} else {
		ext = strings.ToLower(path.Ext(rawURL))
	}
	switch ext {
	case ".png":
		return "image/png"
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".webp":
		return "image/webp"
	case ".gif":
		return "image/gif"
	case ".mp4":
		return "video/mp4"
	case ".mp3":
		return "audio/mpeg"
	case ".wav":
		return "audio/wav"
	case ".webm":
		return "video/webm"
	case ".mov":
		return "video/quicktime"
	default:
		return ""
	}
}

func buildJobError(phase domain.JobPhase, provider, code, text string) *gateway.JobError {
	if phase != domain.PhaseFailed && phase != domain.PhaseCanceled && !(phase == domain.PhaseReconciling && code != "") {
		return nil
	}
	cleanCode := strings.TrimSpace(code)
	cleanText := gateway.SanitizeMessage(strings.TrimSpace(text))
	if cleanCode == "" {
		if phase == domain.PhaseCanceled {
			cleanCode = "job_canceled"
		} else {
			cleanCode = "job_failed"
		}
	}
	if cleanText == "" {
		if phase == domain.PhaseCanceled {
			cleanText = "job canceled"
		} else {
			cleanText = "job failed"
		}
	}
	return &gateway.JobError{
		Code:      cleanCode,
		Message:   cleanText,
		Retryable: isRetryableErrorCode(provider, cleanCode),
	}
}

func isRetryableErrorCode(provider, code string) bool {
	switch code {
	case "reconcile_timeout", "reconcile_error":
		// 可灵与 Flow 对账异常时，原任务仍可能在运行或已扣费。
		return provider != kling.ProviderName && provider != flow.ProviderName
	case "slot_acquire_failed", "ledger_snapshot_error", "all_candidates_failed", "no_eligible_account":
		return true
	default:
		return false
	}
}

var _ gateway.JobService = (*EngineJobService)(nil)
