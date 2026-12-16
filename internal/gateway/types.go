package gateway

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

var (
	ErrJobNotFound        = errors.New("job not found")
	ErrInvalidRequest     = errors.New("invalid request")
	ErrJobNotCancelable   = errors.New("job is in terminal phase and cannot be canceled")
	ErrServiceUnavailable = errors.New("job service unavailable")
)

type JobService interface {
	SubmitJob(ctx context.Context, spec domain.JobSpec) (*JobRecord, error)
	GetJob(ctx context.Context, jobID string) (*JobRecord, error)
	CancelJob(ctx context.Context, jobID string) (*JobRecord, error)
	SubscribeJob(ctx context.Context, jobID string) (<-chan JobEvent, func(), error)
}

type MediaAsset struct {
	URL         string `json:"url"`
	MimeType    string `json:"mime_type,omitempty"`
	Width       int    `json:"width,omitempty"`
	Height      int    `json:"height,omitempty"`
	DurationSec int    `json:"duration_sec,omitempty"`
}

type JobError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

type JobRecord struct {
	JobID          string           `json:"job_id"`
	IdempotencyKey string           `json:"idempotency_key,omitempty"`
	Kind           domain.MediaKind `json:"kind"`
	Model          string           `json:"model"`
	Provider       string           `json:"provider"`
	AccountID      string           `json:"account_id"`
	Phase          domain.JobPhase  `json:"phase"`
	Progress       int              `json:"progress"`
	Message        string           `json:"message,omitempty"`
	MediaURLs      []string         `json:"media_urls,omitempty"`
	Assets         []MediaAsset     `json:"assets,omitempty"`
	Error          *JobError        `json:"error,omitempty"`
	CreatedAt      time.Time        `json:"created_at"`
	UpdatedAt      time.Time        `json:"updated_at"`
}

type JobEvent struct {
	Sequence  int64           `json:"sequence"`
	JobID     string          `json:"job_id"`
	Phase     domain.JobPhase `json:"phase"`
	Progress  int             `json:"progress"`
	Message   string          `json:"message,omitempty"`
	MediaURLs []string        `json:"media_urls,omitempty"`
	Assets    []MediaAsset    `json:"assets,omitempty"`
	Error     *JobError       `json:"error,omitempty"`
	Timestamp time.Time       `json:"timestamp"`
}

func IsTerminalPhase(phase domain.JobPhase) bool {
	switch phase {
	case domain.PhaseSucceeded, domain.PhaseFailed, domain.PhaseCanceled:
		return true
	default:
		return false
	}
}

func (r *JobRecord) IsTerminal() bool {
	return r != nil && IsTerminalPhase(r.Phase)
}

func (e JobEvent) IsTerminal() bool {
	return IsTerminalPhase(e.Phase)
}

func ClampProgress(p int) int {
	if p < 0 {
		return 0
	}
	if p > 100 {
		return 100
	}
	return p
}

func IsValidMediaKind(kind domain.MediaKind) bool {
	return kind == domain.MediaImage || kind == domain.MediaVideo
}

func IsValidRouteMode(mode domain.RouteMode) bool {
	switch mode {
	case domain.RouteSmartBurn, domain.RouteSmartValue, domain.RouteSmartFast, domain.RouteOrder:
		return true
	default:
		return false
	}
}

func CloneJobRecord(rec *JobRecord) *JobRecord {
	if rec == nil {
		return nil
	}
	cp := *rec
	cp.Progress = ClampProgress(cp.Progress)
	cp.Message = SanitizeMessage(cp.Message)
	if rec.MediaURLs != nil {
		cp.MediaURLs = append([]string(nil), rec.MediaURLs...)
	}
	if rec.Assets != nil {
		cp.Assets = append([]MediaAsset(nil), rec.Assets...)
	}
	if len(cp.MediaURLs) == 0 && len(cp.Assets) > 0 {
		for _, asset := range cp.Assets {
			if u := strings.TrimSpace(asset.URL); u != "" {
				cp.MediaURLs = append(cp.MediaURLs, u)
			}
		}
	}
	if rec.Error != nil {
		errCopy := *rec.Error
		errCopy.Message = SanitizeMessage(errCopy.Message)
		cp.Error = &errCopy
	}
	return &cp
}

func NormalizeJobEvent(ev JobEvent) JobEvent {
	cp := ev
	cp.Progress = ClampProgress(cp.Progress)
	cp.Message = SanitizeMessage(cp.Message)
	if ev.MediaURLs != nil {
		cp.MediaURLs = append([]string(nil), ev.MediaURLs...)
	}
	if ev.Assets != nil {
		cp.Assets = append([]MediaAsset(nil), ev.Assets...)
	}
	if len(cp.MediaURLs) == 0 && len(cp.Assets) > 0 {
		for _, asset := range cp.Assets {
			if u := strings.TrimSpace(asset.URL); u != "" {
				cp.MediaURLs = append(cp.MediaURLs, u)
			}
		}
	}
	if ev.Error != nil {
		errCopy := *ev.Error
		errCopy.Message = SanitizeMessage(errCopy.Message)
		cp.Error = &errCopy
	}
	if cp.Timestamp.IsZero() {
		cp.Timestamp = time.Now().UTC()
	}
	return cp
}

func JobEventFromRecord(rec *JobRecord, sequence int64) JobEvent {
	clean := CloneJobRecord(rec)
	if clean == nil {
		return JobEvent{Sequence: sequence, Timestamp: time.Now().UTC()}
	}
	ts := clean.UpdatedAt
	if ts.IsZero() {
		ts = clean.CreatedAt
	}
	if ts.IsZero() {
		ts = time.Now().UTC()
	}
	if sequence <= 0 {
		sequence = 1
	}
	return JobEvent{
		Sequence:  sequence,
		JobID:     clean.JobID,
		Phase:     clean.Phase,
		Progress:  clean.Progress,
		Message:   clean.Message,
		MediaURLs: clean.MediaURLs,
		Assets:    clean.Assets,
		Error:     clean.Error,
		Timestamp: ts,
	}
}

var (
	authSchemePattern = regexp.MustCompile(`(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._\-+/=]+`)
	skTokenPattern    = regexp.MustCompile(`\bsk-[A-Za-z0-9_\-]{8,}\b`)
	kvSecretPattern   = regexp.MustCompile(`(?i)(["']?\b(?:api[_-]?key|x-api-key|access[_-]?token|refresh[_-]?token|oauth[_-]?token|client[_-]?secret|password|cookie|secret|token)\b["']?\s*[:=]\s*)("[^"]*"|'[^']*'|[^\s,;"'&]+)`)
	urlKeyQueryPattern = regexp.MustCompile(`(?i)([?&](?:key|api_key|apikey|token|access_token|secret)=)([^&\s"']+)`)
)

func SanitizeMessage(msg string) string {
	if msg == "" {
		return ""
	}
	out := authSchemePattern.ReplaceAllString(msg, "$1 [REDACTED]")
	out = skTokenPattern.ReplaceAllString(out, "sk-[REDACTED]")
	out = kvSecretPattern.ReplaceAllString(out, "$1[REDACTED]")
	out = urlKeyQueryPattern.ReplaceAllString(out, "$1[REDACTED]")
	return out
}

func AwaitJob(ctx context.Context, svc JobService, initial *JobRecord, onEvent func(JobEvent)) (*JobRecord, error) {
	if svc == nil {
		return nil, ErrServiceUnavailable
	}
	if initial == nil || strings.TrimSpace(initial.JobID) == "" {
		return nil, ErrInvalidRequest
	}
	jobID := strings.TrimSpace(initial.JobID)
	if initial.IsTerminal() {
		done := CloneJobRecord(initial)
		if onEvent != nil {
			onEvent(JobEventFromRecord(done, 1))
		}
		return done, nil
	}

	events, unsub, err := svc.SubscribeJob(ctx, jobID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if unsub != nil {
			unsub()
		}
	}()

	snap, err := svc.GetJob(ctx, jobID)
	if err != nil {
		return nil, err
	}

	var lastSeq int64
	var sawTerminalEvent bool
drainLoop:
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				if snap.IsTerminal() {
					done := CloneJobRecord(snap)
					if !sawTerminalEvent && onEvent != nil {
						onEvent(JobEventFromRecord(done, lastSeq+1))
					}
					return done, nil
				}
				return resolveClosedStream(ctx, svc, jobID, snap, lastSeq, onEvent)
			}
			norm := NormalizeJobEvent(ev)
			if norm.JobID == "" {
				norm.JobID = jobID
			}
			if norm.Sequence > lastSeq {
				lastSeq = norm.Sequence
			} else {
				lastSeq++
				norm.Sequence = lastSeq
			}
			if onEvent != nil {
				onEvent(norm)
			}
			if norm.IsTerminal() {
				sawTerminalEvent = true
				return mergeFinalRecord(ctx, svc, snap, norm), nil
			}
		default:
			break drainLoop
		}
	}

	if snap.IsTerminal() {
		done := CloneJobRecord(snap)
		if !sawTerminalEvent && onEvent != nil {
			onEvent(JobEventFromRecord(done, lastSeq+1))
		}
		return done, nil
	}

	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case ev, ok := <-events:
			if !ok {
				return resolveClosedStream(ctx, svc, jobID, snap, lastSeq, onEvent)
			}
			norm := NormalizeJobEvent(ev)
			if norm.JobID == "" {
				norm.JobID = jobID
			}
			if norm.Sequence > lastSeq {
				lastSeq = norm.Sequence
			} else {
				lastSeq++
				norm.Sequence = lastSeq
			}
			if onEvent != nil {
				onEvent(norm)
			}
			if norm.IsTerminal() {
				return mergeFinalRecord(ctx, svc, snap, norm), nil
			}
		}
	}
}

func resolveClosedStream(ctx context.Context, svc JobService, jobID string, fallback *JobRecord, lastSeq int64, onEvent func(JobEvent)) (*JobRecord, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	latest, err := svc.GetJob(ctx, jobID)
	if err == nil && latest.IsTerminal() {
		done := CloneJobRecord(latest)
		if onEvent != nil {
			onEvent(JobEventFromRecord(done, lastSeq+1))
		}
		return done, nil
	}
	if err != nil {
		return nil, err
	}
	if fallback != nil && fallback.IsTerminal() {
		done := CloneJobRecord(fallback)
		if onEvent != nil {
			onEvent(JobEventFromRecord(done, lastSeq+1))
		}
		return done, nil
	}
	return nil, errors.New("job event stream closed before reaching terminal phase")
}

func mergeFinalRecord(ctx context.Context, svc JobService, base *JobRecord, ev JobEvent) *JobRecord {
	jobID := strings.TrimSpace(ev.JobID)
	if jobID == "" && base != nil {
		jobID = base.JobID
	}
	if jobID != "" {
		if latest, err := svc.GetJob(ctx, jobID); err == nil && latest != nil && latest.IsTerminal() {
			return CloneJobRecord(latest)
		}
	}
	merged := CloneJobRecord(base)
	if merged == nil {
		merged = &JobRecord{JobID: jobID}
	}
	merged.Phase = ev.Phase
	merged.Progress = ClampProgress(ev.Progress)
	if ev.Message != "" {
		merged.Message = ev.Message
	}
	if len(ev.MediaURLs) > 0 {
		merged.MediaURLs = append([]string(nil), ev.MediaURLs...)
	}
	if len(ev.Assets) > 0 {
		merged.Assets = append([]MediaAsset(nil), ev.Assets...)
	}
	if ev.Error != nil {
		errCopy := *ev.Error
		merged.Error = &errCopy
	}
	if !ev.Timestamp.IsZero() {
		merged.UpdatedAt = ev.Timestamp
	}
	return CloneJobRecord(merged)
}
