package gateway

import (
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// ErrKlingTestJobNotFound indicates a Kling test generation job ID does not exist.
var ErrKlingTestJobNotFound = errors.New("kling test job not found")

// KlingTestModelsCatalog describes available Kling models and parameter hints for an account.
type KlingTestModelsCatalog struct {
	AccountID          string   `json:"account_id,omitempty"`
	Authorized         bool     `json:"authorized"`
	SupportsFinalVideo bool     `json:"supports_final_video"`
	ImageModels        []string `json:"image_models"`
	VideoModels        []string `json:"video_models"`
	AudioModels        []string `json:"audio_models"`
	ImageAspectRatios  []string `json:"image_aspect_ratios"`
	VideoAspectRatios  []string `json:"video_aspect_ratios"`
	ImageResolutions   []string `json:"image_resolutions"`
	VideoResolutions   []string `json:"video_resolutions"`
	VideoDurationsSec  []int    `json:"video_durations_sec"`
	AudioModes         []string `json:"audio_modes"`
	GenerationTools    []string `json:"generation_tools,omitempty"`
}

// KlingTestGenerateInput describes a pinned-account Kling test generation request.
type KlingTestGenerateInput struct {
	AccountID    string            `json:"account_id"`
	Kind         domain.MediaKind  `json:"kind"`
	Model        string            `json:"model"`
	Prompt       string            `json:"prompt"`
	AspectRatio  string            `json:"aspect_ratio,omitempty"`
	Resolution   string            `json:"resolution,omitempty"`
	DurationSec  int               `json:"duration_sec,omitempty"`
	ReferenceIDs []string          `json:"reference_ids,omitempty"`
	AudioMode    string            `json:"audio_mode,omitempty"`
	KlingTool    string            `json:"kling_tool,omitempty"`
	Extra        map[string]string `json:"extra,omitempty"`
}

// KlingTestJobView describes the live or terminal status of a Kling test generation job.
type KlingTestJobView struct {
	JobID            string                   `json:"job_id"`
	AccountID        string                   `json:"account_id"`
	Region           string                   `json:"region,omitempty"`
	Kind             domain.MediaKind         `json:"kind"`
	Model            string                   `json:"model"`
	Prompt           string                   `json:"prompt"`
	AspectRatio      string                   `json:"aspect_ratio,omitempty"`
	Resolution       string                   `json:"resolution,omitempty"`
	DurationSec      int                      `json:"duration_sec,omitempty"`
	AudioMode        string                   `json:"audio_mode,omitempty"`
	Status           string                   `json:"status"`
	Progress         int                      `json:"progress"`
	Message          string                   `json:"message,omitempty"`
	Assets           []FlowTestAsset          `json:"assets,omitempty"`
	Accounting       *domain.CreditAccounting `json:"accounting,omitempty"`
	CanFinalizeDraft bool                     `json:"can_finalize_draft"`
	DraftJobID       string                   `json:"draft_job_id,omitempty"`
	FinalJobID       string                   `json:"final_job_id,omitempty"`
	Error            string                   `json:"error,omitempty"`
	DurationMS       int64                    `json:"duration_ms"`
	CreatedAt        time.Time                `json:"created_at"`
	UpdatedAt        time.Time                `json:"updated_at"`
	CompletedAt      *time.Time               `json:"completed_at,omitempty"`
}

// KlingTestPageService backs the Kling Test Generation console endpoints.
type KlingTestPageService interface {
	ListKlingTestModels(ctx context.Context, accountID string) KlingTestModelsCatalog
	StartKlingTestGeneration(ctx context.Context, input KlingTestGenerateInput) (KlingTestJobView, error)
	FinalizeKlingTestJob(ctx context.Context, jobID string, confirm bool) (KlingTestJobView, error)
	GetKlingTestJob(ctx context.Context, jobID string) (KlingTestJobView, error)
	ListKlingTestJobs(ctx context.Context) ([]KlingTestJobView, error)
}

// WithKlingTestPageService wires the Kling Test Page backend into the HTTP gateway.
func WithKlingTestPageService(svc KlingTestPageService) Option {
	return func(s *Server) {
		s.klingTestPage = svc
	}
}

func (s *Server) registerKlingTestPageRoutes() {
	s.mux.HandleFunc("GET /console/api/kling/test-models", s.handleListKlingTestModels)
	s.mux.HandleFunc("POST /console/api/kling/test-generate", s.handleStartKlingTestGeneration)
	s.mux.HandleFunc("POST /console/api/kling/test-jobs/{job_id}/finalize", s.handleFinalizeKlingTestJob)
	s.mux.HandleFunc("GET /console/api/kling/test-jobs", s.handleListKlingTestJobs)
	s.mux.HandleFunc("GET /console/api/kling/test-jobs/{job_id}", s.handleGetKlingTestJob)
}

func (s *Server) requireKlingTestPage(w http.ResponseWriter) (KlingTestPageService, bool) {
	if s == nil || s.klingTestPage == nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "kling test page service is not configured")
		return nil, false
	}
	return s.klingTestPage, true
}

func (s *Server) handleListKlingTestModels(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTestPage(w)
	if !ok {
		return
	}
	accountID := strings.TrimSpace(r.URL.Query().Get("account_id"))
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, svc.ListKlingTestModels(r.Context(), accountID))
}

func (s *Server) handleStartKlingTestGeneration(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTestPage(w)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	var input KlingTestGenerateInput
	if err := decodeStrictConsoleJSON(rawBody, &input); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}
	input.AccountID = strings.TrimSpace(input.AccountID)
	input.Model = strings.TrimSpace(input.Model)
	input.Prompt = strings.TrimSpace(input.Prompt)
	input.AspectRatio = strings.TrimSpace(input.AspectRatio)
	input.Resolution = strings.TrimSpace(input.Resolution)
	input.AudioMode = strings.ToLower(strings.TrimSpace(input.AudioMode))
	input.KlingTool = strings.TrimSpace(input.KlingTool)
	input.Kind = domain.MediaKind(strings.ToLower(strings.TrimSpace(string(input.Kind))))

	if input.AccountID == "" {
		s.writeScrubbedConsoleBadRequest(w, "account_id is required")
		return
	}
	if input.Kind != domain.MediaImage && input.Kind != domain.MediaVideo && input.Kind != domain.MediaAudio {
		s.writeScrubbedConsoleBadRequest(w, "kind must be image, video, or audio")
		return
	}
	if input.Model == "" {
		s.writeScrubbedConsoleBadRequest(w, "model is required")
		return
	}
	if input.Prompt == "" {
		s.writeScrubbedConsoleBadRequest(w, "prompt is required")
		return
	}
	if input.DurationSec < 0 {
		s.writeScrubbedConsoleBadRequest(w, "duration_sec must be >= 0")
		return
	}
	if input.Kind == domain.MediaAudio && input.AudioMode != "" && input.AudioMode != "fast" && input.AudioMode != "pro" {
		s.writeScrubbedConsoleBadRequest(w, "audio_mode must be fast or pro")
		return
	}

	job, err := svc.StartKlingTestGeneration(r.Context(), input)
	if err != nil {
		s.writeKlingTestPageError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusAccepted, sanitizeKlingTestJobView(job))
}

type klingFinalizePayload struct {
	Confirm bool `json:"confirm"`
}

func (s *Server) handleFinalizeKlingTestJob(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTestPage(w)
	if !ok {
		return
	}
	jobID := parseTestJobID(r)
	if jobID == "" {
		s.writeScrubbedConsoleBadRequest(w, "job_id is required")
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	var payload klingFinalizePayload
	if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}
	if !payload.Confirm {
		s.writeScrubbedConsoleBadRequest(w, "confirm must be true to trigger paid finalization")
		return
	}
	job, err := svc.FinalizeKlingTestJob(r.Context(), jobID, payload.Confirm)
	if err != nil {
		s.writeKlingTestPageError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusAccepted, sanitizeKlingTestJobView(job))
}

func (s *Server) handleListKlingTestJobs(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTestPage(w)
	if !ok {
		return
	}
	jobs, err := svc.ListKlingTestJobs(r.Context())
	if err != nil {
		s.writeKlingTestPageError(w, err)
		return
	}
	clean := make([]KlingTestJobView, len(jobs))
	for i, j := range jobs {
		clean[i] = sanitizeKlingTestJobView(j)
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":  clean,
		"total": len(clean),
	})
}

func (s *Server) handleGetKlingTestJob(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingTestPage(w)
	if !ok {
		return
	}
	jobID := parseTestJobID(r)
	if jobID == "" {
		s.writeScrubbedConsoleBadRequest(w, "job_id is required")
		return
	}
	job, err := svc.GetKlingTestJob(r.Context(), jobID)
	if err != nil {
		s.writeKlingTestPageError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, sanitizeKlingTestJobView(job))
}

func (s *Server) writeKlingTestPageError(w http.ResponseWriter, err error) {
	setConsoleSecurityHeaders(w)
	switch {
	case errors.Is(err, ErrKlingTestJobNotFound), errors.Is(err, ErrKlingAccountNotFound):
		writeAPIError(w, http.StatusNotFound, "not_found", SanitizeMessage(err.Error()))
	case errors.Is(err, ErrKlingAccountBusy), errors.Is(err, ErrKlingOAuthConflict):
		writeAPIError(w, http.StatusConflict, "conflict", SanitizeMessage(err.Error()))
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", SanitizeMessage(err.Error()))
	case errors.Is(err, ErrServiceUnavailable):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", SanitizeMessage(err.Error()))
	default:
		s.writeConsoleError(w, err)
	}
}

func parseTestJobID(r *http.Request) string {
	rawID := strings.TrimSpace(r.PathValue("job_id"))
	if rawID != "" {
		if decoded, err := url.PathUnescape(rawID); err == nil {
			rawID = strings.TrimSpace(decoded)
		}
	}
	return rawID
}

func cloneTestAssets(src []FlowTestAsset) []FlowTestAsset {
	if src == nil {
		return nil
	}
	out := make([]FlowTestAsset, len(src))
	copy(out, src)
	return out
}

func sanitizeKlingTestJobView(v KlingTestJobView) KlingTestJobView {
	out := v
	out.Message = SanitizeMessage(strings.TrimSpace(out.Message))
	out.Error = SanitizeMessage(strings.TrimSpace(out.Error))
	out.Assets = cloneTestAssets(out.Assets)
	if out.Accounting != nil {
		cp := *out.Accounting
		out.Accounting = &cp
	}
	return out
}
