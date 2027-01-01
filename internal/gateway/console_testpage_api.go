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

// ErrFlowTestJobNotFound indicates a test generation job ID does not exist.
var ErrFlowTestJobNotFound = errors.New("flow test job not found")

// FlowTestModelsCatalog lists supported models and basic parameters for the console Test Page.
type FlowTestModelsCatalog struct {
	ImageModels       []string `json:"image_models"`
	VideoModels       []string `json:"video_models"`
	ImageAspectRatios []string `json:"image_aspect_ratios"`
	VideoAspectRatios []string `json:"video_aspect_ratios"`
	ImageResolutions  []string `json:"image_resolutions"`
	VideoResolutions  []string `json:"video_resolutions"`
	VideoDurationsSec []int    `json:"video_durations_sec"`
}

// FlowTestGenerateInput describes a single pinned-account generation request from the Test Page.
type FlowTestGenerateInput struct {
	AccountID   string           `json:"account_id"`
	Kind        domain.MediaKind `json:"kind"`
	Model       string           `json:"model"`
	Prompt      string           `json:"prompt"`
	AspectRatio string           `json:"aspect_ratio,omitempty"`
	Resolution  string           `json:"resolution,omitempty"`
	DurationSec int              `json:"duration_sec,omitempty"`
}

// FlowTestAsset describes one output persisted into staging.AssetStore.
type FlowTestAsset struct {
	AssetID   string `json:"asset_id"`
	URL       string `json:"url"`
	MimeType  string `json:"mime_type"`
	SizeBytes int64  `json:"size_bytes"`
}

// FlowTestJobView describes the live or terminal status of a Test Page generation job.
type FlowTestJobView struct {
	JobID       string           `json:"job_id"`
	AccountID   string           `json:"account_id"`
	Kind        domain.MediaKind `json:"kind"`
	Model       string           `json:"model"`
	Prompt      string           `json:"prompt"`
	AspectRatio string           `json:"aspect_ratio,omitempty"`
	Resolution  string           `json:"resolution,omitempty"`
	DurationSec int              `json:"duration_sec,omitempty"`
	Status      string           `json:"status"`
	Progress    int              `json:"progress"`
	Message     string           `json:"message,omitempty"`
	Assets      []FlowTestAsset  `json:"assets,omitempty"`
	Error       string           `json:"error,omitempty"`
	DurationMS  int64            `json:"duration_ms"`
	CreatedAt   time.Time        `json:"created_at"`
	UpdatedAt   time.Time        `json:"updated_at"`
	CompletedAt *time.Time       `json:"completed_at,omitempty"`
}

// FlowTestPageService backs the local web console Test Generation endpoints.
type FlowTestPageService interface {
	ListTestModels(ctx context.Context) FlowTestModelsCatalog
	StartTestGeneration(ctx context.Context, input FlowTestGenerateInput) (FlowTestJobView, error)
	GetTestJob(ctx context.Context, jobID string) (FlowTestJobView, error)
	ListTestJobs(ctx context.Context) ([]FlowTestJobView, error)
}

// WithFlowTestPageService wires the Flow Test Page backend into the HTTP gateway.
func WithFlowTestPageService(svc FlowTestPageService) Option {
	return func(s *Server) {
		s.flowTestPage = svc
	}
}

func (s *Server) registerConsoleTestPageRoutes() {
	s.mux.HandleFunc("GET /console/api/flow/test-models", s.handleListFlowTestModels)
	s.mux.HandleFunc("POST /console/api/flow/test-generate", s.handleStartFlowTestGeneration)
	s.mux.HandleFunc("GET /console/api/flow/test-jobs", s.handleListFlowTestJobs)
	s.mux.HandleFunc("GET /console/api/flow/test-jobs/{job_id}", s.handleGetFlowTestJob)
}

func (s *Server) requireFlowTestPage(w http.ResponseWriter) (FlowTestPageService, bool) {
	if s == nil || s.flowTestPage == nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "flow test page service is not configured")
		return nil, false
	}
	return s.flowTestPage, true
}

func (s *Server) handleListFlowTestModels(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowTestPage(w)
	if !ok {
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, svc.ListTestModels(r.Context()))
}

func (s *Server) handleStartFlowTestGeneration(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowTestPage(w)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}

	var input FlowTestGenerateInput
	if err := decodeStrictConsoleJSON(rawBody, &input); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}

	input.AccountID = strings.TrimSpace(input.AccountID)
	input.Model = strings.TrimSpace(input.Model)
	input.Prompt = strings.TrimSpace(input.Prompt)
	input.AspectRatio = strings.TrimSpace(input.AspectRatio)
	input.Resolution = strings.TrimSpace(input.Resolution)
	input.Kind = domain.MediaKind(strings.ToLower(strings.TrimSpace(string(input.Kind))))

	if input.AccountID == "" {
		s.writeScrubbedConsoleBadRequest(w, "account_id is required")
		return
	}
	if input.Kind != domain.MediaImage && input.Kind != domain.MediaVideo {
		s.writeScrubbedConsoleBadRequest(w, "kind must be image or video")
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

	job, err := svc.StartTestGeneration(r.Context(), input)
	if err != nil {
		if errors.Is(err, ErrFlowTestJobNotFound) {
			setConsoleSecurityHeaders(w)
			writeAPIError(w, http.StatusNotFound, "test_job_not_found", SanitizeMessage(err.Error()))
			return
		}
		s.writeConsoleError(w, err)
		return
	}

	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusAccepted, sanitizeFlowTestJobView(job))
}

func (s *Server) handleListFlowTestJobs(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowTestPage(w)
	if !ok {
		return
	}
	jobs, err := svc.ListTestJobs(r.Context())
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	clean := make([]FlowTestJobView, len(jobs))
	for i, j := range jobs {
		clean[i] = sanitizeFlowTestJobView(j)
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"jobs":  clean,
		"total": len(clean),
	})
}

func (s *Server) handleGetFlowTestJob(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowTestPage(w)
	if !ok {
		return
	}
	rawID := strings.TrimSpace(r.PathValue("job_id"))
	if rawID != "" {
		if decoded, err := url.PathUnescape(rawID); err == nil {
			rawID = strings.TrimSpace(decoded)
		}
	}
	if rawID == "" {
		s.writeScrubbedConsoleBadRequest(w, "job_id is required")
		return
	}

	job, err := svc.GetTestJob(r.Context(), rawID)
	if err != nil {
		if errors.Is(err, ErrFlowTestJobNotFound) {
			setConsoleSecurityHeaders(w)
			writeAPIError(w, http.StatusNotFound, "test_job_not_found", SanitizeMessage(err.Error()))
			return
		}
		s.writeConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, sanitizeFlowTestJobView(job))
}

func sanitizeFlowTestJobView(v FlowTestJobView) FlowTestJobView {
	out := v
	out.Message = SanitizeMessage(strings.TrimSpace(out.Message))
	out.Error = SanitizeMessage(strings.TrimSpace(out.Error))
	if out.Assets != nil {
		copied := make([]FlowTestAsset, len(out.Assets))
		copy(copied, out.Assets)
		out.Assets = copied
	}
	return out
}
