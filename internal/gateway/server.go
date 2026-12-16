package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	defaultMaxBodyBytes     int64 = 1 << 20
	defaultSyncImageTimeout       = 120 * time.Second
	defaultSSEHeartbeat           = 15 * time.Second
)

type Option func(*Server)

func WithJobService(svc JobService) Option {
	return func(s *Server) {
		s.jobs = svc
	}
}

func WithSyncImageTimeout(d time.Duration) Option {
	return func(s *Server) {
		if d > 0 {
			s.syncImageTimeout = d
		}
	}
}

func WithSSEHeartbeat(d time.Duration) Option {
	return func(s *Server) {
		if d > 0 {
			s.sseHeartbeat = d
		}
	}
}

func WithMCPHandler(h http.Handler) Option {
	return func(s *Server) {
		s.mcpHandler = h
	}
}

func WithMaxBodyBytes(limit int64) Option {
	return func(s *Server) {
		if limit > 0 {
			s.maxBodyBytes = limit
		}
	}
}

type Server struct {
	Addr             string
	Version          string
	mux              *http.ServeMux
	jobs             JobService
	mcpHandler       http.Handler
	syncImageTimeout time.Duration
	sseHeartbeat     time.Duration
	maxBodyBytes     int64
}

func NewServer(addr, version string, opts ...Option) *Server {
	s := &Server{
		Addr:             addr,
		Version:          version,
		mux:              http.NewServeMux(),
		syncImageTimeout: defaultSyncImageTimeout,
		sseHeartbeat:     defaultSSEHeartbeat,
		maxBodyBytes:     defaultMaxBodyBytes,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	s.registerRoutes()
	return s
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("POST /v1/media/jobs", s.handleCreateJob)
	s.mux.HandleFunc("GET /v1/media/jobs/{job_id}", s.handleGetJob)
	s.mux.HandleFunc("GET /v1/media/jobs/{job_id}/events", s.handleJobEvents)
	s.mux.HandleFunc("POST /v1/media/jobs/{job_id}/cancel", s.handleCancelJob)
	s.mux.HandleFunc("POST /v1/images/generations", s.handleOpenAIImagesGenerations)

	if s.mcpHandler != nil {
		s.mux.Handle("/mcp", s.mcpHandler)
	}
}

func (s *Server) Handler() http.Handler {
	return s.mux
}

func (s *Server) ListenAndServe() error {
	srv := &http.Server{
		Addr:              s.Addr,
		Handler:           s.mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	return srv.ListenAndServe()
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "ok",
		"service": "difflo",
		"version": s.Version,
		"time":    time.Now().UTC().Format(time.RFC3339),
	})
}

type createJobRequest struct {
	IdempotencyKey string            `json:"idempotency_key"`
	Kind           domain.MediaKind  `json:"kind"`
	Model          string            `json:"model"`
	Prompt         string            `json:"prompt"`
	AspectRatio    string            `json:"aspect_ratio,omitempty"`
	Resolution     string            `json:"resolution,omitempty"`
	DurationSec    int               `json:"duration_sec,omitempty"`
	ReferenceIDs   []string          `json:"reference_ids,omitempty"`
	RouteMode      domain.RouteMode  `json:"route_mode,omitempty"`
	AllowRelax     bool              `json:"allow_relax,omitempty"`
	Extra          map[string]string `json:"extra,omitempty"`
}

func (s *Server) handleCreateJob(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "job service is not configured")
		return
	}

	var req createJobRequest
	if err := decodeJSONBody(w, r, s.maxBodyBytes, &req, true); err != nil {
		writeDecodeError(w, err)
		return
	}

	if !IsValidMediaKind(req.Kind) {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "kind must be 'image' or 'video'")
		return
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "prompt is required")
		return
	}
	model := strings.TrimSpace(req.Model)
	if model == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "model is required")
		return
	}
	if req.DurationSec < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "duration_sec cannot be negative")
		return
	}

	routeMode := req.RouteMode
	if routeMode == "" {
		routeMode = domain.RouteSmartBurn
	} else if !IsValidRouteMode(routeMode) {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "route_mode must be one of smart_burn, smart_value, smart_fast, order")
		return
	}

	idempKey := strings.TrimSpace(req.IdempotencyKey)
	if idempKey == "" {
		idempKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}

	spec := domain.JobSpec{
		IdempotencyKey: idempKey,
		Kind:           req.Kind,
		Model:          model,
		Prompt:         req.Prompt,
		AspectRatio:    strings.TrimSpace(req.AspectRatio),
		Resolution:     strings.TrimSpace(req.Resolution),
		DurationSec:    req.DurationSec,
		ReferenceIDs:   req.ReferenceIDs,
		RouteMode:      routeMode,
		AllowRelax:     req.AllowRelax,
		Extra:          req.Extra,
	}

	rec, err := s.jobs.SubmitJob(r.Context(), spec)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if rec == nil || strings.TrimSpace(rec.JobID) == "" {
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "job service returned invalid record")
		return
	}

	clean := CloneJobRecord(rec)
	if clean.Kind == "" {
		clean.Kind = spec.Kind
	}
	if clean.Model == "" {
		clean.Model = spec.Model
	}
	if clean.CreatedAt.IsZero() {
		clean.CreatedAt = time.Now().UTC()
	}
	if clean.UpdatedAt.IsZero() {
		clean.UpdatedAt = clean.CreatedAt
	}

	writeJSON(w, http.StatusAccepted, clean)
}

func (s *Server) handleGetJob(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "job service is not configured")
		return
	}

	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "job_id is required")
		return
	}

	rec, err := s.jobs.GetJob(r.Context(), jobID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if rec == nil {
		writeAPIError(w, http.StatusNotFound, "job_not_found", "job not found")
		return
	}

	writeJSON(w, http.StatusOK, CloneJobRecord(rec))
}

func (s *Server) handleCancelJob(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "job service is not configured")
		return
	}

	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "job_id is required")
		return
	}

	rec, err := s.jobs.CancelJob(r.Context(), jobID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if rec == nil {
		writeAPIError(w, http.StatusNotFound, "job_not_found", "job not found")
		return
	}

	writeJSON(w, http.StatusOK, CloneJobRecord(rec))
}

func (s *Server) handleJobEvents(w http.ResponseWriter, r *http.Request) {
	if s.jobs == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "job service is not configured")
		return
	}

	jobID := strings.TrimSpace(r.PathValue("job_id"))
	if jobID == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "job_id is required")
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeAPIError(w, http.StatusInternalServerError, "streaming_unsupported", "streaming is not supported by response writer")
		return
	}

	initial, err := s.jobs.GetJob(r.Context(), jobID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if initial == nil {
		writeAPIError(w, http.StatusNotFound, "job_not_found", "job not found")
		return
	}

	if initial.IsTerminal() {
		setSSEHeaders(w)
		w.WriteHeader(http.StatusOK)
		_ = writeSSEJobEvent(w, flusher, JobEventFromRecord(initial, 1))
		return
	}

	events, unsub, err := s.jobs.SubscribeJob(r.Context(), jobID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	defer func() {
		if unsub != nil {
			unsub()
		}
	}()

	snap, err := s.jobs.GetJob(r.Context(), jobID)
	if err != nil {
		writeServiceError(w, err)
		return
	}
	if snap == nil {
		writeAPIError(w, http.StatusNotFound, "job_not_found", "job not found")
		return
	}

	setSSEHeaders(w)
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	var lastSeq int64
drainBuffered:
	for {
		select {
		case ev, open := <-events:
			if !open {
				if snap.IsTerminal() {
					_ = writeSSEJobEvent(w, flusher, JobEventFromRecord(snap, lastSeq+1))
				} else {
					_ = writeSSEErrorEvent(w, flusher, jobID, "stream_closed", "job event stream closed before terminal phase")
				}
				return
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
			if err := writeSSEJobEvent(w, flusher, norm); err != nil {
				return
			}
			if norm.IsTerminal() {
				return
			}
		default:
			break drainBuffered
		}
	}

	if snap.IsTerminal() {
		_ = writeSSEJobEvent(w, flusher, JobEventFromRecord(snap, lastSeq+1))
		return
	}

	ticker := time.NewTicker(s.sseHeartbeat)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
				return
			}
			flusher.Flush()
		case ev, open := <-events:
			if !open {
				if r.Context().Err() == nil {
					if latest, gerr := s.jobs.GetJob(r.Context(), jobID); gerr == nil && latest != nil && latest.IsTerminal() {
						_ = writeSSEJobEvent(w, flusher, JobEventFromRecord(latest, lastSeq+1))
					} else {
						_ = writeSSEErrorEvent(w, flusher, jobID, "stream_closed", "job event stream closed before terminal phase")
					}
				}
				return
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
			if err := writeSSEJobEvent(w, flusher, norm); err != nil {
				return
			}
			if norm.IsTerminal() {
				return
			}
		}
	}
}

func setSSEHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
}

func writeSSEJobEvent(w io.Writer, flusher http.Flusher, ev JobEvent) error {
	payload, err := json.Marshal(ev)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: job.update\ndata: %s\n\n", ev.Sequence, payload); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeSSEErrorEvent(w io.Writer, flusher http.Flusher, jobID, code, message string) error {
	payload, err := json.Marshal(apiErrorResponse{
		Error:   code,
		Message: SanitizeMessage(message),
		JobID:   jobID,
	})
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: error\ndata: %s\n\n", payload); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

type apiErrorResponse struct {
	Error   string `json:"error"`
	Message string `json:"message"`
	JobID   string `json:"job_id,omitempty"`
}

func writeAPIError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, apiErrorResponse{
		Error:   code,
		Message: SanitizeMessage(message),
	})
}

func writeServiceError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
	case errors.Is(err, ErrJobNotFound):
		writeAPIError(w, http.StatusNotFound, "job_not_found", err.Error())
	case errors.Is(err, ErrJobNotCancelable):
		writeAPIError(w, http.StatusConflict, "job_not_cancelable", err.Error())
	case errors.Is(err, ErrServiceUnavailable):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, "gateway_timeout", "upstream operation timed out")
	default:
		log.Printf("difflo gateway internal service error: %s", SanitizeMessage(err.Error()))
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}

var errPayloadTooLarge = errors.New("request body exceeds maximum allowed size")

func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any, disallowUnknown bool) error {
	if r.Body == nil {
		return fmt.Errorf("%w: empty request body", ErrInvalidRequest)
	}
	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	defer func() {
		_ = limited.Close()
	}()

	dec := json.NewDecoder(limited)
	if disallowUnknown {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return errPayloadTooLarge
		}
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return errPayloadTooLarge
		}
		return fmt.Errorf("%w: unexpected trailing JSON data", ErrInvalidRequest)
	}
	return nil
}

func writeDecodeError(w http.ResponseWriter, err error) {
	if errors.Is(err, errPayloadTooLarge) {
		writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", err.Error())
		return
	}
	writeAPIError(w, http.StatusBadRequest, "invalid_json", err.Error())
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		log.Printf("difflo gateway marshal response error: %v", err)
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(http.StatusInternalServerError)
		if _, werr := w.Write([]byte(`{"error":"internal_encode_error","message":"failed to encode response"}` + "\n")); werr != nil {
			log.Printf("difflo gateway write fallback response error: %v", werr)
		}
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if _, err := w.Write(append(body, '\n')); err != nil {
		log.Printf("difflo gateway write response error: %v", err)
	}
}
