package gateway

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// FlowRequestLogView is the sanitized API view of a persisted Flow request log entry.
type FlowRequestLogView struct {
	ID             int64     `json:"id"`
	Model          string    `json:"model"`
	Account        string    `json:"account"`
	Status         string    `json:"status"`
	DurationMS     int64     `json:"duration_ms"`
	Error          string    `json:"error,omitempty"`
	Kind           string    `json:"kind,omitempty"`
	Source         string    `json:"source,omitempty"`
	CaptchaRetries int       `json:"captcha_retries"`
	CreatedAt      time.Time `json:"created_at"`
}

// FlowRequestLogFilter narrows listed Flow request log entries.
type FlowRequestLogFilter struct {
	Account string
	Model   string
	Status  string
	Limit   int
}

// FlowRequestLogService backs the local web console Request Logs endpoint.
type FlowRequestLogService interface {
	ListRequestLogs(ctx context.Context, filter FlowRequestLogFilter) ([]FlowRequestLogView, int, error)
}

// WithFlowRequestLogService wires the Flow request log service into the HTTP gateway.
func WithFlowRequestLogService(svc FlowRequestLogService) Option {
	return func(s *Server) {
		s.flowLogs = svc
	}
}

func (s *Server) registerConsoleLogRoutes() {
	s.mux.HandleFunc("GET /console/api/flow/request-logs", s.handleListFlowRequestLogs)
}

func (s *Server) requireFlowLogs(w http.ResponseWriter) (FlowRequestLogService, bool) {
	if s == nil || s.flowLogs == nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "flow request logs service is not configured")
		return nil, false
	}
	return s.flowLogs, true
}

func (s *Server) handleListFlowRequestLogs(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowLogs(w)
	if !ok {
		return
	}
	q := r.URL.Query()
	filter := FlowRequestLogFilter{
		Account: strings.TrimSpace(q.Get("account")),
		Model:   strings.TrimSpace(q.Get("model")),
		Status:  strings.TrimSpace(q.Get("status")),
	}
	if rawLimit := strings.TrimSpace(q.Get("limit")); rawLimit != "" {
		parsed, err := strconv.Atoi(rawLimit)
		if err != nil || parsed <= 0 {
			s.writeScrubbedConsoleBadRequest(w, "limit must be a positive integer")
			return
		}
		if parsed > 1000 {
			parsed = 1000
		}
		filter.Limit = parsed
	}

	logs, total, err := svc.ListRequestLogs(r.Context(), filter)
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}

	clean := make([]FlowRequestLogView, len(logs))
	for i, entry := range logs {
		clean[i] = sanitizeFlowRequestLogView(entry)
	}

	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"logs":        clean,
		"total":       total,
		"max_entries": 1000,
	})
}

func sanitizeFlowRequestLogView(v FlowRequestLogView) FlowRequestLogView {
	out := v
	out.Model = strings.TrimSpace(out.Model)
	out.Account = strings.TrimSpace(out.Account)
	out.Status = strings.TrimSpace(out.Status)
	out.Kind = strings.TrimSpace(out.Kind)
	out.Source = strings.TrimSpace(out.Source)
	out.Error = SanitizeMessage(strings.TrimSpace(out.Error))
	if out.DurationMS < 0 {
		out.DurationMS = 0
	}
	if out.CaptchaRetries < 0 {
		out.CaptchaRetries = 0
	}
	return out
}
