package gateway

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"time"
)

type requestSourceContextKey struct{}

// WithRequestSource attaches a request source label (e.g. "api", "mcp", "finalize") to ctx for unified request logs.
func WithRequestSource(ctx context.Context, source string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, requestSourceContextKey{}, strings.TrimSpace(source))
}

// RequestSourceFromContext returns the request source attached to ctx, defaulting to "api".
func RequestSourceFromContext(ctx context.Context) string {
	if ctx == nil {
		return "api"
	}
	if v, ok := ctx.Value(requestSourceContextKey{}).(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return "api"
}

// FlowRequestLogView is the sanitized API view of a persisted Flow request log entry.
type FlowRequestLogView struct {
	ID             int64     `json:"id"`
	Provider       string    `json:"provider,omitempty"`
	Region         string    `json:"region,omitempty"`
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
	Provider string
	Account  string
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

// UnifiedRequestLogService backs the multi-provider /console/api/request-logs endpoint.
type UnifiedRequestLogService interface {
	ListUnifiedRequestLogs(ctx context.Context, filter FlowRequestLogFilter) ([]FlowRequestLogView, int, error)
}

// WithUnifiedRequestLogService wires the unified multi-provider request log service into the HTTP gateway.
func WithUnifiedRequestLogService(svc UnifiedRequestLogService) Option {
	return func(s *Server) {
		s.unifiedLogs = svc
	}
}

func (s *Server) registerConsoleLogRoutes() {
	s.mux.HandleFunc("GET /console/api/flow/request-logs", s.handleListFlowRequestLogs)
	s.mux.HandleFunc("GET /console/api/request-logs", s.handleListUnifiedRequestLogs)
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
	out.Provider = strings.ToLower(strings.TrimSpace(out.Provider))
	out.Region = strings.ToLower(strings.TrimSpace(out.Region))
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

func (s *Server) handleListUnifiedRequestLogs(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	prov := strings.ToLower(strings.TrimSpace(q.Get("provider")))
	if prov == "" {
		prov = "all"
	}
	if prov != "all" && prov != "flow" && prov != "kling" {
		s.writeScrubbedConsoleBadRequest(w, "provider must be all, flow, or kling")
		return
	}
	filter := FlowRequestLogFilter{
		Provider: prov,
		Account:  strings.TrimSpace(q.Get("account")),
		Model:    strings.TrimSpace(q.Get("model")),
		Status:   strings.TrimSpace(q.Get("status")),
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

	var (
		logs  []FlowRequestLogView
		total int
		err   error
	)
	switch {
	case s != nil && s.unifiedLogs != nil:
		logs, total, err = s.unifiedLogs.ListUnifiedRequestLogs(r.Context(), filter)
	case s != nil && s.flowLogs != nil:
		if prov == "kling" {
			logs = []FlowRequestLogView{}
			total = 0
		} else {
			logs, total, err = s.flowLogs.ListRequestLogs(r.Context(), filter)
		}
	default:
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "request logs service is not configured")
		return
	}
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}

	clean := make([]FlowRequestLogView, len(logs))
	for i, entry := range logs {
		c := sanitizeFlowRequestLogView(entry)
		if c.Provider == "" {
			c.Provider = "flow"
		}
		clean[i] = c
	}

	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"logs":        clean,
		"total":       total,
		"max_entries": 1000,
	})
}
