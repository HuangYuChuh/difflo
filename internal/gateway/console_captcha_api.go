package gateway

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

// FlowCaptchaProviderStatusView is the strictly redacted API view of one captcha provider.
type FlowCaptchaProviderStatusView struct {
	ID                  string     `json:"id"`
	Name                string     `json:"name"`
	Provider            string     `json:"provider"`
	Enabled             bool       `json:"enabled"`
	Priority            int        `json:"priority"`
	Weight              int        `json:"weight"`
	Status              string     `json:"status"`
	CooldownUntil       *time.Time `json:"cooldown_until,omitempty"`
	CooldownRemainingS  int64      `json:"cooldown_remaining_seconds"`
	CooldownReason      string     `json:"cooldown_reason,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
}

// FlowCaptchaPoolStatusView is the read-only API response for the captcha pool status endpoint.
type FlowCaptchaPoolStatusView struct {
	Strategy  string                          `json:"strategy"`
	Providers []FlowCaptchaProviderStatusView `json:"providers"`
}

// FlowCaptchaStatusService exposes read-only captcha pool health status to the web console.
type FlowCaptchaStatusService interface {
	CaptchaPoolStatus(ctx context.Context) FlowCaptchaPoolStatusView
}

// WithFlowCaptchaStatusService wires the read-only captcha pool status service into the HTTP gateway.
func WithFlowCaptchaStatusService(svc FlowCaptchaStatusService) Option {
	return func(s *Server) {
		s.flowCaptchaStatus = svc
	}
}

func (s *Server) registerConsoleCaptchaStatusRoutes() {
	s.mux.HandleFunc("GET /console/api/flow/captcha-status", s.handleGetFlowCaptchaStatus)
}

func (s *Server) handleGetFlowCaptchaStatus(w http.ResponseWriter, r *http.Request) {
	setConsoleSecurityHeaders(w)
	if s == nil || s.flowCaptchaStatus == nil {
		writeJSON(w, http.StatusOK, FlowCaptchaPoolStatusView{
			Strategy:  "balanced",
			Providers: []FlowCaptchaProviderStatusView{},
		})
		return
	}
	view := s.flowCaptchaStatus.CaptchaPoolStatus(r.Context())
	clean := sanitizeFlowCaptchaPoolStatus(view)
	writeJSON(w, http.StatusOK, clean)
}

func sanitizeFlowCaptchaPoolStatus(v FlowCaptchaPoolStatusView) FlowCaptchaPoolStatusView {
	strategy := strings.ToLower(strings.TrimSpace(v.Strategy))
	if strategy != "failover" {
		strategy = "balanced"
	}
	providers := make([]FlowCaptchaProviderStatusView, len(v.Providers))
	for i, p := range v.Providers {
		status := strings.ToLower(strings.TrimSpace(p.Status))
		switch status {
		case "active", "cooldown", "disabled":
		default:
			if !p.Enabled {
				status = "disabled"
			} else {
				status = "active"
			}
		}
		rem := p.CooldownRemainingS
		if rem < 0 {
			rem = 0
		}
		fails := p.ConsecutiveFailures
		if fails < 0 {
			fails = 0
		}
		reason := ""
		if r := strings.TrimSpace(p.CooldownReason); r != "" {
			reason = vault.Redact(SanitizeMessage(r))
		}
		providers[i] = FlowCaptchaProviderStatusView{
			ID:                  vault.Redact(strings.TrimSpace(p.ID)),
			Name:                vault.Redact(strings.TrimSpace(p.Name)),
			Provider:            strings.ToLower(strings.TrimSpace(p.Provider)),
			Enabled:             p.Enabled,
			Priority:            p.Priority,
			Weight:              p.Weight,
			Status:              status,
			CooldownUntil:       p.CooldownUntil,
			CooldownRemainingS:  rem,
			CooldownReason:      reason,
			ConsecutiveFailures: fails,
		}
	}
	return FlowCaptchaPoolStatusView{
		Strategy:  strategy,
		Providers: providers,
	}
}
