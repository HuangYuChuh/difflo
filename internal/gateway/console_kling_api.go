package gateway

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

var (
	// ErrKlingAccountNotFound indicates a requested Kling account does not exist.
	ErrKlingAccountNotFound = errors.New("kling account not found")
	// ErrKlingAccountBusy indicates an account owns in-flight jobs and cannot be deleted or change region.
	ErrKlingAccountBusy = errors.New("kling account has active in-flight jobs")
	// ErrKlingOAuthConflict indicates a conflicting OAuth session or invalid state transition.
	ErrKlingOAuthConflict = errors.New("kling oauth conflict")
)

// KlingModelsSummary summarizes cached model and tool counts without exposing upstream user IDs.
type KlingModelsSummary struct {
	ModelCount           int      `json:"model_count"`
	GenerationToolsCount int      `json:"generation_tools_count"`
	GenerationTools      []string `json:"generation_tools,omitempty"`
	SupportsFinal        bool     `json:"supports_final"`
}

// KlingConsoleAccount is the sanitized HTTP view of a Kling account in the local console.
type KlingConsoleAccount struct {
	ID                  string              `json:"id"`
	Alias               string              `json:"alias,omitempty"`
	Region              string              `json:"region"`
	Enabled             bool                `json:"enabled"`
	DisabledReason      string              `json:"disabled_reason,omitempty"`
	AuthStatus          string              `json:"auth_status"`
	AuthScope           string              `json:"auth_scope"`
	CanGenerate         bool                `json:"can_generate"`
	BindingID           string              `json:"binding_id,omitempty"`
	PreferWatermarkFree bool                `json:"prefer_watermark_free"`
	Priority            int                 `json:"priority"`
	MaxConcurrency      int                 `json:"max_concurrency"`
	ImageConcurrency    int                 `json:"image_concurrency"`
	VideoConcurrency    int                 `json:"video_concurrency"`
	AvailableCredits    *float64            `json:"available_credits,omitempty"`
	MembershipType      string              `json:"membership_type,omitempty"`
	ModelsSummary       *KlingModelsSummary `json:"models_summary,omitempty"`
	ActiveSlots         int                 `json:"active_slots"`
	HasPendingJobs      bool                `json:"has_pending_jobs"`
	Source              string              `json:"source"`
	QueryOnly           bool                `json:"query_only"`
}

// KlingAccountUpsertInput describes create/upsert fields for a dynamic Kling account.
type KlingAccountUpsertInput struct {
	ID                  string `json:"id"`
	Alias               string `json:"alias,omitempty"`
	Region              string `json:"region"`
	Enabled             *bool  `json:"enabled,omitempty"`
	PreferWatermarkFree *bool  `json:"prefer_watermark_free,omitempty"`
	Priority            int    `json:"priority,omitempty"`
	MaxConcurrency      int    `json:"max_concurrency,omitempty"`
	ImageConcurrency    int    `json:"image_concurrency,omitempty"`
	VideoConcurrency    int    `json:"video_concurrency,omitempty"`
}

// KlingAccountPatchInput describes partial updates for an existing Kling account.
type KlingAccountPatchInput struct {
	Alias               *string `json:"alias,omitempty"`
	Region              *string `json:"region,omitempty"`
	Enabled             *bool   `json:"enabled,omitempty"`
	PreferWatermarkFree *bool   `json:"prefer_watermark_free,omitempty"`
	Priority            *int    `json:"priority,omitempty"`
	MaxConcurrency      *int    `json:"max_concurrency,omitempty"`
	ImageConcurrency    *int    `json:"image_concurrency,omitempty"`
	VideoConcurrency    *int    `json:"video_concurrency,omitempty"`
}

// KlingOAuthStartResult contains safe metadata for launching browser authorization.
// It never contains PKCE verifiers, tokens, or raw authorization codes.
type KlingOAuthStartResult struct {
	SessionID       string    `json:"session_id"`
	AccountID       string    `json:"account_id"`
	Region          string    `json:"region"`
	AllowGeneration bool      `json:"allow_generation"`
	AuthorizeURL    string    `json:"authorize_url"`
	CallbackOrigin  string    `json:"callback_origin"`
	ExpiresAt       time.Time `json:"expires_at"`
	Stage           string    `json:"stage"`
}

// KlingOAuthStatusResult describes the live state of a web-triggered Kling OAuth session.
type KlingOAuthStatusResult struct {
	SessionID       string               `json:"session_id,omitempty"`
	AccountID       string               `json:"account_id"`
	Status          string               `json:"status"`
	Stage           string               `json:"stage,omitempty"`
	AllowGeneration bool                 `json:"allow_generation"`
	ExpiresAt       *time.Time           `json:"expires_at,omitempty"`
	Error           string               `json:"error,omitempty"`
	Account         *KlingConsoleAccount `json:"account,omitempty"`
}

// KlingConsoleService backs /console/api/kling/* account management and web OAuth routes.
type KlingConsoleService interface {
	ListKlingAccounts(ctx context.Context) ([]KlingConsoleAccount, error)
	UpsertKlingAccount(ctx context.Context, in KlingAccountUpsertInput) (KlingConsoleAccount, error)
	UpdateKlingAccount(ctx context.Context, id string, patch KlingAccountPatchInput) (KlingConsoleAccount, error)
	SetKlingAccountEnabled(ctx context.Context, id string, enabled bool) (KlingConsoleAccount, error)
	DeleteKlingAccount(ctx context.Context, id string) error
	RefreshKlingAccount(ctx context.Context, id string) (KlingConsoleAccount, error)

	StartKlingOAuth(ctx context.Context, id string, allowGeneration bool) (KlingOAuthStartResult, error)
	GetKlingOAuthStatus(ctx context.Context, id string) (KlingOAuthStatusResult, error)
	SubmitKlingOAuthCallback(ctx context.Context, id string, callbackURL string) (KlingOAuthStatusResult, error)
	CancelKlingOAuth(ctx context.Context, id string) (KlingOAuthStatusResult, error)
}

// WithKlingConsoleService wires the Kling local web console backend into the HTTP gateway.
func WithKlingConsoleService(svc KlingConsoleService) Option {
	return func(s *Server) {
		s.klingConsole = svc
	}
}

func (s *Server) registerKlingConsoleRoutes() {
	s.mux.HandleFunc("GET /console/api/kling/accounts", s.handleListKlingAccounts)
	s.mux.HandleFunc("POST /console/api/kling/accounts", s.handleUpsertKlingAccount)
	s.mux.HandleFunc("PATCH /console/api/kling/accounts/{account_id}", s.handleUpdateKlingAccount)
	s.mux.HandleFunc("PUT /console/api/kling/accounts/{account_id}", s.handleUpdateKlingAccount)
	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/enable", s.handleEnableKlingAccount)
	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/disable", s.handleDisableKlingAccount)
	s.mux.HandleFunc("DELETE /console/api/kling/accounts/{account_id}", s.handleDeleteKlingAccount)
	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/refresh", s.handleRefreshKlingAccount)

	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/oauth/start", s.handleStartKlingOAuth)
	s.mux.HandleFunc("GET /console/api/kling/accounts/{account_id}/oauth/status", s.handleGetKlingOAuthStatus)
	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/oauth/callback", s.handleSubmitKlingOAuthCallback)
	s.mux.HandleFunc("POST /console/api/kling/accounts/{account_id}/oauth/cancel", s.handleCancelKlingOAuth)
}

func (s *Server) requireKlingConsole(w http.ResponseWriter) (KlingConsoleService, bool) {
	if s == nil || s.klingConsole == nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "kling console service is not configured")
		return nil, false
	}
	return s.klingConsole, true
}

func (s *Server) handleListKlingAccounts(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accounts, err := svc.ListKlingAccounts(r.Context())
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	clean := make([]KlingConsoleAccount, len(accounts))
	for i, acc := range accounts {
		clean[i] = sanitizeKlingAccountView(acc)
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts": clean,
		"total":    len(clean),
	})
}

func (s *Server) handleUpsertKlingAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	var in KlingAccountUpsertInput
	if err := decodeStrictConsoleJSON(rawBody, &in); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}
	in.ID = strings.TrimSpace(in.ID)
	in.Alias = strings.TrimSpace(in.Alias)
	in.Region = strings.ToLower(strings.TrimSpace(in.Region))
	if in.ID == "" {
		s.writeScrubbedConsoleBadRequest(w, "id is required")
		return
	}
	if in.Region != "cn" && in.Region != "global" {
		s.writeScrubbedConsoleBadRequest(w, "region must be cn or global")
		return
	}
	if in.MaxConcurrency < 0 || in.ImageConcurrency < 0 || in.VideoConcurrency < 0 {
		s.writeScrubbedConsoleBadRequest(w, "concurrency limits must be >= 0")
		return
	}
	view, err := svc.UpsertKlingAccount(r.Context(), in)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusCreated, map[string]any{
		"account": sanitizeKlingAccountView(view),
	})
}

func (s *Server) handleUpdateKlingAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	var patch KlingAccountPatchInput
	if err := decodeStrictConsoleJSON(rawBody, &patch); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}
	if patch.Region != nil {
		reg := strings.ToLower(strings.TrimSpace(*patch.Region))
		if reg != "cn" && reg != "global" {
			s.writeScrubbedConsoleBadRequest(w, "region must be cn or global")
			return
		}
		patch.Region = &reg
	}
	if patch.MaxConcurrency != nil && *patch.MaxConcurrency < 0 {
		s.writeScrubbedConsoleBadRequest(w, "max_concurrency must be >= 0")
		return
	}
	if patch.ImageConcurrency != nil && *patch.ImageConcurrency < 0 {
		s.writeScrubbedConsoleBadRequest(w, "image_concurrency must be >= 0")
		return
	}
	if patch.VideoConcurrency != nil && *patch.VideoConcurrency < 0 {
		s.writeScrubbedConsoleBadRequest(w, "video_concurrency must be >= 0")
		return
	}
	view, err := svc.UpdateKlingAccount(r.Context(), accountID, patch)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeKlingAccountView(view),
	})
}

func (s *Server) handleEnableKlingAccount(w http.ResponseWriter, r *http.Request) {
	s.handleToggleKlingAccount(w, r, true)
}

func (s *Server) handleDisableKlingAccount(w http.ResponseWriter, r *http.Request) {
	s.handleToggleKlingAccount(w, r, false)
}

func (s *Server) handleToggleKlingAccount(w http.ResponseWriter, r *http.Request, enabled bool) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	view, err := svc.SetKlingAccountEnabled(r.Context(), accountID, enabled)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeKlingAccountView(view),
	})
}

func (s *Server) handleDeleteKlingAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	if err := svc.DeleteKlingAccount(r.Context(), accountID); err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "deleted",
		"deleted": accountID,
	})
}

func (s *Server) handleRefreshKlingAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	view, err := svc.RefreshKlingAccount(r.Context(), accountID)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeKlingAccountView(view),
	})
}

type klingOAuthStartPayload struct {
	AllowGeneration *bool `json:"allow_generation"`
}

func (s *Server) handleStartKlingOAuth(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	allowGen := true
	if len(bytes.TrimSpace(rawBody)) > 0 {
		var payload klingOAuthStartPayload
		if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
			s.writeScrubbedConsoleBadRequest(w, err.Error())
			return
		}
		if payload.AllowGeneration != nil {
			allowGen = *payload.AllowGeneration
		}
	}
	res, err := svc.StartKlingOAuth(r.Context(), accountID, allowGen)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleGetKlingOAuthStatus(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	res, err := svc.GetKlingOAuthStatus(r.Context(), accountID)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	res.Error = SanitizeMessage(strings.TrimSpace(res.Error))
	if res.Account != nil {
		clean := sanitizeKlingAccountView(*res.Account)
		res.Account = &clean
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, res)
}

type klingOAuthCallbackPayload struct {
	CallbackURL string `json:"callback_url"`
}

func (s *Server) handleSubmitKlingOAuthCallback(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}
	var payload klingOAuthCallbackPayload
	if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}
	rawCallback := strings.TrimSpace(payload.CallbackURL)
	if rawCallback == "" {
		s.writeScrubbedConsoleBadRequest(w, "callback_url is required")
		return
	}
	secrets := collectConsoleCallbackSecrets(rawCallback)
	res, err := svc.SubmitKlingOAuthCallback(r.Context(), accountID, rawCallback)
	if err != nil {
		s.writeKlingConsoleError(w, err, secrets...)
		return
	}
	res.Error = scrubConsoleSecrets(SanitizeMessage(strings.TrimSpace(res.Error)), secrets...)
	if res.Account != nil {
		clean := sanitizeKlingAccountView(*res.Account)
		res.Account = &clean
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) handleCancelKlingOAuth(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireKlingConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	res, err := svc.CancelKlingOAuth(r.Context(), accountID)
	if err != nil {
		s.writeKlingConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, res)
}

func (s *Server) writeKlingConsoleError(w http.ResponseWriter, err error, extraSecrets ...string) {
	setConsoleSecurityHeaders(w)
	msg := scrubConsoleSecrets(SanitizeMessage(err.Error()), extraSecrets...)
	switch {
	case errors.Is(err, ErrKlingAccountNotFound):
		writeAPIError(w, http.StatusNotFound, "kling_account_not_found", msg)
	case errors.Is(err, ErrKlingAccountBusy), errors.Is(err, ErrKlingOAuthConflict):
		writeAPIError(w, http.StatusConflict, "conflict", msg)
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", msg)
	case errors.Is(err, ErrServiceUnavailable):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", msg)
	default:
		s.writeConsoleError(w, err, extraSecrets...)
	}
}

func sanitizeKlingAccountView(v KlingConsoleAccount) KlingConsoleAccount {
	out := v
	out.DisabledReason = SanitizeMessage(strings.TrimSpace(out.DisabledReason))
	out.MembershipType = SanitizeMessage(strings.TrimSpace(out.MembershipType))
	if out.ModelsSummary != nil {
		ms := *out.ModelsSummary
		if ms.GenerationTools != nil {
			copied := make([]string, len(ms.GenerationTools))
			copy(copied, ms.GenerationTools)
			ms.GenerationTools = copied
		}
		out.ModelsSummary = &ms
	}
	if out.ActiveSlots < 0 {
		out.ActiveSlots = 0
	}
	return out
}

func collectConsoleCallbackSecrets(rawCallback string) []string {
	secrets := collectConsoleSecrets(rawCallback, "")
	if parsed, err := url.Parse(strings.TrimSpace(rawCallback)); err == nil {
		for _, vals := range parsed.Query() {
			for _, v := range vals {
				v = strings.TrimSpace(v)
				if len(v) >= minConsoleSecretScrubLen {
					secrets = append(secrets, v)
				}
			}
		}
	}
	return secrets
}
