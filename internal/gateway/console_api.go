package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

func (s *Server) requireFlowConsole(w http.ResponseWriter) (FlowConsoleService, bool) {
	if s == nil || s.flowConsole == nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "flow console service is not configured")
		return nil, false
	}
	return s.flowConsole, true
}

func (s *Server) handleListFlowAccounts(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}
	accounts, err := svc.ListAccounts(r.Context())
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	clean := make([]FlowAccountView, len(accounts))
	for i, acc := range accounts {
		clean[i] = sanitizeFlowAccountView(acc)
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"accounts": clean,
		"total":    len(clean),
	})
}

type flowAccountImportPayload struct {
	ID               string          `json:"id"`
	Email            string          `json:"email"`
	Cookies          json.RawMessage `json:"cookies"`
	Alias            string          `json:"alias"`
	ProxyURL         string          `json:"proxy_url"`
	ImageConcurrency int             `json:"image_concurrency"`
	VideoConcurrency int             `json:"video_concurrency"`
	MaxConcurrency   int             `json:"max_concurrency"`
	Priority         int             `json:"priority"`
	Tier             string          `json:"tier"`
	Credits          *float64        `json:"credits"`
	Enabled          *bool           `json:"enabled"`
	DisabledReason   string          `json:"disabled_reason"`
}

func (s *Server) handleImportFlowAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}
	rawBody, ok := s.readConsoleBody(w, r, s.maxBodyBytes)
	if !ok {
		return
	}

	var payload flowAccountImportPayload
	if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}

	secrets := collectConsoleSecrets(string(payload.Cookies), payload.ProxyURL)
	input, err := buildImportInputFromPayload(payload)
	if err != nil {
		s.writeConsoleError(w, err, secrets...)
		return
	}

	view, updated, err := svc.ImportAccount(r.Context(), input)
	if err != nil {
		s.writeConsoleError(w, err, secrets...)
		return
	}

	status := http.StatusCreated
	if updated {
		status = http.StatusOK
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, status, map[string]any{
		"account": sanitizeFlowAccountView(view),
		"updated": updated,
	})
}

type flowAccountPatchPayload struct {
	Alias            *string         `json:"alias"`
	ProxyURL         *string         `json:"proxy_url"`
	ClearProxy       bool            `json:"clear_proxy"`
	ImageConcurrency *int            `json:"image_concurrency"`
	VideoConcurrency *int            `json:"video_concurrency"`
	MaxConcurrency   *int            `json:"max_concurrency"`
	Priority         *int            `json:"priority"`
	Tier             *string         `json:"tier"`
	Credits          *float64        `json:"credits"`
	ClearCredits     bool            `json:"clear_credits"`
	Enabled          *bool           `json:"enabled"`
	DisabledReason   *string         `json:"disabled_reason"`
	Cookies          json.RawMessage `json:"cookies"`
}

func (s *Server) handleUpdateFlowAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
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

	var payload flowAccountPatchPayload
	if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
		s.writeScrubbedConsoleBadRequest(w, err.Error())
		return
	}

	var proxySecret string
	if payload.ProxyURL != nil {
		proxySecret = *payload.ProxyURL
	}
	secrets := collectConsoleSecrets(string(payload.Cookies), proxySecret)

	patch, err := buildPatchInputFromPayload(payload)
	if err != nil {
		s.writeConsoleError(w, err, secrets...)
		return
	}

	view, err := svc.UpdateAccount(r.Context(), accountID, patch)
	if err != nil {
		s.writeConsoleError(w, err, secrets...)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeFlowAccountView(view),
	})
}

func (s *Server) handleEnableFlowAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	view, err := svc.SetAccountEnabled(r.Context(), accountID, true, "")
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeFlowAccountView(view),
	})
}

type disableFlowAccountPayload struct {
	Reason string `json:"reason"`
}

func (s *Server) handleDisableFlowAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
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
	reason := "disabled via web console"
	if len(bytes.TrimSpace(rawBody)) > 0 {
		var payload disableFlowAccountPayload
		if err := decodeStrictConsoleJSON(rawBody, &payload); err != nil {
			s.writeScrubbedConsoleBadRequest(w, err.Error())
			return
		}
		if trimmed := strings.TrimSpace(payload.Reason); trimmed != "" {
			reason = SanitizeMessage(trimmed)
		}
	}

	view, err := svc.SetAccountEnabled(r.Context(), accountID, false, reason)
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"account": sanitizeFlowAccountView(view),
	})
}

func (s *Server) handleDeleteFlowAccount(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}
	accountID, ok := parseConsoleAccountID(w, r)
	if !ok {
		return
	}
	if err := svc.DeleteAccount(r.Context(), accountID); err != nil {
		s.writeConsoleError(w, err)
		return
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "deleted",
		"deleted": accountID,
	})
}

type batchImportEnvelope struct {
	Version            int               `json:"version"`
	Provider           string            `json:"provider"`
	ExportedAt         string            `json:"exported_at"`
	IncludeCredentials *bool             `json:"include_credentials"`
	Accounts           []json.RawMessage `json:"accounts"`
}

func (s *Server) handleBatchImportFlowAccounts(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}
	limit := max(s.maxBodyBytes, defaultConsoleBatchMaxBytes)
	rawBody, ok := s.readConsoleBody(w, r, limit)
	if !ok {
		return
	}

	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		s.writeScrubbedConsoleBadRequest(w, "request body must not be empty")
		return
	}

	var rawItems []json.RawMessage
	if trimmed[0] == '[' {
		if err := decodeStrictConsoleJSON(trimmed, &rawItems); err != nil {
			s.writeScrubbedConsoleBadRequest(w, "invalid batch import JSON array")
			return
		}
	} else {
		var env batchImportEnvelope
		if err := decodeStrictConsoleJSON(trimmed, &env); err != nil {
			s.writeScrubbedConsoleBadRequest(w, "invalid batch import JSON object")
			return
		}
		rawItems = env.Accounts
	}

	if len(rawItems) == 0 {
		s.writeScrubbedConsoleBadRequest(w, "accounts list must not be empty")
		return
	}

	candidates := make([]FlowBatchImportCandidate, len(rawItems))
	for i, rawItem := range rawItems {
		var payload flowAccountImportPayload
		if err := decodeStrictConsoleJSON(rawItem, &payload); err != nil {
			candidates[i] = FlowBatchImportCandidate{
				Index:    i,
				ParseErr: SanitizeMessage(err.Error()),
			}
			continue
		}
		secrets := collectConsoleSecrets(string(payload.Cookies), payload.ProxyURL)
		idHint := firstNonEmptyConsole(payload.Email, payload.ID)
		inp, err := buildImportInputFromPayload(payload)
		if err != nil {
			candidates[i] = FlowBatchImportCandidate{
				Index:    i,
				IDHint:   SanitizeMessage(idHint),
				ParseErr: scrubConsoleSecrets(err.Error(), secrets...),
			}
			continue
		}
		candidates[i] = FlowBatchImportCandidate{
			Index:  i,
			IDHint: SanitizeMessage(idHint),
			Input:  inp,
		}
	}

	report, err := svc.BatchImportAccounts(r.Context(), candidates)
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	for i := range report.Results {
		if report.Results[i].Account != nil {
			cleanAcc := sanitizeFlowAccountView(*report.Results[i].Account)
			report.Results[i].Account = &cleanAcc
		}
		if report.Results[i].Error != "" {
			report.Results[i].Error = SanitizeMessage(report.Results[i].Error)
		}
	}
	setConsoleSecurityHeaders(w)
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleExportFlowAccounts(w http.ResponseWriter, r *http.Request) {
	svc, ok := s.requireFlowConsole(w)
	if !ok {
		return
	}

	includeCreds := true
	if rawParam := strings.TrimSpace(r.URL.Query().Get("include_credentials")); rawParam != "" {
		parsed, err := strconv.ParseBool(rawParam)
		if err != nil {
			s.writeScrubbedConsoleBadRequest(w, "include_credentials must be true or false")
			return
		}
		includeCreds = parsed
	}

	bundle, err := svc.ExportAccounts(r.Context(), includeCreds)
	if err != nil {
		s.writeConsoleError(w, err)
		return
	}
	if bundle.Version <= 0 {
		bundle.Version = 1
	}
	if bundle.Provider == "" {
		bundle.Provider = "flow"
	}
	if bundle.ExportedAt.IsZero() {
		bundle.ExportedAt = s.nowUTC()
	}
	bundle.IncludeCredentials = includeCreds
	if bundle.Accounts == nil {
		bundle.Accounts = []FlowAccountExportEntry{}
	}
	if !includeCreds {
		for i := range bundle.Accounts {
			bundle.Accounts[i].Cookies = nil
			bundle.Accounts[i].ProxyURL = RedactProxyURL(bundle.Accounts[i].ProxyURL)
		}
	}

	filename := "difflo-flow-accounts.json"
	if !includeCreds {
		filename = "difflo-flow-accounts-redacted.json"
	}
	encoded, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusInternalServerError, "internal_encode_error", "failed to encode export bundle")
		return
	}

	setConsoleSecurityHeaders(w)
	w.Header().Set("Pragma", "no-cache")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename=%q`, filename))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(append(encoded, '\n'))
}

func buildImportInputFromPayload(p flowAccountImportPayload) (FlowAccountImportInput, error) {
	rawCookies, err := extractRawCookiesJSON(p.Cookies)
	if err != nil {
		return FlowAccountImportInput{}, err
	}
	if strings.TrimSpace(rawCookies) == "" {
		return FlowAccountImportInput{}, fmt.Errorf("%w: cookies are required", ErrInvalidFlowSession)
	}
	if p.ImageConcurrency < 0 {
		return FlowAccountImportInput{}, fmt.Errorf("%w: image_concurrency must be >= 0", ErrInvalidRequest)
	}
	if p.VideoConcurrency < 0 {
		return FlowAccountImportInput{}, fmt.Errorf("%w: video_concurrency must be >= 0", ErrInvalidRequest)
	}
	if p.MaxConcurrency < 0 {
		return FlowAccountImportInput{}, fmt.Errorf("%w: max_concurrency must be >= 0", ErrInvalidRequest)
	}
	proxyURL := strings.TrimSpace(p.ProxyURL)
	if proxyURL != "" {
		if ProxyContainsRedactedPlaceholder(proxyURL) {
			return FlowAccountImportInput{}, fmt.Errorf("%w: proxy_url contains redacted credentials; supply the full proxy_url", ErrInvalidRequest)
		}
		if err := ValidateConsoleProxyURL(proxyURL); err != nil {
			return FlowAccountImportInput{}, err
		}
	}
	tier, err := NormalizeFlowTier(p.Tier)
	if err != nil {
		return FlowAccountImportInput{}, err
	}
	var credits *float64
	if p.Credits != nil {
		val := *p.Credits
		if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
			return FlowAccountImportInput{}, fmt.Errorf("%w: credits must be >= 0", ErrInvalidRequest)
		}
		credits = &val
	}
	enabled := true
	if p.Enabled != nil {
		enabled = *p.Enabled
	}
	return FlowAccountImportInput{
		ID:               strings.TrimSpace(p.ID),
		RawCookies:       rawCookies,
		Alias:            strings.TrimSpace(p.Alias),
		ProxyURL:         proxyURL,
		ImageConcurrency: p.ImageConcurrency,
		VideoConcurrency: p.VideoConcurrency,
		MaxConcurrency:   p.MaxConcurrency,
		Priority:         p.Priority,
		Tier:             tier,
		Credits:          credits,
		Enabled:          enabled,
		DisabledReason:   SanitizeMessage(strings.TrimSpace(p.DisabledReason)),
	}, nil
}

func buildPatchInputFromPayload(p flowAccountPatchPayload) (FlowAccountPatchInput, error) {
	var out FlowAccountPatchInput
	if p.Alias != nil {
		clean := strings.TrimSpace(*p.Alias)
		out.Alias = &clean
	}
	out.ClearProxy = p.ClearProxy
	if !p.ClearProxy && p.ProxyURL != nil {
		cleanProxy := strings.TrimSpace(*p.ProxyURL)
		if cleanProxy != "" {
			if err := ValidateConsoleProxyURL(cleanProxy); err != nil {
				return FlowAccountPatchInput{}, err
			}
		}
		out.ProxyURL = &cleanProxy
	}
	if p.ImageConcurrency != nil {
		if *p.ImageConcurrency < 0 {
			return FlowAccountPatchInput{}, fmt.Errorf("%w: image_concurrency must be >= 0", ErrInvalidRequest)
		}
		val := *p.ImageConcurrency
		out.ImageConcurrency = &val
	}
	if p.VideoConcurrency != nil {
		if *p.VideoConcurrency < 0 {
			return FlowAccountPatchInput{}, fmt.Errorf("%w: video_concurrency must be >= 0", ErrInvalidRequest)
		}
		val := *p.VideoConcurrency
		out.VideoConcurrency = &val
	}
	if p.MaxConcurrency != nil {
		if *p.MaxConcurrency < 0 {
			return FlowAccountPatchInput{}, fmt.Errorf("%w: max_concurrency must be >= 0", ErrInvalidRequest)
		}
		val := *p.MaxConcurrency
		out.MaxConcurrency = &val
	}
	if p.Priority != nil {
		val := *p.Priority
		out.Priority = &val
	}
	if p.Tier != nil {
		norm, err := NormalizeFlowTier(*p.Tier)
		if err != nil {
			return FlowAccountPatchInput{}, err
		}
		out.Tier = &norm
	}
	out.ClearCredits = p.ClearCredits
	if !p.ClearCredits && p.Credits != nil {
		val := *p.Credits
		if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
			return FlowAccountPatchInput{}, fmt.Errorf("%w: credits must be >= 0", ErrInvalidRequest)
		}
		out.Credits = &val
	}
	if p.Enabled != nil {
		val := *p.Enabled
		out.Enabled = &val
	}
	if p.DisabledReason != nil {
		clean := SanitizeMessage(strings.TrimSpace(*p.DisabledReason))
		out.DisabledReason = &clean
	}
	if len(bytes.TrimSpace(p.Cookies)) > 0 && string(bytes.TrimSpace(p.Cookies)) != "null" {
		rawCookies, err := extractRawCookiesJSON(p.Cookies)
		if err != nil {
			return FlowAccountPatchInput{}, err
		}
		if strings.TrimSpace(rawCookies) != "" {
			out.RawCookies = &rawCookies
		}
	}
	return out, nil
}

func extractRawCookiesJSON(raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return "", nil
	}
	switch trimmed[0] {
	case '"':
		var str string
		if err := json.Unmarshal(trimmed, &str); err != nil {
			return "", fmt.Errorf("%w: invalid cookies string", ErrInvalidFlowSession)
		}
		return str, nil
	case '[', '{':
		if !json.Valid(trimmed) {
			return "", fmt.Errorf("%w: invalid cookies JSON", ErrInvalidFlowSession)
		}
		return string(trimmed), nil
	default:
		return "", fmt.Errorf("%w: cookies must be a string or JSON cookie list", ErrInvalidFlowSession)
	}
}

func parseConsoleAccountID(w http.ResponseWriter, r *http.Request) (string, bool) {
	raw := strings.TrimSpace(r.PathValue("account_id"))
	if raw != "" {
		if decoded, err := url.PathUnescape(raw); err == nil {
			raw = strings.TrimSpace(decoded)
		}
	}
	if raw == "" {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "account_id is required")
		return "", false
	}
	return raw, true
}

func (s *Server) readConsoleBody(w http.ResponseWriter, r *http.Request, limit int64) ([]byte, bool) {
	if limit <= 0 {
		limit = defaultMaxBodyBytes
	}
	if r.Body == nil {
		return nil, true
	}
	defer func() { _ = r.Body.Close() }()

	data, err := io.ReadAll(io.LimitReader(r.Body, limit+1))
	if err != nil {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "failed to read request body")
		return nil, false
	}
	if int64(len(data)) > limit {
		setConsoleSecurityHeaders(w)
		writeAPIError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum size")
		return nil, false
	}
	return data, true
}

func decodeStrictConsoleJSON(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return errors.New("invalid JSON request body")
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing content after JSON body")
	}
	return nil
}

func (s *Server) writeScrubbedConsoleBadRequest(w http.ResponseWriter, msg string, secrets ...string) {
	setConsoleSecurityHeaders(w)
	writeAPIError(w, http.StatusBadRequest, "invalid_request", scrubConsoleSecrets(msg, secrets...))
}

func (s *Server) writeConsoleError(w http.ResponseWriter, err error, secrets ...string) {
	setConsoleSecurityHeaders(w)
	cleanMsg := scrubConsoleSecrets(err.Error(), secrets...)
	switch {
	case errors.Is(err, ErrInvalidRequest):
		writeAPIError(w, http.StatusBadRequest, "invalid_request", cleanMsg)
	case errors.Is(err, ErrInvalidFlowSession):
		writeAPIError(w, http.StatusBadRequest, "invalid_session", cleanMsg)
	case errors.Is(err, ErrFlowAccountNotFound):
		writeAPIError(w, http.StatusNotFound, "account_not_found", cleanMsg)
	case errors.Is(err, ErrFlowUpstream):
		writeAPIError(w, http.StatusBadGateway, "upstream_validation_failed", cleanMsg)
	case errors.Is(err, ErrServiceUnavailable):
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", cleanMsg)
	case errors.Is(err, context.DeadlineExceeded):
		writeAPIError(w, http.StatusGatewayTimeout, "gateway_timeout", "upstream operation timed out")
	default:
		log.Printf("difflo console service error: %s", cleanMsg)
		writeAPIError(w, http.StatusInternalServerError, "internal_error", "internal server error")
	}
}
