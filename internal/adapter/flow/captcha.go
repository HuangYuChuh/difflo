package flow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	CaptchaProviderYesCaptcha = "yescaptcha"
	CaptchaProviderCapSolver  = "capsolver"
	CaptchaProviderCaptchaRun = "captcha.run"
	CaptchaProviderTwoCaptcha = "2captcha"

	DefaultCaptchaProvider   = CaptchaProviderYesCaptcha
	DefaultYesCaptchaBaseURL = "https://api.yescaptcha.com"
	DefaultYesCaptchaTask    = "RecaptchaV3TaskProxylessM1S9"
	DefaultCapSolverBaseURL  = "https://api.capsolver.com"
	DefaultCapSolverTask     = "ReCaptchaV3EnterpriseTaskProxyLess"
	DefaultCaptchaRunBaseURL = "https://api.captcha.run"
	DefaultCaptchaRunTask    = "ReCaptchaV3"
	DefaultTwoCaptchaBaseURL = "https://api.2captcha.com"
	DefaultTwoCaptchaTask    = "RecaptchaV3TaskProxyless"

	DefaultRecaptchaSiteKey = "6LdsFiUsAAAAAIjVDZcuLhaHiDn5nnHVXVRQGeMV"
	ImageGenerationAction   = "IMAGE_GENERATION"

	defaultCaptchaPollDelay        = 3 * time.Second
	defaultCaptchaMaxPolls         = 40
	maxCaptchaResponseBytes        = 2 << 20
	captchaProviderFailedErrorCode = "flow_captcha_provider_failed"
)

// ErrCaptchaFailed indicates missing captcha credentials, upstream errors, or polling timeouts.
var ErrCaptchaFailed = errors.New("flow: captcha solving failed")

// ErrCaptchaProviderFailed indicates a third-party captcha solver infrastructure failure
// (zero balance, invalid/missing API key, HTTP 4xx/5xx, polling timeout, or network error),
// isolated from Google Flow account health.
var ErrCaptchaProviderFailed = fmt.Errorf("%w: captcha provider failed", adapter.ErrExternalInfraFailed)

type captchaProviderError struct {
	msg    string
	causes []error
}

func (e *captchaProviderError) Error() string {
	if e == nil {
		return ""
	}
	return e.msg
}

func (e *captchaProviderError) Unwrap() []error {
	if e == nil {
		return nil
	}
	return e.causes
}

func (e *captchaProviderError) ErrorCode() string {
	return captchaProviderFailedErrorCode
}

func captchaProviderErrorf(detailFormat string, args ...any) error {
	detail := strings.TrimSpace(fmt.Sprintf(detailFormat, args...))
	msg := ErrCaptchaFailed.Error()
	if detail != "" {
		msg += ": " + detail
	}
	return &captchaProviderError{
		msg:    msg,
		causes: []error{ErrCaptchaFailed, ErrCaptchaProviderFailed, adapter.ErrExternalInfraFailed},
	}
}

func captchaProviderCtxError(provider, op string, ctxErr error, secrets ...string) error {
	causes := []error{ErrCaptchaFailed, ErrCaptchaProviderFailed, adapter.ErrExternalInfraFailed}
	if errors.Is(ctxErr, context.Canceled) {
		causes = append(causes, context.Canceled)
	}
	if errors.Is(ctxErr, context.DeadlineExceeded) {
		causes = append(causes, context.DeadlineExceeded)
	}
	return &captchaProviderError{
		msg:    fmt.Sprintf("%s: %s %s: %s", ErrCaptchaFailed.Error(), provider, op, redactCaptchaError(ctxErr, secrets...)),
		causes: causes,
	}
}

func wrapCaptchaProviderError(err error, secrets ...string) error {
	if err == nil {
		return nil
	}
	cleanMsg := strings.TrimSpace(redactSecrets(err.Error(), secrets...))
	if cleanMsg == "" {
		cleanMsg = ErrCaptchaFailed.Error()
	} else if !strings.HasPrefix(cleanMsg, ErrCaptchaFailed.Error()) {
		cleanMsg = ErrCaptchaFailed.Error() + ": " + cleanMsg
	}
	causes := []error{ErrCaptchaFailed, ErrCaptchaProviderFailed, adapter.ErrExternalInfraFailed}
	if errors.Is(err, context.Canceled) {
		causes = append(causes, context.Canceled)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		causes = append(causes, context.DeadlineExceeded)
	}
	return &captchaProviderError{
		msg:    cleanMsg,
		causes: causes,
	}
}

// CaptchaRequest describes a single reCAPTCHA token request.
type CaptchaRequest struct {
	WebsiteURL      string
	WebsiteKey      string
	PageAction      string
	UserAgent       string
	HTTPClient      *http.Client
	AvoidProviderID string
}

// CaptchaSolution holds a solved reCAPTCHA token and optional browser User-Agent.
type CaptchaSolution struct {
	Token      string
	UserAgent  string
	ProviderID string
}

// CaptchaSolver solves reCAPTCHA challenges through a configured provider.
type CaptchaSolver interface {
	Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error)
}

// CaptchaConfigValidator checks offline during Prepare whether captcha credentials are present.
type CaptchaConfigValidator interface {
	ValidateConfigured() error
}

// CaptchaConfig configures a third-party captcha solver.
type CaptchaConfig struct {
	Provider        string
	BaseURL         string
	APIKey          string
	VaultKey        string
	Vault           vault.Vault
	TaskType        string
	HTTPClient      *http.Client
	PollInterval    time.Duration
	MaxPollAttempts int
	SlotBackoff     []time.Duration
}

// YesCaptchaConfig aliases CaptchaConfig for compatibility with existing YesCaptcha callers.
type YesCaptchaConfig = CaptchaConfig

// NormalizeCaptchaProvider normalizes supported captcha provider aliases to canonical names.
func NormalizeCaptchaProvider(raw string) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	switch trimmed {
	case "", CaptchaProviderYesCaptcha, "yes_captcha", "yes-captcha":
		return CaptchaProviderYesCaptcha, nil
	case CaptchaProviderCapSolver, "cap_solver", "cap-solver":
		return CaptchaProviderCapSolver, nil
	case CaptchaProviderCaptchaRun, "captcharun", "captcha_run", "captcha-run":
		return CaptchaProviderCaptchaRun, nil
	case CaptchaProviderTwoCaptcha, "2_captcha", "2-captcha", "twocaptcha", "two_captcha", "two-captcha":
		return CaptchaProviderTwoCaptcha, nil
	default:
		return "", captchaProviderErrorf("unsupported captcha provider %q", redactSecrets(trimmed))
	}
}

// NewCaptchaSolver constructs a CaptchaSolver for the configured provider.
func NewCaptchaSolver(cfg CaptchaConfig) (CaptchaSolver, error) {
	provider, err := NormalizeCaptchaProvider(cfg.Provider)
	if err != nil {
		return nil, err
	}
	cfg.Provider = provider
	switch provider {
	case CaptchaProviderYesCaptcha:
		return NewYesCaptchaSolver(cfg)
	case CaptchaProviderCapSolver:
		return NewCapSolver(cfg)
	case CaptchaProviderCaptchaRun:
		return NewCaptchaRunSolver(cfg)
	case CaptchaProviderTwoCaptcha:
		return NewTwoCaptchaSolver(cfg)
	default:
		return nil, captchaProviderErrorf("unsupported captcha provider %q", provider)
	}
}

type captchaCore struct {
	provider        string
	baseURL         string
	parsedBaseURL   *url.URL
	apiKey          string
	vaultKey        string
	vault           vault.Vault
	taskType        string
	httpClient      *http.Client
	pollInterval    time.Duration
	maxPollAttempts int
}

func newCaptchaCore(provider, defaultBaseURL, defaultTaskType string, cfg CaptchaConfig) (captchaCore, error) {
	rawBase := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if rawBase == "" {
		rawBase = defaultBaseURL
	}
	parsedBase, err := parseCaptchaBaseURL(rawBase)
	if err != nil {
		return captchaCore{}, captchaProviderErrorf("%s: invalid base_url", provider)
	}

	taskType := strings.TrimSpace(cfg.TaskType)
	if taskType == "" {
		taskType = defaultTaskType
	}

	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultCaptchaPollDelay
	}
	maxPolls := cfg.MaxPollAttempts
	if maxPolls <= 0 {
		maxPolls = defaultCaptchaMaxPolls
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient, err = NewHTTPClient(DefaultValidationTimeout, "", false)
		if err != nil {
			return captchaCore{}, captchaProviderErrorf("%s: init http client: %s", provider, redactSecrets(err.Error()))
		}
	}

	return captchaCore{
		provider:        provider,
		baseURL:         rawBase,
		parsedBaseURL:   parsedBase,
		apiKey:          strings.TrimSpace(cfg.APIKey),
		vaultKey:        strings.TrimSpace(cfg.VaultKey),
		vault:           cfg.Vault,
		taskType:        taskType,
		httpClient:      httpClient,
		pollInterval:    pollInterval,
		maxPollAttempts: maxPolls,
	}, nil
}

func (c *captchaCore) resolveAPIKey() (string, error) {
	if c.vaultKey != "" {
		if c.vault == nil {
			return "", captchaProviderErrorf("%s: vault is required for captcha vault_key", c.provider)
		}
		secret, err := c.vault.Get(c.vaultKey)
		if err != nil {
			return "", captchaProviderErrorf("%s: load captcha key from vault: %s", c.provider, redactSecrets(err.Error()))
		}
		key := strings.TrimSpace(secret.Expose())
		if key == "" {
			return "", captchaProviderErrorf("%s: captcha key in vault is empty", c.provider)
		}
		return key, nil
	}
	if c.apiKey == "" {
		return "", captchaProviderErrorf("%s: captcha api_key is not configured", c.provider)
	}
	return c.apiKey, nil
}

func (c *captchaCore) resolveRequest(req CaptchaRequest) (websiteURL, websiteKey, pageAction string, client *http.Client) {
	websiteURL = strings.TrimSpace(req.WebsiteURL)
	if websiteURL == "" {
		websiteURL = DefaultBaseURL + "/projects"
	}
	websiteKey = strings.TrimSpace(req.WebsiteKey)
	if websiteKey == "" {
		websiteKey = DefaultRecaptchaSiteKey
	}
	pageAction = strings.TrimSpace(req.PageAction)
	if pageAction == "" {
		pageAction = ImageGenerationAction
	}
	client = req.HTTPClient
	if client == nil {
		client = c.httpClient
	}
	return websiteURL, websiteKey, pageAction, client
}

func (c *captchaCore) doHTTP(
	ctx context.Context,
	httpClient *http.Client,
	op string,
	method string,
	endpoint string,
	headers map[string]string,
	body []byte,
	apiKey string,
) ([]byte, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, bodyReader)
	if err != nil {
		return nil, captchaProviderErrorf("%s %s: build request: %s", c.provider, op, redactCaptchaError(err, apiKey))
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}

	resp, err := noRedirectClient(httpClient).Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, captchaProviderCtxError(c.provider, op, ctxErr, apiKey)
		}
		return nil, captchaProviderErrorf("%s %s: request failed: %s", c.provider, op, redactCaptchaError(err, apiKey))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxCaptchaResponseBytes+1))
	if readErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, captchaProviderCtxError(c.provider, op, ctxErr, apiKey)
		}
		return nil, captchaProviderErrorf("%s %s: read response: %s", c.provider, op, redactCaptchaError(readErr, apiKey))
	}
	if len(raw) > maxCaptchaResponseBytes {
		return nil, captchaProviderErrorf("%s %s: response exceeded %d bytes", c.provider, op, maxCaptchaResponseBytes)
	}
	if resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode < http.StatusBadRequest {
		return nil, captchaProviderErrorf("%s %s: unexpected redirect HTTP %d", c.provider, op, resp.StatusCode)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		snippet := truncateUTF8(strings.TrimSpace(redactSecrets(string(raw), apiKey)), 256)
		if snippet == "" {
			return nil, captchaProviderErrorf("%s %s: HTTP %d", c.provider, op, resp.StatusCode)
		}
		return nil, captchaProviderErrorf("%s %s: HTTP %d: %s", c.provider, op, resp.StatusCode, snippet)
	}
	return raw, nil
}

func (c *captchaCore) doJSON(
	ctx context.Context,
	httpClient *http.Client,
	op string,
	method string,
	endpoint string,
	headers map[string]string,
	payload any,
	out any,
	apiKey string,
) error {
	var body []byte
	if payload != nil {
		var err error
		body, err = json.Marshal(payload)
		if err != nil {
			return captchaProviderErrorf("%s %s: encode request: %s", c.provider, op, redactCaptchaError(err, apiKey))
		}
	}
	raw, err := c.doHTTP(ctx, httpClient, op, method, endpoint, headers, body, apiKey)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return captchaProviderErrorf("%s %s: decode response: %s", c.provider, op, redactCaptchaError(err, apiKey))
	}
	return nil
}

func parseCaptchaTaskID(raw json.RawMessage) (any, string, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, "", false
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil {
			return nil, "", false
		}
		clean := strings.TrimSpace(s)
		if clean == "" {
			return nil, "", false
		}
		return clean, clean, true
	}
	numStr := string(trimmed)
	if !isAllDigits(numStr) || strings.TrimLeft(numStr, "0") == "" {
		return nil, "", false
	}
	return json.Number(numStr), numStr, true
}

func formatCaptchaTaskError(provider, op string, errorID int, code, desc, apiKey string) error {
	cleanCode := strings.TrimSpace(redactSecrets(code, apiKey))
	cleanDesc := strings.TrimSpace(redactSecrets(desc, apiKey))
	switch {
	case cleanCode != "" && cleanDesc != "":
		return captchaProviderErrorf("%s %s errorId=%d code=%s: %s", provider, op, errorID, cleanCode, cleanDesc)
	case cleanCode != "":
		return captchaProviderErrorf("%s %s errorId=%d code=%s", provider, op, errorID, cleanCode)
	case cleanDesc != "":
		return captchaProviderErrorf("%s %s errorId=%d: %s", provider, op, errorID, cleanDesc)
	default:
		return captchaProviderErrorf("%s %s failed (errorId=%d)", provider, op, errorID)
	}
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func redactCaptchaError(err error, secrets ...string) string {
	if err == nil {
		return ""
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) && urlErr != nil {
		cloned := *urlErr
		cloned.URL = sanitizeURLString(urlErr.URL, secrets...)
		return redactSecrets(cloned.Error(), secrets...)
	}
	return redactSecrets(err.Error(), secrets...)
}

func sanitizeURLString(rawURL string, secrets ...string) string {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return redactSecrets(rawURL, secrets...)
	}
	if parsed.User != nil {
		parsed.User = nil
	}
	if parsed.RawQuery != "" {
		q := vault.RedactValues(parsed.Query())
		var parts []string
		keys := make([]string, 0, len(q))
		for k := range q {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		for _, k := range keys {
			for _, v := range q[k] {
				if v == vault.RedactedPlaceholder {
					parts = append(parts, url.QueryEscape(k)+"="+vault.RedactedPlaceholder)
				} else {
					parts = append(parts, url.QueryEscape(k)+"="+url.QueryEscape(v))
				}
			}
		}
		parsed.RawQuery = strings.Join(parts, "&")
	}
	return redactSecrets(parsed.String(), secrets...)
}

func redactSecrets(text string, secrets ...string) string {
	if text == "" {
		return ""
	}
	var variants []string
	seen := make(map[string]struct{})
	addVariant := func(v string) {
		if v == "" {
			return
		}
		if _, ok := seen[v]; !ok {
			seen[v] = struct{}{}
			variants = append(variants, v)
		}
	}
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		addVariant(secret)
		qe := url.QueryEscape(secret)
		addVariant(qe)
		addVariant(lowercasePercentHex(qe))
		pe := url.PathEscape(secret)
		addVariant(pe)
		addVariant(lowercasePercentHex(pe))
		addVariant(html.EscapeString(secret))
		if jb, err := json.Marshal(secret); err == nil && len(jb) >= 2 {
			addVariant(string(jb[1 : len(jb)-1]))
		}
	}
	slices.SortFunc(variants, func(a, b string) int {
		return len(b) - len(a)
	})
	out := text
	for _, v := range variants {
		out = strings.ReplaceAll(out, v, vault.RedactedPlaceholder)
	}
	return vault.Redact(out)
}

func lowercasePercentHex(escaped string) string {
	if !strings.Contains(escaped, "%") {
		return escaped
	}
	b := []byte(escaped)
	for i := 0; i+2 < len(b); i++ {
		if b[i] == '%' {
			if b[i+1] >= 'A' && b[i+1] <= 'F' {
				b[i+1] += 'a' - 'A'
			}
			if b[i+2] >= 'A' && b[i+2] <= 'F' {
				b[i+2] += 'a' - 'A'
			}
		}
	}
	return string(b)
}

func parseCaptchaBaseURL(raw string) (*url.URL, error) {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return nil, ErrInvalidEndpoint
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return nil, ErrInvalidEndpoint
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
		return parsed, nil
	default:
		return nil, ErrInvalidEndpoint
	}
}

func truncateUTF8(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
