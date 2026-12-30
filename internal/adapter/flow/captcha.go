package flow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	DefaultCaptchaProvider   = "yescaptcha"
	DefaultYesCaptchaBaseURL = "https://api.yescaptcha.com"
	DefaultYesCaptchaTask    = "RecaptchaV3TaskProxylessM1S9"
	DefaultRecaptchaSiteKey  = "6LdsFiUsAAAAAIjVDZcuLhaHiDn5nnHVXVRQGeMV"
	ImageGenerationAction    = "IMAGE_GENERATION"

	yesCaptchaSoftID        = "33424"
	defaultCaptchaPollDelay = 3 * time.Second
	defaultCaptchaMaxPolls  = 40
	maxCaptchaResponseBytes = 2 << 20
)

var (
	// ErrCaptchaFailed 表示第三方 reCAPTCHA 打码配置缺失、请求失败或轮询超时。
	ErrCaptchaFailed = errors.New("flow: captcha solving failed")

	defaultYesCaptchaSlotBackoff = []time.Duration{
		3 * time.Second,
		5 * time.Second,
		8 * time.Second,
		13 * time.Second,
		20 * time.Second,
	}
)

// CaptchaRequest 描述一次 reCAPTCHA v3 令牌求解请求。
type CaptchaRequest struct {
	WebsiteURL string
	WebsiteKey string
	PageAction string
	UserAgent  string
	HTTPClient *http.Client
}

// CaptchaSolution 保存打码服务返回的 reCAPTCHA 令牌与可选浏览器 UA。
type CaptchaSolution struct {
	Token     string
	UserAgent string
}

// CaptchaSolver 定义可替换的第三方打码求解接口。
type CaptchaSolver interface {
	Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error)
}

// CaptchaConfigValidator 允许适配器在 Prepare 阶段无网络验证打码凭据是否齐备。
type CaptchaConfigValidator interface {
	ValidateConfigured() error
}

// YesCaptchaConfig 配置 YesCaptcha 打码客户端参数。
type YesCaptchaConfig struct {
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

// YesCaptchaSolver 实现基于 YesCaptcha API 的 reCAPTCHA v3 求解器。
type YesCaptchaSolver struct {
	baseURL         string
	apiKey          string
	vaultKey        string
	vault           vault.Vault
	taskType        string
	httpClient      *http.Client
	pollInterval    time.Duration
	maxPollAttempts int
	slotBackoff     []time.Duration
}

// NewYesCaptchaSolver 构造并校验 YesCaptcha 求解器。
func NewYesCaptchaSolver(cfg YesCaptchaConfig) (*YesCaptchaSolver, error) {
	rawBase := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if rawBase == "" {
		rawBase = DefaultYesCaptchaBaseURL
	}
	if _, err := parseEndpointURL(rawBase); err != nil {
		return nil, fmt.Errorf("%w: invalid yescaptcha base_url", ErrCaptchaFailed)
	}

	taskType := strings.TrimSpace(cfg.TaskType)
	if taskType == "" {
		taskType = DefaultYesCaptchaTask
	}

	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = defaultCaptchaPollDelay
	}
	maxPolls := cfg.MaxPollAttempts
	if maxPolls <= 0 {
		maxPolls = defaultCaptchaMaxPolls
	}
	backoff := slices.Clone(cfg.SlotBackoff)
	if len(backoff) == 0 {
		backoff = slices.Clone(defaultYesCaptchaSlotBackoff)
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		var err error
		httpClient, err = NewHTTPClient(DefaultValidationTimeout, "", false)
		if err != nil {
			return nil, fmt.Errorf("%w: init http client: %s", ErrCaptchaFailed, redactSecrets(err.Error()))
		}
	}

	return &YesCaptchaSolver{
		baseURL:         rawBase,
		apiKey:          strings.TrimSpace(cfg.APIKey),
		vaultKey:        strings.TrimSpace(cfg.VaultKey),
		vault:           cfg.Vault,
		taskType:        taskType,
		httpClient:      httpClient,
		pollInterval:    pollInterval,
		maxPollAttempts: maxPolls,
		slotBackoff:     backoff,
	}, nil
}

// ValidateConfigured 校验 YesCaptcha clientKey 是否可从 Vault 或配置中读取。
func (s *YesCaptchaSolver) ValidateConfigured() error {
	if s == nil {
		return fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}
	_, err := s.resolveClientKey()
	return err
}

func (s *YesCaptchaSolver) resolveClientKey() (string, error) {
	if s.vaultKey != "" {
		if s.vault == nil {
			return "", fmt.Errorf("%w: vault is required for captcha vault_key", ErrCaptchaFailed)
		}
		secret, err := s.vault.Get(s.vaultKey)
		if err != nil {
			return "", fmt.Errorf("%w: load captcha key from vault: %s", ErrCaptchaFailed, redactSecrets(err.Error()))
		}
		key := strings.TrimSpace(secret.Expose())
		if key == "" {
			return "", fmt.Errorf("%w: captcha key in vault is empty", ErrCaptchaFailed)
		}
		return key, nil
	}
	if s.apiKey == "" {
		return "", fmt.Errorf("%w: captcha api_key is not configured", ErrCaptchaFailed)
	}
	return s.apiKey, nil
}

type yesCaptchaCreateResponse struct {
	ErrorID          int             `json:"errorId"`
	ErrorCode        string          `json:"errorCode"`
	ErrorDescription string          `json:"errorDescription"`
	TaskID           json.RawMessage `json:"taskId"`
}

type yesCaptchaResultResponse struct {
	ErrorID          int    `json:"errorId"`
	ErrorCode        string `json:"errorCode"`
	ErrorDescription string `json:"errorDescription"`
	Status           string `json:"status"`
	Solution         struct {
		GRecaptchaResponse string `json:"gRecaptchaResponse"`
		UserAgent          string `json:"userAgent"`
	} `json:"solution"`
}

// Solve 提交 YesCaptcha 打码任务并轮询直到返回可用的 reCAPTCHA 令牌。
func (s *YesCaptchaSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return CaptchaSolution{}, fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}

	clientKey, err := s.resolveClientKey()
	if err != nil {
		return CaptchaSolution{}, err
	}

	websiteURL := strings.TrimSpace(req.WebsiteURL)
	if websiteURL == "" {
		websiteURL = DefaultBaseURL + "/projects"
	}
	websiteKey := strings.TrimSpace(req.WebsiteKey)
	if websiteKey == "" {
		websiteKey = DefaultRecaptchaSiteKey
	}
	pageAction := strings.TrimSpace(req.PageAction)
	if pageAction == "" {
		pageAction = ImageGenerationAction
	}

	task := map[string]any{
		"type":       s.taskType,
		"websiteURL": websiteURL,
		"websiteKey": websiteKey,
		"pageAction": pageAction,
	}
	if ua := strings.TrimSpace(req.UserAgent); ua != "" {
		task["userAgent"] = ua
	}
	if minScore, ok := yesCaptchaMinScore(s.taskType); ok {
		task["minScore"] = minScore
	}

	createBody := map[string]any{
		"clientKey": clientKey,
		"softID":    yesCaptchaSoftID,
		"task":      task,
	}

	httpClient := req.HTTPClient
	if httpClient == nil {
		httpClient = s.httpClient
	}

	taskID, err := s.createTaskWithBackoff(ctx, httpClient, createBody, clientKey)
	if err != nil {
		return CaptchaSolution{}, err
	}

	return s.pollTaskResult(ctx, httpClient, taskID, clientKey)
}

func (s *YesCaptchaSolver) createTaskWithBackoff(ctx context.Context, httpClient *http.Client, body map[string]any, clientKey string) (any, error) {
	createURL := s.baseURL + "/createTask"
	maxAttempts := len(s.slotBackoff) + 1

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%w: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
		}

		var resp yesCaptchaCreateResponse
		if err := s.postJSON(ctx, httpClient, createURL, body, &resp, clientKey); err != nil {
			return nil, err
		}

		if resp.ErrorID != 0 {
			if isYesCaptchaNoSlotError(resp.ErrorCode) && attempt < len(s.slotBackoff) {
				if err := sleepWithContext(ctx, s.slotBackoff[attempt]); err != nil {
					return nil, fmt.Errorf("%w: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
				}
				continue
			}
			return nil, formatYesCaptchaError("createTask", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		}

		taskID, ok := parseYesCaptchaTaskID(resp.TaskID)
		if !ok {
			return nil, fmt.Errorf("%w: createTask returned empty taskId", ErrCaptchaFailed)
		}
		return taskID, nil
	}

	return nil, fmt.Errorf("%w: createTask exhausted slot retries", ErrCaptchaFailed)
}

func (s *YesCaptchaSolver) pollTaskResult(ctx context.Context, httpClient *http.Client, taskID any, clientKey string) (CaptchaSolution, error) {
	resultURL := s.baseURL + "/getTaskResult"
	body := map[string]any{
		"clientKey": clientKey,
		"taskId":    taskID,
	}

	for attempt := 0; attempt < s.maxPollAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CaptchaSolution{}, fmt.Errorf("%w: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
		}

		var resp yesCaptchaResultResponse
		if err := s.postJSON(ctx, httpClient, resultURL, body, &resp, clientKey); err != nil {
			return CaptchaSolution{}, err
		}

		if resp.ErrorID != 0 {
			return CaptchaSolution{}, formatYesCaptchaError("getTaskResult", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		}

		switch strings.ToLower(strings.TrimSpace(resp.Status)) {
		case "ready":
			token := strings.TrimSpace(resp.Solution.GRecaptchaResponse)
			if token == "" {
				return CaptchaSolution{}, fmt.Errorf("%w: getTaskResult returned ready with empty token", ErrCaptchaFailed)
			}
			return CaptchaSolution{
				Token:     token,
				UserAgent: strings.TrimSpace(resp.Solution.UserAgent),
			}, nil
		case "failed", "error":
			return CaptchaSolution{}, formatYesCaptchaError("getTaskResult", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		}

		if attempt+1 < s.maxPollAttempts {
			if err := sleepWithContext(ctx, s.pollInterval); err != nil {
				return CaptchaSolution{}, fmt.Errorf("%w: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
			}
		}
	}

	return CaptchaSolution{}, fmt.Errorf("%w: polling timed out after %d attempts", ErrCaptchaFailed, s.maxPollAttempts)
}

func (s *YesCaptchaSolver) postJSON(ctx context.Context, httpClient *http.Client, endpoint string, payload any, out any, clientKey string) error {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("%w: encode request: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encoded))
	if err != nil {
		return fmt.Errorf("%w: build request: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("%w: request failed: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxCaptchaResponseBytes+1))
	if readErr != nil {
		return fmt.Errorf("%w: read response: %s", ErrCaptchaFailed, redactSecrets(readErr.Error(), clientKey))
	}
	if len(raw) > maxCaptchaResponseBytes {
		return fmt.Errorf("%w: response exceeded %d bytes", ErrCaptchaFailed, maxCaptchaResponseBytes)
	}
	if resp.StatusCode >= http.StatusBadRequest {
		snippet := strings.TrimSpace(redactSecrets(string(raw), clientKey))
		if len(snippet) > 256 {
			snippet = snippet[:256]
		}
		if snippet == "" {
			return fmt.Errorf("%w: HTTP %d", ErrCaptchaFailed, resp.StatusCode)
		}
		return fmt.Errorf("%w: HTTP %d: %s", ErrCaptchaFailed, resp.StatusCode, snippet)
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("%w: decode response: %s", ErrCaptchaFailed, redactSecrets(err.Error(), clientKey))
	}
	return nil
}

func yesCaptchaMinScore(taskType string) (float64, bool) {
	upper := strings.ToUpper(strings.TrimSpace(taskType))
	switch {
	case strings.HasSuffix(upper, "M1S9"):
		return 0.9, true
	case strings.HasSuffix(upper, "M1S7"):
		return 0.7, true
	default:
		return 0, false
	}
}

func isYesCaptchaNoSlotError(code string) bool {
	upper := strings.ToUpper(strings.TrimSpace(code))
	return upper == "ERROR_NO_SLOT_AVAILABLE" || upper == "ERROR_NO_SLOT_AVAILABLE_BLOCK"
}

func parseYesCaptchaTaskID(raw json.RawMessage) (any, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, false
	}
	if trimmed[0] == '"' {
		var s string
		if err := json.Unmarshal(trimmed, &s); err != nil || strings.TrimSpace(s) == "" {
			return nil, false
		}
		return strings.TrimSpace(s), true
	}
	var num json.Number
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&num); err != nil || strings.TrimSpace(num.String()) == "" {
		return nil, false
	}
	return num, true
}

func formatYesCaptchaError(op string, errorID int, code, desc, clientKey string) error {
	cleanCode := strings.TrimSpace(redactSecrets(code, clientKey))
	cleanDesc := strings.TrimSpace(redactSecrets(desc, clientKey))
	switch {
	case cleanCode != "" && cleanDesc != "":
		return fmt.Errorf("%w: %s errorId=%d code=%s: %s", ErrCaptchaFailed, op, errorID, cleanCode, cleanDesc)
	case cleanCode != "":
		return fmt.Errorf("%w: %s errorId=%d code=%s", ErrCaptchaFailed, op, errorID, cleanCode)
	case cleanDesc != "":
		return fmt.Errorf("%w: %s errorId=%d: %s", ErrCaptchaFailed, op, errorID, cleanDesc)
	default:
		return fmt.Errorf("%w: %s failed (errorId=%d)", ErrCaptchaFailed, op, errorID)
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

func redactSecrets(text string, secrets ...string) string {
	out := text
	for _, secret := range secrets {
		if secret != "" {
			out = strings.ReplaceAll(out, secret, vault.RedactedPlaceholder)
		}
	}
	return vault.Redact(out)
}
