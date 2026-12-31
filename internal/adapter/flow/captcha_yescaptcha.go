package flow

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
)

const yesCaptchaSoftID = "33424"

var defaultYesCaptchaSlotBackoff = []time.Duration{
	3 * time.Second,
	5 * time.Second,
	8 * time.Second,
	13 * time.Second,
	20 * time.Second,
}

// YesCaptchaSolver solves reCAPTCHA v3 tokens through the YesCaptcha JSON API.
type YesCaptchaSolver struct {
	captchaCore
	slotBackoff []time.Duration
}

// NewYesCaptchaSolver constructs and validates a YesCaptchaSolver.
func NewYesCaptchaSolver(cfg YesCaptchaConfig) (*YesCaptchaSolver, error) {
	if provider, err := NormalizeCaptchaProvider(cfg.Provider); err != nil {
		return nil, err
	} else if provider != CaptchaProviderYesCaptcha {
		return nil, fmt.Errorf("%w: NewYesCaptchaSolver requires provider %q, got %q", ErrCaptchaFailed, CaptchaProviderYesCaptcha, provider)
	}

	core, err := newCaptchaCore(CaptchaProviderYesCaptcha, DefaultYesCaptchaBaseURL, DefaultYesCaptchaTask, cfg)
	if err != nil {
		return nil, err
	}
	backoff := slices.Clone(cfg.SlotBackoff)
	if len(backoff) == 0 {
		backoff = slices.Clone(defaultYesCaptchaSlotBackoff)
	}
	return &YesCaptchaSolver{
		captchaCore: core,
		slotBackoff: backoff,
	}, nil
}

// ValidateConfigured checks whether the YesCaptcha clientKey can be loaded.
func (s *YesCaptchaSolver) ValidateConfigured() error {
	if s == nil {
		return fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}
	_, err := s.resolveAPIKey()
	return err
}

type standardCaptchaCreateResponse struct {
	ErrorID          int             `json:"errorId"`
	ErrorCode        string          `json:"errorCode"`
	ErrorDescription string          `json:"errorDescription"`
	Status           string          `json:"status"`
	TaskID           json.RawMessage `json:"taskId"`
	Solution         struct {
		GRecaptchaResponse string `json:"gRecaptchaResponse"`
		Token              string `json:"token"`
		UserAgent          string `json:"userAgent"`
	} `json:"solution"`
}

type standardCaptchaResultResponse struct {
	ErrorID          int    `json:"errorId"`
	ErrorCode        string `json:"errorCode"`
	ErrorDescription string `json:"errorDescription"`
	Status           string `json:"status"`
	Solution         struct {
		GRecaptchaResponse string `json:"gRecaptchaResponse"`
		Token              string `json:"token"`
		UserAgent          string `json:"userAgent"`
	} `json:"solution"`
}

// Solve creates a YesCaptcha task (with slot backoff) and polls until a token is ready.
func (s *YesCaptchaSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return CaptchaSolution{}, fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}

	clientKey, err := s.resolveAPIKey()
	if err != nil {
		return CaptchaSolution{}, err
	}
	websiteURL, websiteKey, pageAction, httpClient := s.resolveRequest(req)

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

	taskID, err := s.createTaskWithBackoff(ctx, httpClient, createBody, clientKey)
	if err != nil {
		return CaptchaSolution{}, err
	}
	return s.pollStandardTaskResult(ctx, httpClient, taskID, clientKey)
}

func (s *YesCaptchaSolver) createTaskWithBackoff(ctx context.Context, httpClient *http.Client, body map[string]any, clientKey string) (any, error) {
	createURL := s.baseURL + "/createTask"
	maxAttempts := len(s.slotBackoff) + 1

	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, clientKey))
		}

		var resp standardCaptchaCreateResponse
		if err := s.doJSON(ctx, httpClient, "createTask", http.MethodPost, createURL, nil, body, &resp, clientKey); err != nil {
			return nil, err
		}

		if resp.ErrorID != 0 {
			if isYesCaptchaNoSlotError(resp.ErrorCode) && attempt < len(s.slotBackoff) {
				if err := sleepWithContext(ctx, s.slotBackoff[attempt]); err != nil {
					return nil, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, clientKey))
				}
				continue
			}
			return nil, formatCaptchaTaskError(s.provider, "createTask", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		}

		taskID, _, ok := parseCaptchaTaskID(resp.TaskID)
		if !ok {
			return nil, fmt.Errorf("%w: %s createTask returned empty taskId", ErrCaptchaFailed, s.provider)
		}
		return taskID, nil
	}

	return nil, fmt.Errorf("%w: %s createTask exhausted slot retries", ErrCaptchaFailed, s.provider)
}

func (c *captchaCore) pollStandardTaskResult(ctx context.Context, httpClient *http.Client, taskID any, clientKey string) (CaptchaSolution, error) {
	resultURL := c.baseURL + "/getTaskResult"
	body := map[string]any{
		"clientKey": clientKey,
		"taskId":    taskID,
	}

	for attempt := 0; attempt < c.maxPollAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, c.provider, redactCaptchaError(err, clientKey))
		}

		var resp standardCaptchaResultResponse
		if err := c.doJSON(ctx, httpClient, "getTaskResult", http.MethodPost, resultURL, nil, body, &resp, clientKey); err != nil {
			return CaptchaSolution{}, err
		}

		if resp.ErrorID != 0 {
			return CaptchaSolution{}, formatCaptchaTaskError(c.provider, "getTaskResult", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		}

		status := strings.ToLower(strings.TrimSpace(resp.Status))
		switch status {
		case "ready":
			token := strings.TrimSpace(resp.Solution.GRecaptchaResponse)
			if token == "" {
				token = strings.TrimSpace(resp.Solution.Token)
			}
			if token == "" {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult returned ready with empty token", ErrCaptchaFailed, c.provider)
			}
			return CaptchaSolution{
				Token:     token,
				UserAgent: strings.TrimSpace(resp.Solution.UserAgent),
			}, nil
		case "failed", "failure", "error":
			return CaptchaSolution{}, formatCaptchaTaskError(c.provider, "getTaskResult", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
		case "processing", "idle", "pending", "":
		default:
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult returned unexpected status %q", ErrCaptchaFailed, c.provider, redactSecrets(status, clientKey))
		}

		if attempt+1 < c.maxPollAttempts {
			if err := sleepWithContext(ctx, c.pollInterval); err != nil {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, c.provider, redactCaptchaError(err, clientKey))
			}
		}
	}

	return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: polling timed out after %d attempts", ErrCaptchaFailed, c.provider, c.maxPollAttempts)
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
