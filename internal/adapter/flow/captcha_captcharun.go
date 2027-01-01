package flow

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// CaptchaRunSolver solves reCAPTCHA tokens through the Captcha.run v2 tasks API.
type CaptchaRunSolver struct {
	captchaCore
}

// NewCaptchaRunSolver constructs and validates a CaptchaRunSolver client.
func NewCaptchaRunSolver(cfg CaptchaConfig) (*CaptchaRunSolver, error) {
	core, err := newCaptchaCore(CaptchaProviderCaptchaRun, DefaultCaptchaRunBaseURL, DefaultCaptchaRunTask, cfg)
	if err != nil {
		return nil, err
	}
	return &CaptchaRunSolver{captchaCore: core}, nil
}

// ValidateConfigured checks whether the Captcha.run API key can be loaded.
func (s *CaptchaRunSolver) ValidateConfigured() error {
	if s == nil {
		return fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}
	_, err := s.resolveAPIKey()
	return err
}

type captchaRunSolutionPayload struct {
	GRecaptchaResponse string `json:"gRecaptchaResponse"`
	Token              string `json:"token"`
	UserAgent          string `json:"userAgent"`
}

type captchaRunEnvelope struct {
	TaskID           json.RawMessage           `json:"taskId"`
	ID               json.RawMessage           `json:"id"`
	Status           string                    `json:"status"`
	Success          *bool                     `json:"success"`
	ErrorID          int                       `json:"errorId"`
	ErrorCode        string                    `json:"errorCode"`
	ErrorDescription string                    `json:"errorDescription"`
	Message          string                    `json:"message"`
	Error            json.RawMessage           `json:"error"`
	Response         captchaRunSolutionPayload `json:"response"`
	Solution         captchaRunSolutionPayload `json:"solution"`
	Result           captchaRunSolutionPayload `json:"result"`
	GRecaptcha       string                    `json:"gRecaptchaResponse"`
	Token            string                    `json:"token"`
	UserAgent        string                    `json:"userAgent"`
	Data             struct {
		TaskID json.RawMessage `json:"taskId"`
		ID     json.RawMessage `json:"id"`
	} `json:"data"`
}

// Solve submits a task to POST /v2/tasks and polls GET /v2/tasks/{taskId} until completion.
func (s *CaptchaRunSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if s == nil {
		return CaptchaSolution{}, fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}

	apiKey, err := s.resolveAPIKey()
	if err != nil {
		return CaptchaSolution{}, err
	}
	websiteURL, websiteKey, pageAction, httpClient := s.resolveRequest(req)

	if err := ctx.Err(); err != nil {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
	}

	headers := map[string]string{
		"Authorization": "Bearer " + apiKey,
	}
	createPayload := map[string]any{
		"captchaType": s.taskType,
		"siteKey":     websiteKey,
		"siteReferer": websiteURL,
		"siteAction":  pageAction,
	}
	if ua := strings.TrimSpace(req.UserAgent); ua != "" {
		createPayload["userAgent"] = ua
	}

	var createResp captchaRunEnvelope
	if err := s.doJSON(ctx, httpClient, "createTask", http.MethodPost, s.baseURL+"/v2/tasks", headers, createPayload, &createResp, apiKey); err != nil {
		return CaptchaSolution{}, err
	}
	if err := s.checkEnvelopeError("createTask", createResp, apiKey); err != nil {
		return CaptchaSolution{}, err
	}
	switch strings.ToLower(strings.TrimSpace(createResp.Status)) {
	case "success", "ready", "completed":
		if tok, ua := extractCaptchaRunSolution(createResp); tok != "" {
			return CaptchaSolution{Token: tok, UserAgent: ua}, nil
		}
	}

	taskID := extractCaptchaRunTaskID(createResp)
	if taskID == "" {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask returned empty taskId", ErrCaptchaFailed, s.provider)
	}

	pollURL := s.baseURL + "/v2/tasks/" + url.PathEscape(taskID)
	for attempt := 0; attempt < s.maxPollAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
		}

		var pollResp captchaRunEnvelope
		if err := s.doJSON(ctx, httpClient, "getTaskResult", http.MethodGet, pollURL, headers, nil, &pollResp, apiKey); err != nil {
			return CaptchaSolution{}, err
		}

		status := strings.ToLower(strings.TrimSpace(pollResp.Status))
		switch status {
		case "success", "ready", "completed":
			if err := s.checkEnvelopeError("getTaskResult", pollResp, apiKey); err != nil {
				return CaptchaSolution{}, err
			}
			tok, ua := extractCaptchaRunSolution(pollResp)
			if tok == "" {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult returned %s with empty token", ErrCaptchaFailed, s.provider, status)
			}
			return CaptchaSolution{Token: tok, UserAgent: ua}, nil
		case "fail", "failed", "failure", "error", "cancelled", "canceled", "timeout":
			return CaptchaSolution{}, s.formatEnvelopeFailure("getTaskResult", status, pollResp, apiKey)
		case "working", "processing", "pending", "queued", "running", "idle", "":
			if err := s.checkEnvelopeError("getTaskResult", pollResp, apiKey); err != nil {
				return CaptchaSolution{}, err
			}
		default:
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult returned unexpected status %q", ErrCaptchaFailed, s.provider, redactSecrets(status, apiKey))
		}

		if attempt+1 < s.maxPollAttempts {
			if err := sleepWithContext(ctx, s.pollInterval); err != nil {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
			}
		}
	}

	return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: polling timed out after %d attempts", ErrCaptchaFailed, s.provider, s.maxPollAttempts)
}

func (s *CaptchaRunSolver) checkEnvelopeError(op string, env captchaRunEnvelope, apiKey string) error {
	if env.ErrorID != 0 || strings.TrimSpace(env.ErrorCode) != "" {
		desc := firstNonEmptyTrimmed(env.ErrorDescription, parseRawErrorText(env.Error), env.Message)
		return formatCaptchaTaskError(s.provider, op, env.ErrorID, env.ErrorCode, desc, apiKey)
	}
	if errText := parseRawErrorText(env.Error); errText != "" {
		return fmt.Errorf("%w: %s %s: %s", ErrCaptchaFailed, s.provider, op, redactSecrets(errText, apiKey))
	}
	if env.Success != nil && !*env.Success {
		msg := firstNonEmptyTrimmed(env.ErrorDescription, env.Message, "request rejected")
		return fmt.Errorf("%w: %s %s: %s", ErrCaptchaFailed, s.provider, op, redactSecrets(msg, apiKey))
	}
	status := strings.ToLower(strings.TrimSpace(env.Status))
	switch status {
	case "fail", "failed", "failure", "error", "cancelled", "canceled", "timeout":
		return s.formatEnvelopeFailure(op, status, env, apiKey)
	}
	return nil
}

func (s *CaptchaRunSolver) formatEnvelopeFailure(op, status string, env captchaRunEnvelope, apiKey string) error {
	detail := firstNonEmptyTrimmed(env.ErrorCode, env.ErrorDescription, parseRawErrorText(env.Error), env.Message)
	if detail != "" {
		return fmt.Errorf("%w: %s %s status=%s: %s", ErrCaptchaFailed, s.provider, op, redactSecrets(status, apiKey), redactSecrets(detail, apiKey))
	}
	return fmt.Errorf("%w: %s %s failed (status=%s)", ErrCaptchaFailed, s.provider, op, redactSecrets(status, apiKey))
}

func extractCaptchaRunTaskID(env captchaRunEnvelope) string {
	for _, candidate := range []json.RawMessage{env.TaskID, env.ID, env.Data.TaskID, env.Data.ID} {
		if _, idStr, ok := parseCaptchaTaskID(candidate); ok {
			return idStr
		}
	}
	return ""
}

func extractCaptchaRunSolution(env captchaRunEnvelope) (token, userAgent string) {
	token = firstNonEmptyTrimmed(
		env.Response.GRecaptchaResponse,
		env.Response.Token,
		env.Solution.GRecaptchaResponse,
		env.Solution.Token,
		env.Result.GRecaptchaResponse,
		env.Result.Token,
		env.GRecaptcha,
		env.Token,
	)
	userAgent = firstNonEmptyTrimmed(
		env.Response.UserAgent,
		env.Solution.UserAgent,
		env.Result.UserAgent,
		env.UserAgent,
	)
	return token, userAgent
}

func parseRawErrorText(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || bytes.Equal(trimmed, []byte("false")) || bytes.Equal(trimmed, []byte(`""`)) {
		return ""
	}
	if trimmed[0] == '"' {
		var s string
		if json.Unmarshal(trimmed, &s) == nil {
			return strings.TrimSpace(s)
		}
	}
	var obj map[string]any
	if json.Unmarshal(trimmed, &obj) == nil {
		var parts []string
		for _, k := range []string{"code", "errorCode", "message", "description", "detail"} {
			if v, ok := obj[k]; ok && v != nil {
				s := strings.TrimSpace(fmt.Sprint(v))
				if s != "" {
					parts = append(parts, s)
				}
			}
		}
		if len(parts) > 0 {
			return strings.Join(parts, ": ")
		}
	}
	return string(trimmed)
}

func firstNonEmptyTrimmed(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
