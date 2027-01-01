package flow

import (
	"context"
	"fmt"
	"net/http"
	"strings"
)

// CapSolver solves reCAPTCHA v3 and Enterprise tokens through the CapSolver JSON API.
type CapSolver struct {
	captchaCore
}

// NewCapSolver constructs and validates a CapSolver client.
func NewCapSolver(cfg CaptchaConfig) (*CapSolver, error) {
	core, err := newCaptchaCore(CaptchaProviderCapSolver, DefaultCapSolverBaseURL, DefaultCapSolverTask, cfg)
	if err != nil {
		return nil, err
	}
	return &CapSolver{captchaCore: core}, nil
}

// ValidateConfigured checks whether the CapSolver clientKey can be loaded.
func (s *CapSolver) ValidateConfigured() error {
	if s == nil {
		return fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}
	_, err := s.resolveAPIKey()
	return err
}

// Solve creates a CapSolver task via /createTask and polls /getTaskResult until ready.
func (s *CapSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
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

	if err := ctx.Err(); err != nil {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, clientKey))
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

	createBody := map[string]any{
		"clientKey": clientKey,
		"task":      task,
	}

	var resp standardCaptchaCreateResponse
	if err := s.doJSON(ctx, httpClient, "createTask", http.MethodPost, s.baseURL+"/createTask", nil, createBody, &resp, clientKey); err != nil {
		return CaptchaSolution{}, err
	}
	if resp.ErrorID != 0 {
		return CaptchaSolution{}, formatCaptchaTaskError(s.provider, "createTask", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, clientKey)
	}

	if strings.EqualFold(strings.TrimSpace(resp.Status), "ready") {
		tok := strings.TrimSpace(resp.Solution.GRecaptchaResponse)
		if tok == "" {
			tok = strings.TrimSpace(resp.Solution.Token)
		}
		if tok != "" {
			return CaptchaSolution{
				Token:     tok,
				UserAgent: strings.TrimSpace(resp.Solution.UserAgent),
			}, nil
		}
	}

	taskID, _, ok := parseCaptchaTaskID(resp.TaskID)
	if !ok {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask returned empty taskId", ErrCaptchaFailed, s.provider)
	}

	return s.pollStandardTaskResult(ctx, httpClient, taskID, clientKey)
}
