package flow

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// TwoCaptchaSolver solves reCAPTCHA v3 and Enterprise tokens through 2Captcha (API v2 and legacy query API v1).
type TwoCaptchaSolver struct {
	captchaCore
	legacyV1   bool
	legacyRoot string
}

// NewTwoCaptchaSolver constructs and validates a TwoCaptchaSolver client.
func NewTwoCaptchaSolver(cfg CaptchaConfig) (*TwoCaptchaSolver, error) {
	core, err := newCaptchaCore(CaptchaProviderTwoCaptcha, DefaultTwoCaptchaBaseURL, DefaultTwoCaptchaTask, cfg)
	if err != nil {
		return nil, err
	}
	legacyV1, legacyRoot := resolveTwoCaptchaMode(core.baseURL, core.parsedBaseURL, core.taskType)
	return &TwoCaptchaSolver{
		captchaCore: core,
		legacyV1:    legacyV1,
		legacyRoot:  legacyRoot,
	}, nil
}

func resolveTwoCaptchaMode(baseURL string, parsed *url.URL, taskType string) (bool, string) {
	lowerTask := strings.ToLower(strings.TrimSpace(taskType))
	lowerPath := strings.ToLower(parsed.Path)
	host := strings.ToLower(parsed.Hostname())

	for _, suffix := range []string{"/in.php", "/res.php"} {
		if strings.HasSuffix(lowerPath, suffix) {
			root := baseURL[:len(baseURL)-len(suffix)]
			return true, strings.TrimRight(root, "/")
		}
	}
	if lowerTask == "userrecaptcha" || lowerTask == "v1" || host == "2captcha.com" || host == "rucaptcha.com" {
		return true, strings.TrimRight(baseURL, "/")
	}
	return false, baseURL
}

// ValidateConfigured checks whether the 2Captcha API key can be loaded.
func (s *TwoCaptchaSolver) ValidateConfigured() error {
	if s == nil {
		return fmt.Errorf("%w: captcha solver is not configured", ErrCaptchaFailed)
	}
	_, err := s.resolveAPIKey()
	return err
}

// Solve submits a 2Captcha task and polls until a solved reCAPTCHA token is returned.
func (s *TwoCaptchaSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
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

	if s.legacyV1 {
		return s.solveLegacyV1(ctx, httpClient, websiteURL, websiteKey, pageAction, strings.TrimSpace(req.UserAgent), apiKey)
	}
	return s.solveV2(ctx, httpClient, websiteURL, websiteKey, pageAction, strings.TrimSpace(req.UserAgent), apiKey)
}

func (s *TwoCaptchaSolver) solveV2(
	ctx context.Context,
	httpClient *http.Client,
	websiteURL, websiteKey, pageAction, userAgent, apiKey string,
) (CaptchaSolution, error) {
	if err := ctx.Err(); err != nil {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
	}

	lowerTask := strings.ToLower(s.taskType)
	task := map[string]any{
		"type":       s.taskType,
		"websiteURL": websiteURL,
		"websiteKey": websiteKey,
	}
	if strings.Contains(lowerTask, "v3") {
		task["minScore"] = 0.9
		task["pageAction"] = pageAction
	} else if pageAction != "" {
		task["pageAction"] = pageAction
	}
	if strings.EqualFold(s.taskType, DefaultTwoCaptchaTask) || strings.Contains(lowerTask, "enterprise") {
		task["isEnterprise"] = true
	}
	if userAgent != "" {
		task["userAgent"] = userAgent
	}

	createBody := map[string]any{
		"clientKey": apiKey,
		"task":      task,
	}

	var resp standardCaptchaCreateResponse
	if err := s.doJSON(ctx, httpClient, "createTask", http.MethodPost, s.baseURL+"/createTask", nil, createBody, &resp, apiKey); err != nil {
		return CaptchaSolution{}, err
	}
	if resp.ErrorID != 0 {
		return CaptchaSolution{}, formatCaptchaTaskError(s.provider, "createTask", resp.ErrorID, resp.ErrorCode, resp.ErrorDescription, apiKey)
	}
	if strings.EqualFold(strings.TrimSpace(resp.Status), "ready") {
		tok := firstNonEmptyTrimmed(resp.Solution.GRecaptchaResponse, resp.Solution.Token)
		if tok != "" {
			return CaptchaSolution{Token: tok, UserAgent: strings.TrimSpace(resp.Solution.UserAgent)}, nil
		}
	}

	taskID, _, ok := parseCaptchaTaskID(resp.TaskID)
	if !ok {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask returned empty taskId", ErrCaptchaFailed, s.provider)
	}

	return s.pollStandardTaskResult(ctx, httpClient, taskID, apiKey)
}

type twoCaptchaLegacyResponse struct {
	Status    int    `json:"status"`
	Request   string `json:"request"`
	ErrorText string `json:"error_text"`
	UserAgent string `json:"useragent"`
}

func (s *TwoCaptchaSolver) solveLegacyV1(
	ctx context.Context,
	httpClient *http.Client,
	websiteURL, websiteKey, pageAction, userAgent, apiKey string,
) (CaptchaSolution, error) {
	if err := ctx.Err(); err != nil {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
	}

	methodName := s.taskType
	if methodName == "" || strings.EqualFold(methodName, "v1") || strings.Contains(strings.ToLower(methodName), "recaptcha") {
		methodName = "userrecaptcha"
	}

	createQuery := url.Values{}
	createQuery.Set("key", apiKey)
	createQuery.Set("method", methodName)
	createQuery.Set("version", "v3")
	createQuery.Set("enterprise", "1")
	createQuery.Set("min_score", "0.9")
	createQuery.Set("googlekey", websiteKey)
	createQuery.Set("pageurl", websiteURL)
	createQuery.Set("action", pageAction)
	createQuery.Set("json", "1")
	if userAgent != "" {
		createQuery.Set("userAgent", userAgent)
	}

	createEndpoint := s.legacyRoot + "/in.php?" + createQuery.Encode()
	rawCreate, err := s.doHTTP(ctx, httpClient, "createTask", http.MethodGet, createEndpoint, nil, nil, apiKey)
	if err != nil {
		return CaptchaSolution{}, err
	}

	createStatus, taskID, errDetail, _, parseErr := parseTwoCaptchaLegacyPayload(rawCreate)
	if parseErr != nil {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask: decode response: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(parseErr, apiKey))
	}
	if createStatus != 1 {
		return CaptchaSolution{}, s.formatLegacyError("createTask", taskID, errDetail, apiKey)
	}
	if taskID == "" {
		return CaptchaSolution{}, fmt.Errorf("%w: %s createTask returned empty taskId", ErrCaptchaFailed, s.provider)
	}

	pollQuery := url.Values{}
	pollQuery.Set("key", apiKey)
	pollQuery.Set("action", "get")
	pollQuery.Set("id", taskID)
	pollQuery.Set("json", "1")
	pollEndpoint := s.legacyRoot + "/res.php?" + pollQuery.Encode()

	for attempt := 0; attempt < s.maxPollAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
		}

		rawPoll, err := s.doHTTP(ctx, httpClient, "getTaskResult", http.MethodGet, pollEndpoint, nil, nil, apiKey)
		if err != nil {
			return CaptchaSolution{}, err
		}

		status, reqField, pollErrDetail, solvedUA, parseErr := parseTwoCaptchaLegacyPayload(rawPoll)
		if parseErr != nil {
			return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: decode response: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(parseErr, apiKey))
		}
		if status == 1 {
			if reqField == "" {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult returned ready with empty token", ErrCaptchaFailed, s.provider)
			}
			return CaptchaSolution{
				Token:     reqField,
				UserAgent: solvedUA,
			}, nil
		}

		upperCode := strings.ToUpper(reqField)
		if upperCode != "CAPCHA_NOT_READY" && upperCode != "CAPTCHA_NOT_READY" {
			return CaptchaSolution{}, s.formatLegacyError("getTaskResult", reqField, pollErrDetail, apiKey)
		}

		if attempt+1 < s.maxPollAttempts {
			if err := sleepWithContext(ctx, s.pollInterval); err != nil {
				return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: %s", ErrCaptchaFailed, s.provider, redactCaptchaError(err, apiKey))
			}
		}
	}

	return CaptchaSolution{}, fmt.Errorf("%w: %s getTaskResult: polling timed out after %d attempts", ErrCaptchaFailed, s.provider, s.maxPollAttempts)
}

func (s *TwoCaptchaSolver) formatLegacyError(op, code, detail, apiKey string) error {
	cleanCode := strings.TrimSpace(redactSecrets(code, apiKey))
	cleanDetail := strings.TrimSpace(redactSecrets(detail, apiKey))
	switch {
	case cleanCode != "" && cleanDetail != "":
		return fmt.Errorf("%w: %s %s code=%s: %s", ErrCaptchaFailed, s.provider, op, cleanCode, cleanDetail)
	case cleanCode != "":
		return fmt.Errorf("%w: %s %s code=%s", ErrCaptchaFailed, s.provider, op, cleanCode)
	case cleanDetail != "":
		return fmt.Errorf("%w: %s %s: %s", ErrCaptchaFailed, s.provider, op, cleanDetail)
	default:
		return fmt.Errorf("%w: %s %s failed", ErrCaptchaFailed, s.provider, op)
	}
}

func parseTwoCaptchaLegacyPayload(raw []byte) (status int, requestField, errText, userAgent string, err error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return 0, "", "", "", fmt.Errorf("empty response body")
	}
	if strings.HasPrefix(trimmed, "{") {
		var parsed twoCaptchaLegacyResponse
		if unmarshalErr := json.Unmarshal([]byte(trimmed), &parsed); unmarshalErr != nil {
			return 0, "", "", "", unmarshalErr
		}
		return parsed.Status, strings.TrimSpace(parsed.Request), strings.TrimSpace(parsed.ErrorText), strings.TrimSpace(parsed.UserAgent), nil
	}
	if after, ok := strings.CutPrefix(trimmed, "OK|"); ok {
		return 1, strings.TrimSpace(after), "", "", nil
	}
	if strings.EqualFold(trimmed, "CAPCHA_NOT_READY") || strings.EqualFold(trimmed, "CAPTCHA_NOT_READY") || strings.HasPrefix(strings.ToUpper(trimmed), "ERROR_") {
		return 0, trimmed, "", "", nil
	}
	return 0, "", "", "", fmt.Errorf("unexpected response payload")
}
