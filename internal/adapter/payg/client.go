package payg

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const maxResponseBytes = 16 << 20 // 16 MiB

func (a *Adapter) doJSON(
	ctx context.Context,
	acc AccountConfig,
	method string,
	targetURL string,
	apiKey string,
	idempotencyKey string,
	reqBody any,
	out any,
) error {
	timeout := acc.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	reqCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var bodyReader io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("payg: encode request: %s", redactWithSecrets(err.Error(), apiKey))
		}
		bodyReader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(reqCtx, method, targetURL, bodyReader)
	if err != nil {
		return fmt.Errorf("payg: build request: %s", redactWithSecrets(err.Error(), apiKey))
	}

	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if idempotencyKey != "" {
		req.Header.Set("Idempotency-Key", idempotencyKey)
	}
	for k, v := range acc.Headers {
		if strings.TrimSpace(k) == "" {
			continue
		}
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		req.Header.Set(k, v)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		if ctxErr := reqCtx.Err(); ctxErr != nil {
			return fmt.Errorf("%w: %s", ctxErr, redactWithSecrets(err.Error(), apiKey))
		}
		return fmt.Errorf("%w: %s", ErrUpstreamTransient, redactWithSecrets(err.Error(), apiKey))
	}
	defer resp.Body.Close()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		return fmt.Errorf("%w: read response: %s", ErrUpstreamTransient, redactWithSecrets(readErr.Error(), apiKey))
	}
	if len(raw) > maxResponseBytes {
		return fmt.Errorf("%w: response exceeded %d bytes", ErrUpstreamTransient, maxResponseBytes)
	}

	if resp.StatusCode >= 400 {
		return classifyHTTPError(resp.StatusCode, resp.Header, raw, a.clock(), apiKey)
	}

	if out == nil || len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("payg: decode response: %s", redactWithSecrets(err.Error(), apiKey))
	}
	return nil
}

func classifyHTTPError(statusCode int, headers http.Header, raw []byte, now time.Time, secrets ...string) error {
	code, msg := extractUpstreamError(raw)
	redactedMsg := redactWithSecrets(msg, secrets...)
	if redactedMsg == "" {
		redactedMsg = http.StatusText(statusCode)
	}
	redactedCode := redactWithSecrets(code, secrets...)

	lowerCode := strings.ToLower(redactedCode)
	lowerMsg := strings.ToLower(redactedMsg)
	isQuotaErr := statusCode == http.StatusPaymentRequired ||
		strings.Contains(lowerCode, "insufficient_quota") ||
		strings.Contains(lowerCode, "insufficient_balance") ||
		strings.Contains(lowerMsg, "insufficient_quota") ||
		strings.Contains(lowerMsg, "insufficient quota") ||
		strings.Contains(lowerMsg, "insufficient balance")

	var kind error
	var retryAfter time.Duration
	switch {
	case isQuotaErr:
		kind = ErrInsufficientQuota
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		kind = ErrUnauthorized
	case statusCode == http.StatusNotFound:
		kind = ErrTaskNotFound
	case statusCode == http.StatusTooManyRequests:
		kind = ErrRateLimited
		retryAfter = parseRetryAfter(headers.Get("Retry-After"), now)
	case statusCode == http.StatusBadRequest || statusCode == http.StatusUnprocessableEntity:
		kind = ErrBadRequest
	case statusCode == http.StatusRequestTimeout || statusCode >= 500:
		kind = ErrUpstreamTransient
	default:
		kind = ErrBadRequest
	}

	return &APIError{
		Kind:       kind,
		StatusCode: statusCode,
		Code:       redactedCode,
		Message:    redactedMsg,
		RetryAfter: retryAfter,
	}
}

func extractUpstreamError(raw []byte) (string, string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", ""
	}
	var env openAIErrorEnvelope
	if err := json.Unmarshal(trimmed, &env); err == nil {
		if env.Error != nil {
			code := strings.TrimSpace(env.Error.Code)
			if code == "" {
				code = strings.TrimSpace(env.Error.Type)
			}
			return code, strings.TrimSpace(env.Error.Message)
		}
		if env.Code != "" || env.Msg != "" {
			return strings.TrimSpace(env.Code), strings.TrimSpace(env.Msg)
		}
	}
	return "", string(trimmed)
}

func parseRetryAfter(headerVal string, now time.Time) time.Duration {
	v := strings.TrimSpace(headerVal)
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil {
		if secs <= 0 {
			return 0
		}
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		d := t.Sub(now)
		if d > 0 {
			return d
		}
	}
	return 0
}

func redactWithSecrets(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, vault.RedactedPlaceholder)
		}
	}
	return vault.Redact(out)
}

func resolveImagesURL(acc AccountConfig) (string, error) {
	path := strings.TrimSpace(acc.ImagesPath)
	if path == "" {
		return joinBasePath(acc.BaseURL, DefaultImagesPath, "/images/generations")
	}
	return joinBasePath(acc.BaseURL, path, path)
}

func resolveTaskPollURL(acc AccountConfig, taskID string) (string, error) {
	escaped := url.PathEscape(taskID)
	tmpl := strings.TrimSpace(acc.TaskPollPath)
	if tmpl != "" {
		replaced := strings.ReplaceAll(tmpl, "{task_id}", escaped)
		if replaced == tmpl {
			replaced = strings.TrimRight(tmpl, "/") + "/" + escaped
		}
		return joinBasePath(acc.BaseURL, replaced, replaced)
	}
	imagesURL, err := resolveImagesURL(acc)
	if err != nil {
		return "", err
	}
	return strings.TrimRight(imagesURL, "/") + "/" + escaped, nil
}

func resolveQuotaURL(acc AccountConfig) (string, bool, error) {
	if u := strings.TrimSpace(acc.QuotaURL); u != "" {
		return u, true, nil
	}
	if p := strings.TrimSpace(acc.QuotaPath); p != "" {
		u, err := joinBasePath(acc.BaseURL, p, p)
		return u, err == nil, err
	}
	return "", false, nil
}

func joinBasePath(baseURL string, defaultPath string, versionedPath string) (string, error) {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		return "", fmt.Errorf("%w: base_url is required", ErrInvalidParameter)
	}
	parsed, err := url.Parse(base)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("%w: invalid base_url %q", ErrInvalidParameter, vault.Redact(base))
	}

	trimmedPath := strings.TrimRight(parsed.Path, "/")
	chosen := defaultPath
	if (strings.HasSuffix(trimmedPath, "/v1") || strings.HasSuffix(trimmedPath, "/v3")) &&
		strings.HasPrefix(defaultPath, "/v1/") {
		chosen = versionedPath
	}
	if !strings.HasPrefix(chosen, "/") {
		chosen = "/" + chosen
	}
	parsed.Path = trimmedPath + chosen
	return parsed.String(), nil
}

func extractMediaURLs(items []imageDataItem) []string {
	urls := make([]string, 0, len(items))
	for _, item := range items {
		if u := strings.TrimSpace(item.URL); u != "" {
			urls = append(urls, u)
			continue
		}
		if b64 := strings.TrimSpace(item.B64JSON); b64 != "" {
			if strings.HasPrefix(b64, "data:") {
				urls = append(urls, b64)
			} else {
				urls = append(urls, "data:"+sniffBase64ImageMIME(b64)+";base64,"+b64)
			}
		}
	}
	return urls
}

func sniffBase64ImageMIME(b64 string) string {
	switch {
	case strings.HasPrefix(b64, "/9j/"):
		return "image/jpeg"
	case strings.HasPrefix(b64, "UklGR"):
		return "image/webp"
	case strings.HasPrefix(b64, "R0lGOD"):
		return "image/gif"
	default:
		return "image/png"
	}
}

func extractQuotaBalance(resp quotaResponse) (float64, bool) {
	candidates := []*float64{
		resp.Balance,
		resp.AvailableBalance,
		resp.CashBalance,
		resp.Remaining,
		resp.TotalAvailable,
	}
	if resp.Data != nil {
		candidates = append(candidates,
			resp.Data.Balance,
			resp.Data.AvailableBalance,
			resp.Data.CashBalance,
			resp.Data.Remaining,
			resp.Data.TotalAvailable,
		)
	}
	for _, c := range candidates {
		if c != nil {
			return *c, true
		}
	}
	return 0, false
}

func mapTaskPhase(raw string) domain.JobPhase {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "succeeded", "success", "completed", "done", "finished":
		return domain.PhaseSucceeded
	case "failed", "fail", "error", "rejected":
		return domain.PhaseFailed
	case "canceled", "cancelled":
		return domain.PhaseCanceled
	case "queued", "pending", "waiting":
		return domain.PhaseQueued
	default:
		return domain.PhaseRunning
	}
}

func toUpstreamStatus(state resolvedJobState) adapter.UpstreamStatus {
	return adapter.UpstreamStatus{
		Phase:      state.Phase,
		Progress:   state.Progress,
		MediaURLs:  append([]string(nil), state.MediaURLs...),
		ErrorCode:  state.ErrorCode,
		ErrorText:  state.ErrorText,
		CreditCost: state.CreditCost,
	}
}

func buildRequestBody(caps domain.CapabilitySet, defaultModel string, defaultSize string, spec domain.JobSpec) (imageGenerationRequest, error) {
	if !slices.Contains(caps.MediaKinds, spec.Kind) {
		return imageGenerationRequest{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidParameter, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return imageGenerationRequest{}, fmt.Errorf("%w: prompt is required", ErrInvalidParameter)
	}

	model := strings.TrimSpace(spec.Model)
	if model == "" {
		model = defaultModel
	}
	if model == "" {
		return imageGenerationRequest{}, fmt.Errorf("%w: model is required", ErrInvalidParameter)
	}
	if len(caps.Models) > 0 && !slices.Contains(caps.Models, model) {
		return imageGenerationRequest{}, fmt.Errorf("%w: unsupported model %q", ErrInvalidParameter, model)
	}

	ratio := strings.TrimSpace(spec.AspectRatio)
	if ratio != "" && len(caps.AspectRatios) > 0 && !slices.Contains(caps.AspectRatios, ratio) {
		return imageGenerationRequest{}, fmt.Errorf("%w: unsupported aspect ratio %q", ErrInvalidParameter, ratio)
	}

	res := strings.TrimSpace(spec.Resolution)
	if res != "" && len(caps.Resolutions) > 0 && !slices.Contains(caps.Resolutions, res) {
		return imageGenerationRequest{}, fmt.Errorf("%w: unsupported resolution %q", ErrInvalidParameter, res)
	}

	if caps.MaxReferences >= 0 && len(spec.ReferenceIDs) > caps.MaxReferences {
		return imageGenerationRequest{}, fmt.Errorf(
			"%w: reference count %d exceeds max_references %d",
			ErrInvalidParameter, len(spec.ReferenceIDs), caps.MaxReferences,
		)
	}

	size := resolveImageSize(ratio, res, defaultSize)
	return imageGenerationRequest{
		Model:        model,
		Prompt:       prompt,
		N:            1,
		Size:         size,
		AspectRatio:  ratio,
		Resolution:   res,
		ReferenceIDs: slices.Clone(spec.ReferenceIDs),
	}, nil
}

func resolveImageSize(ratio string, resolution string, defaultSize string) string {
	if strings.Contains(resolution, "x") {
		return resolution
	}
	switch ratio {
	case "1:1":
		return "1024x1024"
	case "16:9":
		return "1792x1024"
	case "9:16":
		return "1024x1792"
	case "4:3":
		return "1152x896"
	case "3:4":
		return "896x1152"
	case "3:2":
		return "1248x832"
	case "2:3":
		return "832x1248"
	case "21:9":
		return "1536x640"
	default:
		return defaultSize
	}
}

func cloneCapabilities(c domain.CapabilitySet) domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:     slices.Clone(c.MediaKinds),
		Models:         slices.Clone(c.Models),
		AspectRatios:   slices.Clone(c.AspectRatios),
		Resolutions:    slices.Clone(c.Resolutions),
		MaxDurationSec: c.MaxDurationSec,
		MaxReferences:  c.MaxReferences,
		SupportsRelax:  c.SupportsRelax,
	}
}

func isTerminalPhase(p domain.JobPhase) bool {
	return p == domain.PhaseSucceeded || p == domain.PhaseFailed || p == domain.PhaseCanceled
}

func progressForPhase(phase domain.JobPhase) int {
	switch phase {
	case domain.PhaseSucceeded:
		return 100
	case domain.PhaseRunning:
		return 50
	case domain.PhaseQueued:
		return 10
	default:
		return 0
	}
}
