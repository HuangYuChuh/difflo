package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// 4K PNG 转 base64 后体积常超过 16 MiB，预留 32 MiB 上限避免合法成图被截断。
const maxResponseBytes = 32 << 20

var (
	markdownImageDataURIPattern = regexp.MustCompile(`!\[[^\]]*\]\((data:image/[A-Za-z0-9.+-]+;base64,[A-Za-z0-9+/=\s]+)\)`)
	markdownImageHTTPURLPattern = regexp.MustCompile(`!\[[^\]]*\]\((https?://[^\s)]+)\)`)
)

func (a *Adapter) executeGenerateContent(
	ctx context.Context,
	acc AccountConfig,
	targetURL string,
	apiKey string,
	reqBody generateContentRequest,
) (*resolvedJobState, error) {
	var resp generateContentResponse
	if err := a.doJSON(ctx, acc, http.MethodPost, targetURL, apiKey, reqBody, &resp); err != nil {
		return nil, err
	}
	return parseGenerateContentResponse(acc, resp, a.clock(), apiKey)
}

func (a *Adapter) doJSON(
	ctx context.Context,
	acc AccountConfig,
	method string,
	targetURL string,
	apiKey string,
	reqBody any,
	out any,
) error {
	var bodyReader io.Reader
	if reqBody != nil {
		encoded, err := json.Marshal(reqBody)
		if err != nil {
			return fmt.Errorf("gemini: encode request: %s", redactWithSecrets(err.Error(), apiKey))
		}
		bodyReader = bytes.NewReader(encoded)
	}

	req, err := http.NewRequestWithContext(ctx, method, targetURL, bodyReader)
	if err != nil {
		return fmt.Errorf("gemini: build request: %s", redactWithSecrets(err.Error(), apiKey))
	}

	req.Header.Set("x-goog-api-key", apiKey)
	req.Header.Set("Accept", "application/json")
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range acc.Headers {
		cleanKey := strings.TrimSpace(k)
		if cleanKey == "" || strings.EqualFold(cleanKey, "x-goog-api-key") || strings.EqualFold(cleanKey, "authorization") {
			continue
		}
		req.Header.Set(cleanKey, v)
	}

	resp, err := a.httpClient.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return fmt.Errorf("%w: %s", ctxErr, redactWithSecrets(err.Error(), apiKey))
		}
		return classifyTransportError(err, apiKey)
	}
	defer func() { _ = resp.Body.Close() }()

	raw, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		return &APIError{
			Kind:    ErrUpstreamTransient,
			Message: "read response: " + redactWithSecrets(readErr.Error(), apiKey),
		}
	}
	if len(raw) > maxResponseBytes {
		return &APIError{
			Kind:    ErrUpstreamTransient,
			Message: fmt.Sprintf("response exceeded %d bytes", maxResponseBytes),
		}
	}

	if resp.StatusCode >= http.StatusBadRequest {
		return classifyHTTPError(resp.StatusCode, resp.Header, raw, a.clock(), apiKey)
	}

	if len(bytes.TrimSpace(raw)) == 0 {
		// 仅 GET/HEAD 等幂等请求在 2xx 空响应体时可安全重试；POST 可能已被上游受理计费。
		return &APIError{
			Kind:                 ErrUpstreamTransient,
			RejectedBeforeCommit: method == http.MethodGet || method == http.MethodHead,
			StatusCode:           resp.StatusCode,
			Message:              "upstream returned empty response body",
		}
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return &APIError{
				Kind:       ErrUpstreamTransient,
				StatusCode: resp.StatusCode,
				Message:    "decode response: " + redactWithSecrets(err.Error(), apiKey),
			}
		}
	}
	return nil
}

func classifyTransportError(err error, apiKey string) error {
	msg := redactWithSecrets(err.Error(), apiKey)
	var netErr *net.OpError
	var dnsErr *net.DNSError
	rejectedBeforeCommit := false
	if errors.As(err, &dnsErr) {
		rejectedBeforeCommit = true
	} else if errors.As(err, &netErr) && netErr.Op == "dial" {
		rejectedBeforeCommit = true
	}
	return &APIError{
		Kind:                 ErrUpstreamTransient,
		RejectedBeforeCommit: rejectedBeforeCommit,
		Message:              msg,
	}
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
		lowerCode == "resource_exhausted" ||
		strings.Contains(lowerCode, "insufficient_quota") ||
		strings.Contains(lowerCode, "insufficient_balance") ||
		strings.Contains(lowerMsg, "insufficient_quota") ||
		strings.Contains(lowerMsg, "insufficient quota") ||
		strings.Contains(lowerMsg, "quota exceeded")

	isAuthErr := statusCode == http.StatusUnauthorized ||
		statusCode == http.StatusForbidden ||
		lowerCode == "unauthenticated" ||
		lowerCode == "permission_denied" ||
		strings.Contains(lowerMsg, "api key not valid") ||
		strings.Contains(lowerMsg, "invalid api key") ||
		strings.Contains(lowerMsg, "api_key_invalid")

	isContentBlocked := strings.Contains(lowerMsg, "safety") ||
		strings.Contains(lowerMsg, "prohibited") ||
		strings.Contains(lowerMsg, "blocked") ||
		strings.Contains(lowerMsg, "moderation")

	var (
		kind                 error
		rejectedBeforeCommit bool
		retryAfter           time.Duration
	)
	switch {
	case statusCode == http.StatusTooManyRequests:
		kind = ErrRateLimited
		rejectedBeforeCommit = true
		retryAfter = parseRetryAfter(headers.Get("Retry-After"), now)
	case isQuotaErr:
		kind = ErrInsufficientQuota
		rejectedBeforeCommit = true
	case isAuthErr:
		kind = ErrUnauthorized
		rejectedBeforeCommit = true
	case statusCode == http.StatusNotFound:
		kind = ErrBadRequest
		rejectedBeforeCommit = true
	case statusCode == http.StatusBadRequest || statusCode == http.StatusUnprocessableEntity:
		if isContentBlocked {
			kind = ErrContentBlocked
		} else {
			kind = ErrBadRequest
		}
	case statusCode == http.StatusRequestTimeout || statusCode >= http.StatusInternalServerError:
		kind = ErrUpstreamTransient
		rejectedBeforeCommit = true
	default:
		kind = ErrBadRequest
	}

	return &APIError{
		Kind:                 kind,
		RejectedBeforeCommit: rejectedBeforeCommit,
		StatusCode:           statusCode,
		Code:                 redactedCode,
		Message:              redactedMsg,
		RetryAfter:           retryAfter,
	}
}

func parseGenerateContentResponse(acc AccountConfig, resp generateContentResponse, now time.Time, apiKey string) (*resolvedJobState, error) {
	if resp.Error != nil && (strings.TrimSpace(resp.Error.Message) != "" || strings.TrimSpace(resp.Error.Status) != "") {
		statusCode := extractNumericStatusCode(resp.Error.Code)
		if statusCode < http.StatusBadRequest {
			statusCode = http.StatusBadGateway
		}
		rawBody, _ := json.Marshal(googleErrorEnvelope{Error: resp.Error})
		return nil, classifyHTTPError(statusCode, nil, rawBody, now, apiKey)
	}

	urls := extractMediaURLs(resp)
	if len(urls) > 0 {
		return &resolvedJobState{
			Phase:      domain.PhaseSucceeded,
			Progress:   100,
			MediaURLs:  urls,
			CreditCost: acc.CostPerImage,
		}, nil
	}

	if reason, blocked := extractBlockReason(resp, apiKey); blocked {
		return &resolvedJobState{
			Phase:      domain.PhaseFailed,
			Progress:   100,
			ErrorCode:  "gemini_content_blocked",
			ErrorText:  reason,
			CreditCost: 0,
		}, nil
	}

	return nil, &APIError{
		Kind:                 ErrUpstreamTransient,
		RejectedBeforeCommit: true,
		Message:              "upstream response contained no image data",
	}
}

func extractMediaURLs(resp generateContentResponse) []string {
	var urls []string
	for _, cand := range resp.Candidates {
		if cand.Content == nil {
			continue
		}
		for _, part := range cand.Content.Parts {
			if inline := part.inlineData(); inline != nil {
				b64 := cleanBase64(inline.Data)
				if b64 != "" {
					mimeType := strings.TrimSpace(inline.mimeType())
					if mimeType == "" {
						mimeType = sniffBase64ImageMIME(b64)
					}
					urls = append(urls, "data:"+mimeType+";base64,"+b64)
					continue
				}
			}
			if file := part.fileData(); file != nil {
				uri := strings.TrimSpace(file.fileURI())
				if strings.HasPrefix(uri, "https://") || strings.HasPrefix(uri, "http://") {
					urls = append(urls, uri)
					continue
				}
			}
			if text := strings.TrimSpace(part.Text); text != "" {
				for _, match := range markdownImageDataURIPattern.FindAllStringSubmatch(text, -1) {
					if len(match) >= 2 {
						urls = append(urls, cleanDataURI(match[1]))
					}
				}
				for _, match := range markdownImageHTTPURLPattern.FindAllStringSubmatch(text, -1) {
					if len(match) >= 2 {
						urls = append(urls, strings.TrimSpace(match[1]))
					}
				}
			}
		}
	}
	return urls
}

func (p responsePart) inlineData() *inlineDataResp {
	if p.InlineData != nil {
		return p.InlineData
	}
	return p.InlineDataAlt
}

func (p responsePart) fileData() *fileDataResp {
	if p.FileData != nil {
		return p.FileData
	}
	return p.FileDataAlt
}

func (d inlineDataResp) mimeType() string {
	if strings.TrimSpace(d.MimeType) != "" {
		return d.MimeType
	}
	return d.MimeTypeAlt
}

func (f fileDataResp) fileURI() string {
	if strings.TrimSpace(f.FileURI) != "" {
		return f.FileURI
	}
	return f.FileURIAlt
}

func extractBlockReason(resp generateContentResponse, apiKey string) (string, bool) {
	if resp.PromptFeedback != nil {
		reason := strings.TrimSpace(resp.PromptFeedback.BlockReason)
		if reason != "" && !strings.EqualFold(reason, "BLOCK_REASON_UNSPECIFIED") {
			msg := strings.TrimSpace(resp.PromptFeedback.BlockReasonMessage)
			if msg != "" {
				return redactWithSecrets(fmt.Sprintf("prompt blocked (%s): %s", reason, msg), apiKey), true
			}
			return fmt.Sprintf("prompt blocked (%s)", reason), true
		}
	}
	for _, cand := range resp.Candidates {
		reason := strings.ToUpper(strings.TrimSpace(cand.FinishReason))
		if isBlockedFinishReason(reason) {
			msg := strings.TrimSpace(cand.FinishMessage)
			if msg != "" {
				return redactWithSecrets(fmt.Sprintf("generation blocked (%s): %s", reason, msg), apiKey), true
			}
			return fmt.Sprintf("generation blocked (%s)", reason), true
		}
	}
	return "", false
}

func isBlockedFinishReason(reason string) bool {
	switch reason {
	case "SAFETY",
		"IMAGE_SAFETY",
		"PROHIBITED_CONTENT",
		"IMAGE_PROHIBITED_CONTENT",
		"RECITATION",
		"IMAGE_RECITATION",
		"BLOCKLIST",
		"SPII":
		return true
	default:
		return false
	}
}

func extractUpstreamError(raw []byte) (string, string) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "", ""
	}
	var env googleErrorEnvelope
	if err := json.Unmarshal(trimmed, &env); err == nil && env.Error != nil {
		code := formatErrorCode(env.Error.Status, env.Error.Code)
		return code, strings.TrimSpace(env.Error.Message)
	}
	var direct googleErrorBody
	if err := json.Unmarshal(trimmed, &direct); err == nil && (direct.Message != "" || direct.Status != "") {
		return formatErrorCode(direct.Status, direct.Code), strings.TrimSpace(direct.Message)
	}
	return "", string(trimmed)
}

func formatErrorCode(status string, code any) string {
	if s := strings.TrimSpace(status); s != "" {
		return s
	}
	switch v := code.(type) {
	case string:
		return strings.TrimSpace(v)
	case float64:
		return strconv.Itoa(int(v))
	case int:
		return strconv.Itoa(v)
	default:
		return ""
	}
}

func extractNumericStatusCode(code any) int {
	switch v := code.(type) {
	case float64:
		return int(v)
	case int:
		return v
	case string:
		n, _ := strconv.Atoi(strings.TrimSpace(v))
		return n
	default:
		return 0
	}
}

func parseNormalizedV1BetaBase(baseURL string) (*url.URL, string, error) {
	base := strings.TrimSpace(baseURL)
	if base == "" {
		base = DefaultBaseURL
	}
	parsed, err := url.Parse(base)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, "", fmt.Errorf("%w: invalid base_url %q", ErrInvalidParameter, vault.Redact(base))
	}
	if parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return nil, "", fmt.Errorf("%w: base_url must not include credentials, query parameters, or fragments", ErrInvalidParameter)
	}
	if strings.Contains(parsed.Path, "..") || strings.Contains(parsed.RawPath, "..") || strings.Contains(parsed.Path, "\\") {
		return nil, "", fmt.Errorf("%w: invalid base_url path", ErrInvalidParameter)
	}

	trimmedPath := strings.TrimRight(parsed.Path, "/")
	prefix := "/v1beta"
	if strings.HasSuffix(trimmedPath, "/v1beta") || strings.HasSuffix(trimmedPath, "/v1") {
		prefix = ""
	}
	return parsed, trimmedPath + prefix, nil
}

func isValidModelIdentifier(id string) bool {
	if id == "" || id == "." || strings.Contains(id, "..") {
		return false
	}
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_', r == '.', r == '@', r == '+':
		default:
			return false
		}
	}
	return true
}

func resolveGenerateContentURL(baseURL string, model string) (string, error) {
	parsed, versionedPath, err := parseNormalizedV1BetaBase(baseURL)
	if err != nil {
		return "", err
	}

	cleanModel := strings.TrimSpace(model)
	cleanModel = strings.TrimPrefix(cleanModel, "models/")
	if !isValidModelIdentifier(cleanModel) {
		return "", fmt.Errorf("%w: invalid model %q", ErrInvalidParameter, model)
	}

	parsed.Path = versionedPath + "/models/" + url.PathEscape(cleanModel) + ":generateContent"
	parsed.RawPath = ""
	return parsed.String(), nil
}

func lookupModelMap(modelMap map[string]string, key string) string {
	if len(modelMap) == 0 || key == "" {
		return ""
	}
	if mapped, ok := modelMap[key]; ok && strings.TrimSpace(mapped) != "" {
		return strings.TrimSpace(mapped)
	}
	stripped := strings.TrimPrefix(key, "models/")
	if stripped != key {
		if mapped, ok := modelMap[stripped]; ok && strings.TrimSpace(mapped) != "" {
			return strings.TrimSpace(mapped)
		}
	}
	return ""
}

func resolveModel(caps domain.CapabilitySet, acc AccountConfig, defaultModel string, requested string) (string, error) {
	rawReq := strings.TrimSpace(requested)
	if rawReq == "" || strings.EqualFold(rawReq, "auto") {
		if rawReq != "" {
			if mappedAuto := lookupModelMap(acc.ModelMap, rawReq); mappedAuto != "" {
				return mappedAuto, nil
			}
			if mappedAuto := lookupModelMap(acc.ModelMap, "auto"); mappedAuto != "" {
				return mappedAuto, nil
			}
		}
		model := strings.TrimSpace(acc.DefaultModel)
		if model == "" {
			model = strings.TrimSpace(defaultModel)
		}
		if model == "" {
			model = DefaultModel
		}
		if mapped := lookupModelMap(acc.ModelMap, model); mapped != "" {
			model = mapped
		}
		return model, nil
	}

	model := rawReq
	if len(caps.Models) > 0 {
		stripped := strings.TrimPrefix(model, "models/")
		if !slices.Contains(caps.Models, model) && !slices.Contains(caps.Models, stripped) {
			return "", fmt.Errorf("%w: unsupported model %q", ErrInvalidParameter, model)
		}
	}
	if mapped := lookupModelMap(acc.ModelMap, model); mapped != "" {
		model = mapped
	}
	return model, nil
}

func buildRequest(
	ctx context.Context,
	caps domain.CapabilitySet,
	acc AccountConfig,
	defaultModel string,
	refLoader ReferenceLoader,
	spec domain.JobSpec,
) (string, generateContentRequest, error) {
	if !slices.Contains(caps.MediaKinds, spec.Kind) {
		return "", generateContentRequest{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidParameter, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return "", generateContentRequest{}, fmt.Errorf("%w: prompt is required", ErrInvalidParameter)
	}

	model, err := resolveModel(caps, acc, defaultModel, spec.Model)
	if err != nil {
		return "", generateContentRequest{}, err
	}

	ratio := strings.TrimSpace(spec.AspectRatio)
	if ratio != "" && len(caps.AspectRatios) > 0 && !slices.Contains(caps.AspectRatios, ratio) {
		return "", generateContentRequest{}, fmt.Errorf("%w: unsupported aspect ratio %q", ErrInvalidParameter, ratio)
	}

	res := normalizeImageSize(spec.Resolution)
	if res != "" && len(caps.Resolutions) > 0 && !slices.Contains(caps.Resolutions, res) && !slices.Contains(caps.Resolutions, strings.TrimSpace(spec.Resolution)) {
		return "", generateContentRequest{}, fmt.Errorf("%w: unsupported resolution %q", ErrInvalidParameter, spec.Resolution)
	}

	if caps.MaxReferences > 0 && len(spec.ReferenceIDs) > caps.MaxReferences {
		return "", generateContentRequest{}, fmt.Errorf(
			"%w: reference count %d exceeds max_references %d",
			ErrInvalidParameter, len(spec.ReferenceIDs), caps.MaxReferences,
		)
	}

	parts := make([]requestPart, 0, 1+len(spec.ReferenceIDs))
	parts = append(parts, requestPart{Text: prompt})

	if len(spec.ReferenceIDs) > 0 {
		if refLoader == nil {
			return "", generateContentRequest{}, ErrReferenceLoaderMissing
		}
		for _, refID := range spec.ReferenceIDs {
			asset, loadErr := refLoader(ctx, refID)
			if loadErr != nil {
				return "", generateContentRequest{}, fmt.Errorf("%w: load reference %q: %s", ErrInvalidParameter, refID, vault.Redact(loadErr.Error()))
			}
			if len(asset.Data) == 0 {
				return "", generateContentRequest{}, fmt.Errorf("%w: reference %q is empty", ErrInvalidParameter, refID)
			}
			mimeType := strings.TrimSpace(asset.ContentType)
			if mimeType == "" {
				mimeType = http.DetectContentType(asset.Data)
			}
			if !strings.HasPrefix(strings.ToLower(mimeType), "image/") {
				return "", generateContentRequest{}, fmt.Errorf("%w: reference %q must be an image (got %q)", ErrInvalidParameter, refID, mimeType)
			}
			parts = append(parts, requestPart{
				InlineData: &inlineDataPart{
					MimeType: mimeType,
					Data:     base64.StdEncoding.EncodeToString(asset.Data),
				},
			})
		}
	}

	genCfg := &generationConfig{
		ResponseModalities: []string{"IMAGE"},
	}
	if ratio != "" || res != "" {
		genCfg.ImageConfig = &imageConfig{
			AspectRatio: ratio,
			ImageSize:   res,
		}
	}

	return model, generateContentRequest{
		Contents: []contentMessage{
			{
				Role:  "user",
				Parts: parts,
			},
		},
		GenerationConfig: genCfg,
	}, nil
}

func normalizeImageSize(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	switch strings.ToUpper(trimmed) {
	case "1K", "2K", "4K", "8K":
		return strings.ToUpper(trimmed)
	}
	if tier, ok := mapPixelDimensionsToImageSize(trimmed); ok {
		return tier
	}
	return trimmed
}

func mapPixelDimensionsToImageSize(raw string) (string, bool) {
	lower := strings.ToLower(strings.TrimSpace(raw))
	wStr, hStr, found := strings.Cut(lower, "x")
	if !found || strings.Contains(hStr, "x") {
		return "", false
	}
	w, wErr := strconv.Atoi(strings.TrimSpace(wStr))
	h, hErr := strconv.Atoi(strings.TrimSpace(hStr))
	if wErr != nil || hErr != nil || w <= 0 || h <= 0 {
		return "", false
	}
	maxDim := max(w, h)
	switch {
	case maxDim >= 6144:
		return "8K", true
	case maxDim >= 3200:
		return "4K", true
	case maxDim >= 2000:
		return "2K", true
	default:
		return "1K", true
	}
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

func cleanBase64(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == ' ' || r == '\t' {
			return -1
		}
		return r
	}, trimmed)
}

func cleanDataURI(raw string) string {
	comma := strings.IndexByte(raw, ',')
	if comma < 0 {
		return strings.TrimSpace(raw)
	}
	return strings.TrimSpace(raw[:comma+1]) + cleanBase64(raw[comma+1:])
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

func redactWithSecrets(text string, secrets ...string) string {
	out := text
	for _, s := range secrets {
		if s != "" {
			out = strings.ReplaceAll(out, s, vault.RedactedPlaceholder)
		}
	}
	return vault.Redact(out)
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

func errorCodeFor(err error) string {
	switch {
	case errors.Is(err, ErrContentBlocked):
		return "gemini_content_blocked"
	case errors.Is(err, ErrRateLimited):
		return "gemini_rate_limited"
	case errors.Is(err, ErrUnauthorized):
		return "gemini_unauthorized"
	case errors.Is(err, ErrInsufficientQuota):
		return "gemini_insufficient_quota"
	case errors.Is(err, ErrBadRequest):
		return "gemini_bad_request"
	case errors.Is(err, context.DeadlineExceeded):
		return "gemini_timeout"
	default:
		return "gemini_upstream_failed"
	}
}
