package flow

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

// APIError 表示经过分类与脱敏的 Flow 上游错误。
type APIError struct {
	Kind       error
	Cause      error
	StatusCode int
	Code       string
	Message    string
	Sent       bool
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	base := "flow: upstream error"
	if e.Kind != nil {
		base = e.Kind.Error()
	}
	switch {
	case e.StatusCode > 0 && e.Code != "":
		return fmt.Sprintf("%s (status=%d code=%s): %s", base, e.StatusCode, e.Code, e.Message)
	case e.StatusCode > 0:
		return fmt.Sprintf("%s (status=%d): %s", base, e.StatusCode, e.Message)
	case e.Code != "":
		return fmt.Sprintf("%s (code=%s): %s", base, e.Code, e.Message)
	default:
		return fmt.Sprintf("%s: %s", base, e.Message)
	}
}

func (e *APIError) Unwrap() []error {
	if e == nil {
		return nil
	}
	var out []error
	if e.Kind != nil {
		out = append(out, e.Kind)
	}
	if e.Cause != nil {
		out = append(out, e.Cause)
	}
	return out
}

const transientThrottleErrorCode = "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"

// IsRateLimited 报告该上游错误是否属于 HTTP 429 或配额限流。
func (e *APIError) IsRateLimited() bool {
	if e == nil {
		return false
	}
	return errors.Is(e.Kind, ErrRateLimited) ||
		e.StatusCode == http.StatusTooManyRequests ||
		e.Code == "flow_rate_limited"
}

// IsTransientThrottle 报告该上游错误是否属于可恢复的瞬时突发限流。
func (e *APIError) IsTransientThrottle() bool {
	if e == nil {
		return false
	}
	return isTransientThrottleSignal(e.Message) || isTransientThrottleSignal(e.Code)
}

// IsUnusualActivity 报告该上游错误是否属于 Google Flow 的人机异常拦截（PUBLIC_ERROR_UNUSUAL_ACTIVITY）。
func (e *APIError) IsUnusualActivity() bool {
	if e == nil {
		return false
	}
	return isUnusualActivitySignal(e.Message) || isUnusualActivitySignal(e.Code)
}

// ErrorCode 返回该上游错误的规范错误码。
func (e *APIError) ErrorCode() string {
	if e == nil {
		return ""
	}
	return strings.TrimSpace(e.Code)
}

func isTransientThrottleSignal(s string) bool {
	return strings.Contains(strings.ToUpper(s), transientThrottleErrorCode)
}

func errorCodeFor(err error) string {
	if errors.Is(err, ErrCaptchaProviderFailed) || errors.Is(err, adapter.ErrExternalInfraFailed) {
		return captchaProviderFailedErrorCode
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		switch {
		case errors.Is(apiErr.Kind, ErrUnauthorized):
			return "flow_unauthorized"
		case errors.Is(apiErr.Kind, ErrInsufficientQuota):
			return "flow_insufficient_quota"
		case errors.Is(apiErr.Kind, ErrRateLimited):
			return "flow_rate_limited"
		case errors.Is(apiErr.Kind, ErrBadRequest):
			return "flow_bad_request"
		case errors.Is(apiErr.Kind, ErrCaptchaFailed):
			return captchaFailedErrorCode
		case errors.Is(apiErr.Kind, ErrUpstreamTransient):
			return "flow_upstream_transient"
		}
	}
	switch {
	case errors.Is(err, ErrUnauthorized), errors.Is(err, ErrSessionMissing), errors.Is(err, ErrSessionInvalid), errors.Is(err, ErrSessionExpired):
		return "flow_unauthorized"
	case errors.Is(err, ErrInsufficientQuota):
		return "flow_insufficient_quota"
	case errors.Is(err, ErrRateLimited):
		return "flow_rate_limited"
	case errors.Is(err, ErrBadRequest), errors.Is(err, ErrInvalidParameter):
		return "flow_bad_request"
	case errors.Is(err, ErrCaptchaFailed):
		return captchaFailedErrorCode
	default:
		return "flow_upstream_transient"
	}
}

func isExplicitUpstreamRejection(err error) bool {
	return errors.Is(err, ErrUnauthorized) ||
		errors.Is(err, ErrSessionExpired) ||
		errors.Is(err, ErrInsufficientQuota) ||
		errors.Is(err, ErrRateLimited) ||
		errors.Is(err, ErrBadRequest) ||
		errors.Is(err, ErrCaptchaFailed)
}

func parseBootstrapHTML(html string) (bootstrapMeta, error) {
	bl := blPattern.FindString(html)
	if bl == "" {
		return bootstrapMeta{}, errors.New("bootstrap HTML missing Flow frontend build label")
	}
	sidMatch := sidPattern.FindStringSubmatch(html)
	if len(sidMatch) < 2 || sidMatch[1] == "" {
		return bootstrapMeta{}, errors.New("bootstrap HTML missing FdrFJe session id")
	}
	var at string
	if atMatch := atPattern.FindStringSubmatch(html); len(atMatch) >= 2 {
		_ = json.Unmarshal([]byte(atMatch[1]), &at)
	}
	return bootstrapMeta{
		bl:  bl,
		sid: sidMatch[1],
		at:  at,
	}, nil
}

func parseBatchExecuteFrames(raw []byte) ([][]any, error) {
	text := strings.ReplaceAll(string(raw), "\r\n", "\n")
	lines := strings.Split(text, "\n")

	var (
		frames [][]any
		buf    strings.Builder
	)

	flushChunk := func(chunk string) bool {
		var outer []any
		if err := json.Unmarshal([]byte(chunk), &outer); err != nil {
			return false
		}
		for _, item := range outer {
			if frame, ok := item.([]any); ok && len(frame) > 0 {
				frames = append(frames, frame)
			}
		}
		return true
	}

	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || trimmed == ")]}'" {
			continue
		}
		if buf.Len() == 0 && isAllDigits(trimmed) {
			continue
		}
		if buf.Len() > 0 {
			buf.WriteByte('\n')
		}
		buf.WriteString(trimmed)
		if flushChunk(buf.String()) {
			buf.Reset()
		}
	}
	if buf.Len() > 0 {
		if !flushChunk(buf.String()) {
			return nil, errors.New("malformed batchexecute JSON frame")
		}
	}
	if len(frames) == 0 {
		return nil, errors.New("batchexecute response contained no frames")
	}
	return frames, nil
}

func findXSRFRetryToken(frames [][]any) (string, bool) {
	for _, frame := range frames {
		if len(frame) < 2 {
			continue
		}
		tag, _ := frame[0].(string)
		if tag == "xsrf" {
			token, _ := frame[1].(string)
			if strings.TrimSpace(token) != "" {
				return strings.TrimSpace(token), true
			}
		}
	}
	return "", false
}

func extractBatchExecuteResult(rpcID string, frames [][]any, secrets ...string) (any, error) {
	var (
		foundMatch  bool
		payloadRaw  string
		hasPayload  bool
		wrbErrFrame []any
	)

	for _, frame := range frames {
		tag, _ := frame[0].(string)
		switch tag {
		case "er":
			return nil, classifyRPCError(frame[1:], secrets...)
		case "wrb.fr":
			if len(frame) < 3 {
				continue
			}
			frameRPC, _ := frame[1].(string)
			if frameRPC != rpcID {
				continue
			}
			foundMatch = true
			if s, ok := frame[2].(string); ok && strings.TrimSpace(s) != "" {
				payloadRaw = s
				hasPayload = true
			}
			if len(frame) > 5 && hasRPCErrorDetail(frame[5:]) {
				wrbErrFrame = frame[5:]
			}
		}
	}

	if wrbErrFrame != nil && !hasPayload {
		return nil, classifyRPCError(wrbErrFrame, secrets...)
	}
	if !foundMatch {
		return nil, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: fmt.Sprintf("batchexecute response missing wrb.fr frame for rpc %s", rpcID),
			Sent:    true,
		}
	}
	if !hasPayload {
		return nil, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: fmt.Sprintf("batchexecute rpc %s returned empty payload", rpcID),
			Sent:    true,
		}
	}

	var decoded any
	if err := json.Unmarshal([]byte(payloadRaw), &decoded); err != nil {
		return nil, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(fmt.Sprintf("decode rpc %s payload: %v", rpcID, err), secrets...),
			Sent:    true,
		}
	}
	return decoded, nil
}

func hasRPCErrorDetail(tail []any) bool {
	if len(tail) == 0 {
		return false
	}
	first := tail[0]
	if first == nil {
		return false
	}
	switch v := first.(type) {
	case []any:
		return len(v) > 0
	case float64:
		return v != 0
	case string:
		return strings.TrimSpace(v) != "" && v != "generic"
	default:
		return true
	}
}

func classifyHTTPError(statusCode int, body []byte, sent bool, secrets ...string) error {
	snippet := strings.TrimSpace(redactSecrets(string(body), secrets...))
	if len(snippet) > 300 {
		snippet = snippet[:300]
	}
	if snippet == "" {
		snippet = http.StatusText(statusCode)
	}
	lower := strings.ToLower(snippet)

	if isUnusualActivitySignal(snippet) {
		return newUnusualActivityAPIError(statusCode, snippet, sent)
	}

	var kind error
	var code string
	switch {
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		kind = ErrUnauthorized
		code = "flow_unauthorized"
	case statusCode == http.StatusPaymentRequired || containsQuotaSignal(lower):
		kind = ErrInsufficientQuota
		code = "flow_insufficient_quota"
	case statusCode == http.StatusTooManyRequests || isTransientThrottleSignal(snippet):
		kind = ErrRateLimited
		code = "flow_rate_limited"
	case statusCode == http.StatusBadRequest || statusCode == http.StatusGone || strings.Contains(snippet, "PUBLIC_ERROR_"):
		kind = ErrBadRequest
		code = "flow_bad_request"
	case statusCode >= http.StatusInternalServerError || statusCode == http.StatusRequestTimeout:
		kind = ErrUpstreamTransient
		code = "flow_upstream_transient"
	default:
		kind = ErrBadRequest
		code = "flow_bad_request"
	}

	return &APIError{
		Kind:       kind,
		StatusCode: statusCode,
		Code:       code,
		Message:    snippet,
		Sent:       sent,
	}
}

func classifyRPCError(detail any, secrets ...string) error {
	var codes []int
	var tokens []string
	collectErrorSignals(detail, &codes, &tokens)

	joined := strings.Join(tokens, " ")
	redacted := strings.TrimSpace(redactSecrets(joined, secrets...))
	upper := strings.ToUpper(redacted)
	lower := strings.ToLower(redacted)

	var (
		hasAuthCode  bool
		hasQuotaCode bool
		hasRateCode  bool
		hasBadCode   bool
		primaryCode  int
	)
	for _, c := range codes {
		if primaryCode == 0 && c > 0 {
			primaryCode = c
		}
		switch c {
		case 401, 403, 16:
			hasAuthCode = true
		case 402:
			hasQuotaCode = true
		case 429, 8:
			hasRateCode = true
		case 400, 410, 3:
			hasBadCode = true
		}
	}

	if isUnusualActivitySignal(upper) {
		msg := redacted
		if msg == "" {
			msg = unusualActivityErrorCode
		}
		return newUnusualActivityAPIError(primaryCode, msg, true)
	}

	var kind error
	var code string
	switch {
	case hasAuthCode || strings.Contains(upper, "UNAUTHENTICATED") || strings.Contains(upper, "PERMISSION_DENIED"):
		kind = ErrUnauthorized
		code = "flow_unauthorized"
	case hasQuotaCode || containsQuotaSignal(lower):
		kind = ErrInsufficientQuota
		code = "flow_insufficient_quota"
	case hasRateCode || isTransientThrottleSignal(upper) || strings.Contains(upper, "RATE_LIMIT") || strings.Contains(upper, "RESOURCE_EXHAUSTED"):
		kind = ErrRateLimited
		code = "flow_rate_limited"
	case strings.Contains(upper, "PUBLIC_ERROR_") || hasBadCode:
		kind = ErrBadRequest
		code = "flow_bad_request"
	case strings.Contains(upper, "ERROR_"):
		kind = ErrBadRequest
		code = "flow_bad_request"
	default:
		kind = ErrUpstreamTransient
		code = "flow_upstream_transient"
	}

	msg := redacted
	if msg == "" && primaryCode > 0 {
		msg = fmt.Sprintf("rpc error code %d", primaryCode)
	}
	if msg == "" {
		msg = "upstream rpc error"
	}
	return &APIError{
		Kind:       kind,
		StatusCode: primaryCode,
		Code:       code,
		Message:    msg,
		Sent:       true,
	}
}

func containsQuotaSignal(lower string) bool {
	return strings.Contains(lower, "insufficient_credit") ||
		strings.Contains(lower, "insufficient credit") ||
		strings.Contains(lower, "insufficient_quota") ||
		strings.Contains(lower, "insufficient quota") ||
		strings.Contains(lower, "out_of_credits") ||
		strings.Contains(lower, "not_enough_credits")
}

func collectErrorSignals(v any, codes *[]int, tokens *[]string) {
	switch val := v.(type) {
	case float64:
		n := int(val)
		if float64(n) == val && n > 0 {
			*codes = append(*codes, n)
		}
	case int:
		if val > 0 {
			*codes = append(*codes, val)
		}
	case string:
		trimmed := strings.TrimSpace(val)
		if trimmed != "" && trimmed != "generic" && !strings.HasPrefix(trimmed, "type.googleapis.com/") {
			*tokens = append(*tokens, trimmed)
		}
	case []any:
		for _, item := range val {
			collectErrorSignals(item, codes, tokens)
		}
	case map[string]any:
		for _, item := range val {
			collectErrorSignals(item, codes, tokens)
		}
	}
}

type mediaPair struct {
	mediaID  string
	imageURL string
}

func extractGeneratedMediaPairs(payload any, excludedUUIDs map[string]struct{}) []mediaPair {
	var pairs []mediaPair
	indexByID := make(map[string]int)
	addPair := func(p mediaPair) {
		if p.mediaID == "" && p.imageURL == "" {
			return
		}
		if p.mediaID != "" {
			key := strings.ToLower(p.mediaID)
			if existingIdx, exists := indexByID[key]; exists {
				if pairs[existingIdx].imageURL == "" && p.imageURL != "" {
					pairs[existingIdx].imageURL = p.imageURL
				}
				return
			}
			indexByID[key] = len(pairs)
		}
		pairs = append(pairs, p)
	}

	pairFromItem := func(item any) mediaPair {
		var mediaID string
		if arr, ok := item.([]any); ok && len(arr) > 0 {
			mediaID = findFirstUUID(arr[0], excludedUUIDs)
		}
		if mediaID == "" {
			mediaID = findFirstUUID(item, excludedUUIDs)
		}
		return mediaPair{
			mediaID:  mediaID,
			imageURL: findFirstGeneratedImageURL(item, excludedUUIDs),
		}
	}

	if top, ok := payload.([]any); ok && len(top) > 0 {
		if first, ok := top[0].([]any); ok && len(first) > 0 {
			if isMediaRecordList(first) {
				for _, item := range first {
					addPair(pairFromItem(item))
				}
			} else {
				addPair(pairFromItem(first))
			}
		}
	}
	if len(pairs) > 0 {
		return pairs
	}

	if urls := collectGeneratedImageURLs(payload, excludedUUIDs); len(urls) > 0 {
		for _, u := range urls {
			pairs = append(pairs, mediaPair{imageURL: u})
		}
		return pairs
	}
	if id := findFirstUUID(payload, excludedUUIDs); id != "" {
		return []mediaPair{{mediaID: id}}
	}
	return nil
}

func isMediaRecordList(items []any) bool {
	if len(items) == 0 || isUUIDString(items[0]) {
		return false
	}
	for _, item := range items {
		switch item.(type) {
		case []any, map[string]any:
			return true
		}
	}
	return false
}

func findFirstUUID(v any, excluded map[string]struct{}) string {
	switch val := v.(type) {
	case string:
		trimmed := strings.TrimSpace(val)
		if _, err := uuid.Parse(trimmed); err == nil {
			if _, skip := excluded[strings.ToLower(trimmed)]; !skip {
				return trimmed
			}
		}
	case []any:
		for _, item := range val {
			if found := findFirstUUID(item, excluded); found != "" {
				return found
			}
		}
	case map[string]any:
		for _, item := range val {
			if found := findFirstUUID(item, excluded); found != "" {
				return found
			}
		}
	}
	return ""
}

func findFirstGeneratedImageURL(v any, excluded map[string]struct{}) string {
	urls := collectGeneratedImageURLs(v, excluded)
	if len(urls) == 0 {
		return ""
	}
	return urls[0]
}

func pickResolvedImageURL(v any, mediaID string, excluded map[string]struct{}) string {
	urls := collectGeneratedImageURLs(v, excluded)
	if len(urls) == 0 {
		return ""
	}
	if cleanID := strings.ToLower(strings.TrimSpace(mediaID)); cleanID != "" {
		for _, u := range urls {
			if strings.Contains(strings.ToLower(u), cleanID) {
				return u
			}
		}
	}
	return urls[0]
}

func collectImageURLs(v any) []string {
	return collectGeneratedImageURLs(v, nil)
}

func collectGeneratedImageURLs(v any, excluded map[string]struct{}) []string {
	var out []string
	seen := make(map[string]struct{})
	var walk func(any)
	walk = func(node any) {
		switch val := node.(type) {
		case string:
			trimmed := strings.TrimSpace(val)
			if isFlowImageURL(trimmed) && !isExcludedImageURL(trimmed, excluded) {
				if _, exists := seen[trimmed]; !exists {
					seen[trimmed] = struct{}{}
					out = append(out, trimmed)
				}
			}
		case []any:
			for _, item := range val {
				walk(item)
			}
		case map[string]any:
			for _, item := range val {
				walk(item)
			}
		}
	}
	walk(v)
	return out
}

func isExcludedImageURL(raw string, excluded map[string]struct{}) bool {
	if len(excluded) == 0 {
		return false
	}
	if m := imageURLUUIDPattern.FindStringSubmatch(raw); len(m) == 2 {
		_, skip := excluded[strings.ToLower(m[1])]
		return skip
	}
	return false
}

func isFlowImageURL(raw string) bool {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return false
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return false
	}
	if !strings.Contains(parsed.Path, "/image/") {
		return false
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return true
	case "http":
		return isLoopbackHost(parsed.Hostname())
	default:
		return false
	}
}

func appendCookieSecrets(secrets []string, cookies []StoredCookie) []string {
	for _, c := range cookies {
		if c.Name != "" && c.Value != "" {
			secrets = append(secrets, c.Name+"="+c.Value)
		}
		if len(c.Value) >= minRedactedCookieLen {
			secrets = append(secrets, c.Value)
		}
	}
	return secrets
}

func appendURLSecrets(secrets []string, rawURLs ...string) []string {
	for _, raw := range rawURLs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		if parsed, err := url.Parse(trimmed); err == nil && parsed.User != nil {
			user := parsed.User.Username()
			if len(user) >= 3 {
				secrets = append(secrets, user)
			}
			pass, hasPass := parsed.User.Password()
			if hasPass && len(pass) >= 3 {
				secrets = append(secrets, pass)
			}
			if userinfo := parsed.User.String(); userinfo != "" && (strings.Contains(userinfo, ":") || len(userinfo) >= 3) {
				secrets = append(secrets, userinfo)
			}
			if user != "" || hasPass {
				basicRaw := user + ":" + pass
				if encoded := base64.StdEncoding.EncodeToString([]byte(basicRaw)); len(encoded) >= 4 {
					secrets = append(secrets, encoded)
				}
			}
		}
	}
	return secrets
}

func normalizeSourcePath(sourcePath string) string {
	trimmed := strings.TrimSpace(sourcePath)
	if trimmed == "" {
		return "/projects"
	}
	if !strings.HasPrefix(trimmed, "/") {
		return "/" + trimmed
	}
	return trimmed
}

func chooseUserAgent(ua string) string {
	if trimmed := strings.TrimSpace(ua); trimmed != "" {
		return trimmed
	}
	return defaultFlowUserAgent
}

func isAllDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func randomReqID() int {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 100000
	}
	return 100000 + int(binary.BigEndian.Uint32(b[:])%900000)
}

func randomPositiveInt31() int {
	var b [4]byte
	if _, err := rand.Read(b[:]); err != nil {
		return 1
	}
	n := int(binary.BigEndian.Uint32(b[:]) & 0x7fffffff)
	if n == 0 {
		return 1
	}
	return n
}
