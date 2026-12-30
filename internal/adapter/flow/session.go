package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	ProviderName             = "flow"
	SessionPrefix            = "flow/session/"
	DefaultBaseURL           = "https://flow.google.com"
	DefaultValidationTimeout = 30 * time.Second

	flowFrontendMarker     = "boq_labs-ai-sandbox-frontend_"
	maxValidationBodyBytes = 8 << 20
	maxValidationRedirects = 10
)

var (
	ErrSessionInvalid  = errors.New("flow: session is invalid or expired")
	ErrInvalidEndpoint = errors.New("flow: invalid endpoint URL")
	ErrInvalidProxy    = errors.New("flow: invalid proxy URL")

	accountEmailPattern = regexp.MustCompile(`"oPEP7c"\s*:\s*("(?:[^"\\]|\\.)*")`)
)

// ValidatedSession 表示通过 Flow 服务端校验后的账号邮箱与最新 Cookie 集合。
type ValidatedSession struct {
	Email   string
	Cookies []StoredCookie
}

// Validator 负责通过访问 Flow 项目页验证导入的会话 Cookie 是否有效。
type Validator struct {
	BaseURL    string
	HTTPClient *http.Client
	Now        func() time.Time
}

// NewHTTPClient 构造用于 Flow 请求的 HTTP 客户端，支持按账号配置代理或跳过系统代理。
func NewHTTPClient(timeout time.Duration, proxyURL string, bypassProxy bool) (*http.Client, error) {
	if timeout <= 0 {
		timeout = DefaultValidationTimeout
	}

	var parsedProxy *url.URL
	if trimmed := strings.TrimSpace(proxyURL); trimmed != "" {
		u, err := parseProxyURL(trimmed)
		if err != nil {
			return nil, err
		}
		parsedProxy = u
	}

	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok && base != nil {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}

	switch {
	case parsedProxy != nil:
		transport.Proxy = http.ProxyURL(parsedProxy)
	case bypassProxy:
		transport.Proxy = nil
	default:
		transport.Proxy = http.ProxyFromEnvironment
	}

	return &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}, nil
}

// ExtractAccountEmail 从 Flow 页面 HTML 中的 WIZ_global_data 字段提取规范化账号邮箱。
func ExtractAccountEmail(html string) string {
	match := accountEmailPattern.FindStringSubmatch(html)
	if len(match) < 2 {
		return ""
	}
	var decoded string
	if err := json.Unmarshal([]byte(match[1]), &decoded); err != nil {
		return ""
	}
	email := CanonicalEmail(decoded)
	at := strings.Index(email, "@")
	if at <= 0 || at >= len(email)-1 || hasWhitespaceOrControl(email) {
		return ""
	}
	return email
}

// ValidateSession 解析并校验 Flow Cookie，请求项目页确认登录态，提取邮箱并合并服务端下发的 Set-Cookie。
func (v *Validator) ValidateSession(ctx context.Context, rawCookies string) (ValidatedSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	nowFn := v.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	now := nowFn().UTC()

	cookies, err := ParseCookies(rawCookies)
	if err != nil {
		return ValidatedSession{}, err
	}
	if err := ValidateRequiredCookies(cookies, now); err != nil {
		return ValidatedSession{}, err
	}

	rawBase := strings.TrimSpace(v.BaseURL)
	if rawBase == "" {
		rawBase = DefaultBaseURL
	}
	baseURL, err := parseEndpointURL(rawBase)
	if err != nil {
		return ValidatedSession{}, err
	}

	baseClient := v.HTTPClient
	if baseClient == nil {
		baseClient, err = NewHTTPClient(DefaultValidationTimeout, "", false)
		if err != nil {
			return ValidatedSession{}, err
		}
	}
	client := *baseClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	basePath := strings.TrimRight(baseURL.Path, "/")
	currentURL := *baseURL
	currentURL.Path = basePath + "/projects"
	currentURL.RawQuery = ""
	currentURL.Fragment = ""

	refererURL := *baseURL
	refererURL.Path = basePath + "/"
	refererURL.RawQuery = ""
	refererURL.Fragment = ""

	for hop := 0; hop <= maxValidationRedirects; hop++ {
		cookiePath := currentURL.Path
		if basePath != "" && strings.HasPrefix(cookiePath, basePath+"/") {
			cookiePath = strings.TrimPrefix(cookiePath, basePath)
		}
		if cookiePath == "" || !strings.HasPrefix(cookiePath, "/") {
			cookiePath = "/projects"
		}
		cookieTarget := "https://" + flowCookieHost + cookiePath

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, currentURL.String(), nil)
		if err != nil {
			return ValidatedSession{}, fmt.Errorf("flow: build validation request: %s", vault.Redact(err.Error()))
		}
		if header := CookieHeaderForURL(cookies, cookieTarget, now); header != "" {
			req.Header.Set("Cookie", header)
		}
		req.Header.Set("Referer", refererURL.String())
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

		resp, err := client.Do(req)
		if err != nil {
			return ValidatedSession{}, fmt.Errorf("flow: validation request failed: %s", vault.Redact(err.Error()))
		}

		cookies = ApplySetCookies(cookies, resp.Cookies(), flowCookieHost, now)

		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			loc := strings.TrimSpace(resp.Header.Get("Location"))
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()

			if loc == "" {
				return ValidatedSession{}, fmt.Errorf("%w: upstream returned HTTP %d without Location", ErrSessionInvalid, resp.StatusCode)
			}
			nextURL, parseErr := currentURL.Parse(loc)
			if parseErr != nil || nextURL.Host == "" {
				return ValidatedSession{}, fmt.Errorf("%w: invalid redirect target", ErrSessionInvalid)
			}
			if !strings.EqualFold(nextURL.Scheme, baseURL.Scheme) || !strings.EqualFold(nextURL.Host, baseURL.Host) {
				return ValidatedSession{}, fmt.Errorf("%w: redirected to login host %s", ErrSessionInvalid, nextURL.Host)
			}
			if hop == maxValidationRedirects {
				return ValidatedSession{}, fmt.Errorf("%w: too many redirects", ErrSessionInvalid)
			}
			currentURL = *nextURL
			continue
		}

		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxValidationBodyBytes+1))
		_ = resp.Body.Close()
		if readErr != nil {
			return ValidatedSession{}, fmt.Errorf("flow: read validation response: %s", vault.Redact(readErr.Error()))
		}

		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return ValidatedSession{}, fmt.Errorf("%w: upstream returned HTTP %d", ErrSessionInvalid, resp.StatusCode)
		}
		if resp.StatusCode != http.StatusOK {
			return ValidatedSession{}, fmt.Errorf("%w: unexpected HTTP status %d", ErrSessionInvalid, resp.StatusCode)
		}

		body := string(bodyBytes)
		if !strings.Contains(body, flowFrontendMarker) {
			return ValidatedSession{}, fmt.Errorf("%w: response does not contain Flow frontend marker", ErrSessionInvalid)
		}

		email := ExtractAccountEmail(body)
		if email == "" {
			return ValidatedSession{}, fmt.Errorf("%w: no signed-in account email found in Flow response", ErrSessionInvalid)
		}

		if err := ValidateRequiredCookies(cookies, now); err != nil {
			return ValidatedSession{}, fmt.Errorf("%w: %w", ErrSessionInvalid, err)
		}

		return ValidatedSession{
			Email:   CanonicalEmail(email),
			Cookies: cookies,
		}, nil
	}

	return ValidatedSession{}, fmt.Errorf("%w: too many redirects", ErrSessionInvalid)
}

func parseEndpointURL(raw string) (*url.URL, error) {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return nil, ErrInvalidEndpoint
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return nil, ErrInvalidEndpoint
	}
	switch strings.ToLower(parsed.Scheme) {
	case "https":
		return parsed, nil
	case "http":
		if isLoopbackHost(parsed.Hostname()) {
			return parsed, nil
		}
		return nil, ErrInvalidEndpoint
	default:
		return nil, ErrInvalidEndpoint
	}
}

func parseProxyURL(raw string) (*url.URL, error) {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return nil, ErrInvalidProxy
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return nil, ErrInvalidProxy
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
		return parsed, nil
	default:
		return nil, ErrInvalidProxy
	}
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func hasWhitespaceOrControl(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}
