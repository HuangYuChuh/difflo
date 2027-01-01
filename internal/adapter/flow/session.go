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
	"slices"
	"strings"
	"time"
	"unicode"
)

const (
	ProviderName             = "flow"
	SessionPrefix            = "flow/session/"
	DefaultBaseURL           = "https://flow.google.com"
	DefaultRotateCookiesURL  = "https://accounts.google.com/RotateCookies"
	DefaultValidationTimeout = 30 * time.Second

	accountsCookieHost      = "accounts.google.com"
	accountsRotateCookieURL = "https://accounts.google.com/RotateCookies"
	rotateCookiesBody       = `[000,"-0000000000000000000"]`

	flowFrontendMarker     = "boq_labs-ai-sandbox-frontend_"
	maxValidationBodyBytes = 8 << 20
	maxValidationRedirects = 10
)

var (
	ErrSessionInvalid  = errors.New("flow: session is invalid or expired")
	ErrSessionExpired  = errors.New(`flow: session cookie has expired; please re-import cookies via "difflo auth flow-login"`)
	ErrTransient       = errors.New("flow: transient upstream error")
	ErrInvalidEndpoint = errors.New("flow: invalid endpoint URL")
	ErrInvalidProxy    = errors.New("flow: invalid proxy URL")

	accountEmailPattern = regexp.MustCompile(`"oPEP7c"\s*:\s*("(?:[^"\\]|\\.)*")`)
)

// ValidatedSession 表示通过 Flow 服务端校验后的账号邮箱与最新 Cookie 集合。
type ValidatedSession struct {
	Email   string
	Cookies []StoredCookie
}

// Validator 负责通过访问 Flow 项目页或执行 Cookie 轮换来验证与续期会话 Cookie。
type Validator struct {
	BaseURL          string
	RotateCookiesURL string
	HTTPClient       *http.Client
	Now              func() time.Time
}

// NewHTTPClient 构造用于 Flow 请求的 HTTP 客户端，支持按账号配置代理或跳过系统代理。
func NewHTTPClient(timeout time.Duration, proxyURL string, bypassProxy bool) (*http.Client, error) {
	return NewHTTPClientWithBase(nil, timeout, proxyURL, bypassProxy)
}

// NewHTTPClientWithBase 基于可选的基准客户端（保留 TLS/RootCA 配置）构造 HTTP 客户端。
// 当显式提供 proxyURL 时，始终优先生效该代理（即使 bypassProxy 为 true 或 base 非空）。
func NewHTTPClientWithBase(base *http.Client, timeout time.Duration, proxyURL string, bypassProxy bool) (*http.Client, error) {
	if timeout <= 0 {
		if base != nil && base.Timeout > 0 {
			timeout = base.Timeout
		} else {
			timeout = DefaultValidationTimeout
		}
	}

	var parsedProxy *url.URL
	if trimmed := strings.TrimSpace(proxyURL); trimmed != "" {
		u, err := parseProxyURL(trimmed)
		if err != nil {
			return nil, err
		}
		parsedProxy = u
	}

	if base != nil && parsedProxy == nil && !bypassProxy {
		cloned := *base
		cloned.Timeout = timeout
		return &cloned, nil
	}

	var transport *http.Transport
	if base != nil {
		if bt, ok := base.Transport.(*http.Transport); ok && bt != nil {
			transport = bt.Clone()
		}
	}
	if transport == nil {
		if dt, ok := http.DefaultTransport.(*http.Transport); ok && dt != nil {
			transport = dt.Clone()
		} else {
			transport = &http.Transport{}
		}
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
	cookies, err := ParseCookies(rawCookies)
	if err != nil {
		return ValidatedSession{}, err
	}
	return v.ValidateCookies(ctx, cookies)
}

// ValidateCookies 校验已解析的 Flow Cookie 集合，请求项目页确认登录态并合并最新 Set-Cookie。
func (v *Validator) ValidateCookies(ctx context.Context, cookies []StoredCookie) (ValidatedSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := v.nowUTC()
	working := slices.Clone(cookies)
	if err := ValidateRequiredCookies(working, now); err != nil {
		return ValidatedSession{}, fmt.Errorf("%w: %w (%w)", ErrSessionExpired, err, ErrSessionInvalid)
	}

	baseURL, client, err := v.resolveBaseAndClient()
	if err != nil {
		return ValidatedSession{}, err
	}
	return v.validateProjects(ctx, client, baseURL, working, now)
}

// RenewCookies 先按需调用 Google RotateCookies 接口轮换底层凭据，再访问 Flow 项目页续期并校验会话。
func (v *Validator) RenewCookies(ctx context.Context, cookies []StoredCookie) (ValidatedSession, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	now := v.nowUTC()
	working := slices.Clone(cookies)
	if CookieHeaderForURL(working, flowValidationURL, now) == "" &&
		CookieHeaderForURL(working, accountsRotateCookieURL, now) == "" {
		return ValidatedSession{}, fmt.Errorf("%w: no unexpired Flow or Google account cookies available (%w)", ErrSessionExpired, ErrSessionInvalid)
	}

	baseURL, client, err := v.resolveBaseAndClient()
	if err != nil {
		return ValidatedSession{}, err
	}

	rotateURL, err := v.resolveRotateURL(baseURL)
	if err != nil {
		return ValidatedSession{}, err
	}

	if rotateURL != nil {
		rotated, rotErr := v.callRotateCookies(ctx, client, rotateURL, working, now)
		if rotErr != nil {
			return ValidatedSession{}, rotErr
		}
		working = rotated
	}

	return v.validateProjects(ctx, client, baseURL, working, now)
}

// ClassifyAuthResponse 判断生成接口响应是否表明会话 Cookie 已失效（401/403 或跨主机登录重定向）。
func ClassifyAuthResponse(resp *http.Response, baseURL string) error {
	if resp == nil {
		return nil
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w: upstream returned HTTP %d (%w)", ErrSessionExpired, resp.StatusCode, ErrSessionInvalid)
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		loc := strings.TrimSpace(resp.Header.Get("Location"))
		if loc == "" {
			return nil
		}
		var refURL *url.URL
		if trimmed := strings.TrimSpace(baseURL); trimmed != "" {
			if parsed, err := url.Parse(trimmed); err == nil && parsed.Host != "" {
				refURL = parsed
			}
		}
		if refURL == nil && resp.Request != nil && resp.Request.URL != nil && resp.Request.URL.Host != "" {
			refURL = resp.Request.URL
		}
		if refURL == nil {
			refURL, _ = url.Parse(DefaultBaseURL)
		}
		nextURL, err := refURL.Parse(loc)
		if err != nil || nextURL.Host == "" {
			return nil
		}
		if !strings.EqualFold(nextURL.Scheme, refURL.Scheme) || !strings.EqualFold(nextURL.Host, refURL.Host) {
			return fmt.Errorf("%w: redirected to login host %s (%w)", ErrSessionExpired, nextURL.Host, ErrSessionInvalid)
		}
	}
	return nil
}

func (v *Validator) nowUTC() time.Time {
	if v != nil && v.Now != nil {
		return v.Now().UTC()
	}
	return time.Now().UTC()
}

func (v *Validator) resolveBaseAndClient() (*url.URL, *http.Client, error) {
	rawBase := strings.TrimSpace(v.BaseURL)
	if rawBase == "" {
		rawBase = DefaultBaseURL
	}
	baseURL, err := parseEndpointURL(rawBase)
	if err != nil {
		return nil, nil, err
	}

	baseClient := v.HTTPClient
	if baseClient == nil {
		baseClient, err = NewHTTPClient(DefaultValidationTimeout, "", false)
		if err != nil {
			return nil, nil, err
		}
	}
	client := *baseClient
	client.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return baseURL, &client, nil
}

func (v *Validator) resolveRotateURL(baseURL *url.URL) (*url.URL, error) {
	if explicit := strings.TrimSpace(v.RotateCookiesURL); explicit != "" {
		return parseEndpointURL(explicit)
	}
	if strings.TrimSpace(v.BaseURL) == "" || isCanonicalFlowBaseURL(baseURL) {
		return parseEndpointURL(DefaultRotateCookiesURL)
	}
	return nil, nil
}

func isCanonicalFlowBaseURL(u *url.URL) bool {
	if u == nil {
		return false
	}
	if !strings.EqualFold(u.Scheme, "https") || !strings.EqualFold(u.Host, flowCookieHost) {
		return false
	}
	if u.User != nil || u.ForceQuery || u.RawQuery != "" {
		return false
	}
	if u.Path == "" || u.Path == "/" {
		return true
	}
	trimmed := strings.TrimSuffix(u.Path, "/")
	idx, ok := strings.CutPrefix(trimmed, "/u/")
	return ok && isAllDigits(idx)
}

func (v *Validator) callRotateCookies(
	ctx context.Context,
	client *http.Client,
	rotateURL *url.URL,
	cookies []StoredCookie,
	now time.Time,
) ([]StoredCookie, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rotateURL.String(), strings.NewReader(rotateCookiesBody))
	if err != nil {
		return nil, wrapTransientNetError(ctx, "build RotateCookies request", err, cookies)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", DefaultBaseURL)
	req.Header.Set("Referer", DefaultBaseURL+"/")
	if header := CookieHeaderForURL(cookies, accountsRotateCookieURL, now); header != "" {
		req.Header.Set("Cookie", header)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, wrapTransientNetError(ctx, "RotateCookies request failed", err, cookies)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	_ = resp.Body.Close()

	updated := ApplySetCookies(cookies, resp.Cookies(), accountsCookieHost, now)

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return nil, fmt.Errorf("%w: RotateCookies returned HTTP %d (%w)", ErrSessionExpired, resp.StatusCode, ErrSessionInvalid)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("%w: RotateCookies returned HTTP %d", ErrTransient, resp.StatusCode)
	}
	return updated, nil
}

func (v *Validator) validateProjects(
	ctx context.Context,
	client *http.Client,
	baseURL *url.URL,
	cookies []StoredCookie,
	now time.Time,
) (ValidatedSession, error) {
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
			return ValidatedSession{}, wrapTransientNetError(ctx, "build validation request", err, cookies)
		}
		if header := CookieHeaderForURL(cookies, cookieTarget, now); header != "" {
			req.Header.Set("Cookie", header)
		}
		req.Header.Set("Referer", refererURL.String())
		req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")

		resp, err := client.Do(req)
		if err != nil {
			return ValidatedSession{}, wrapTransientNetError(ctx, "validation request failed", err, cookies)
		}

		cookies = ApplySetCookies(cookies, resp.Cookies(), flowCookieHost, now)

		if resp.StatusCode >= 300 && resp.StatusCode < 400 {
			loc := strings.TrimSpace(resp.Header.Get("Location"))
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			_ = resp.Body.Close()

			if loc == "" {
				return ValidatedSession{}, fmt.Errorf("%w: upstream returned HTTP %d without Location (%w)", ErrTransient, resp.StatusCode, ErrSessionInvalid)
			}
			nextURL, parseErr := currentURL.Parse(loc)
			if parseErr != nil || nextURL.Host == "" {
				return ValidatedSession{}, fmt.Errorf("%w: invalid redirect target (%w)", ErrTransient, ErrSessionInvalid)
			}
			if !strings.EqualFold(nextURL.Scheme, baseURL.Scheme) || !strings.EqualFold(nextURL.Host, baseURL.Host) {
				return ValidatedSession{}, fmt.Errorf("%w: redirected to login host %s (%w)", ErrSessionExpired, nextURL.Host, ErrSessionInvalid)
			}
			if hop == maxValidationRedirects {
				return ValidatedSession{}, fmt.Errorf("%w: too many redirects (%w)", ErrTransient, ErrSessionInvalid)
			}
			currentURL = *nextURL
			continue
		}

		bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, maxValidationBodyBytes+1))
		_ = resp.Body.Close()
		if readErr != nil {
			return ValidatedSession{}, wrapTransientNetError(ctx, "read validation response", readErr, cookies)
		}

		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return ValidatedSession{}, fmt.Errorf("%w: upstream returned HTTP %d (%w)", ErrSessionExpired, resp.StatusCode, ErrSessionInvalid)
		}
		if resp.StatusCode != http.StatusOK {
			return ValidatedSession{}, fmt.Errorf("%w: unexpected HTTP status %d (%w)", ErrTransient, resp.StatusCode, ErrSessionInvalid)
		}

		body := string(bodyBytes)
		if !strings.Contains(body, flowFrontendMarker) {
			return ValidatedSession{}, fmt.Errorf("%w: response does not contain Flow frontend marker (%w)", ErrSessionExpired, ErrSessionInvalid)
		}

		email := ExtractAccountEmail(body)
		if email == "" {
			return ValidatedSession{}, fmt.Errorf("%w: no signed-in account email found in Flow response (%w)", ErrSessionExpired, ErrSessionInvalid)
		}

		if err := ValidateRequiredCookies(cookies, now); err != nil {
			return ValidatedSession{}, fmt.Errorf("%w: %w (%w)", ErrSessionExpired, err, ErrSessionInvalid)
		}

		return ValidatedSession{
			Email:   CanonicalEmail(email),
			Cookies: cookies,
		}, nil
	}

	return ValidatedSession{}, fmt.Errorf("%w: too many redirects (%w)", ErrTransient, ErrSessionInvalid)
}

func wrapTransientNetError(ctx context.Context, op string, err error, cookies []StoredCookie) error {
	if ctx != nil && ctx.Err() != nil {
		return fmt.Errorf("%w: %s: %w", ErrTransient, op, ctx.Err())
	}
	return fmt.Errorf("%w: %s: %s", ErrTransient, op, redactFlowError(err, cookies))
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
