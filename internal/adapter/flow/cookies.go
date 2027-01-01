package flow

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
)

var (
	ErrEmptyCookies           = errors.New("flow: cookies must not be empty")
	ErrInvalidCookieFormat    = errors.New("flow: invalid cookie format")
	ErrMissingRequiredCookies = errors.New("flow: missing required cookies")
)

const (
	flowCookieHost     = "flow.google.com"
	googleCookieDomain = ".google.com"
	flowValidationURL  = "https://flow.google.com/projects"
)

// StoredCookie 表示可持久化到加密凭据库的标准化浏览器 Cookie 条目。
type StoredCookie struct {
	Name     string `json:"name"`
	Value    string `json:"value"`
	Domain   string `json:"domain,omitempty"`
	HostOnly bool   `json:"hostOnly,omitempty"`
	Path     string `json:"path,omitempty"`
	Secure   bool   `json:"secure,omitempty"`
	HTTPOnly bool   `json:"httpOnly,omitempty"`
	SameSite string `json:"sameSite,omitempty"`
	Expires  int64  `json:"expires,omitempty"`
}

var googleDomainCookies = map[string]struct{}{
	"SID":               {},
	"HSID":              {},
	"SSID":              {},
	"APISID":            {},
	"SAPISID":           {},
	"__Secure-1PSID":    {},
	"__Secure-3PSID":    {},
	"__Secure-1PSIDTS":  {},
	"__Secure-3PSIDTS":  {},
	"__Secure-1PSIDRTS": {},
	"__Secure-3PSIDRTS": {},
	"__Secure-1PAPISID": {},
	"__Secure-3PAPISID": {},
	"__Secure-1PSIDCC":  {},
	"__Secure-3PSIDCC":  {},
	"SIDCC":             {},
	"NID":               {},
	"AEC":               {},
	"1P_JAR":            {},
}

var requiredFlowSessionCookies = map[string]struct{}{
	"__Secure-OSID": {},
	"OSID":          {},
}

var requiredGoogleAccountCookies = map[string]struct{}{
	"SID":            {},
	"HSID":           {},
	"SSID":           {},
	"APISID":         {},
	"SAPISID":        {},
	"__Secure-1PSID": {},
	"__Secure-3PSID": {},
}

var ignoredSetCookieAttributes = map[string]struct{}{
	"path":        {},
	"domain":      {},
	"expires":     {},
	"max-age":     {},
	"secure":      {},
	"httponly":    {},
	"samesite":    {},
	"priority":    {},
	"partitioned": {},
}

type rawCookieObject struct {
	Name           string   `json:"name"`
	Value          string   `json:"value"`
	Domain         string   `json:"domain"`
	URL            string   `json:"url"`
	Path           string   `json:"path"`
	HostOnly       *bool    `json:"hostOnly"`
	Secure         *bool    `json:"secure"`
	HTTPOnly       *bool    `json:"httpOnly"`
	SameSite       string   `json:"sameSite"`
	Expires        *float64 `json:"expires"`
	ExpirationDate *float64 `json:"expirationDate"`
}

// ParseCookies 解析浏览器导出的 JSON 或 Cookie 请求头字符串，返回标准化后的 Cookie 列表。
func ParseCookies(raw string) ([]StoredCookie, error) {
	cleaned := strings.TrimPrefix(raw, "\uFEFF")
	cleaned = strings.TrimSpace(cleaned)
	if cleaned == "" {
		return nil, ErrEmptyCookies
	}

	var (
		parsed []StoredCookie
		err    error
	)
	if strings.HasPrefix(cleaned, "[") || strings.HasPrefix(cleaned, "{") {
		parsed, err = parseJSONCookies(cleaned)
	} else {
		parsed, err = parseCookieHeaderString(cleaned)
	}
	if err != nil {
		return nil, err
	}

	deduped := deduplicateCookies(parsed)
	if len(deduped) == 0 {
		return nil, ErrEmptyCookies
	}
	return deduped, nil
}

func parseJSONCookies(raw string) ([]StoredCookie, error) {
	if strings.HasPrefix(raw, "[") {
		var items []json.RawMessage
		if err := json.Unmarshal([]byte(raw), &items); err != nil {
			return nil, ErrInvalidCookieFormat
		}
		return parseJSONCookieList(items)
	}

	var obj map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &obj); err != nil {
		return nil, ErrInvalidCookieFormat
	}
	if len(obj) == 0 {
		return nil, ErrEmptyCookies
	}

	if cookiesRaw, hasCookies := obj["cookies"]; hasCookies {
		var items []json.RawMessage
		if err := json.Unmarshal(cookiesRaw, &items); err != nil {
			return nil, ErrInvalidCookieFormat
		}
		return parseJSONCookieList(items)
	}

	if _, hasName := obj["name"]; hasName {
		if _, hasValue := obj["value"]; hasValue {
			c, keep, err := parseCookieObjectRaw(json.RawMessage(raw))
			if err != nil {
				return nil, err
			}
			if !keep {
				return nil, nil
			}
			return []StoredCookie{c}, nil
		}
	}

	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]StoredCookie, 0, len(keys))
	for _, k := range keys {
		var val string
		if err := json.Unmarshal(obj[k], &val); err != nil {
			return nil, ErrInvalidCookieFormat
		}
		name := strings.TrimSpace(k)
		if err := validateCookieNameValue(name, val); err != nil {
			return nil, err
		}
		out = append(out, buildDefaultScopedCookie(name, val))
	}
	return out, nil
}

func parseJSONCookieList(items []json.RawMessage) ([]StoredCookie, error) {
	out := make([]StoredCookie, 0, len(items))
	for _, item := range items {
		c, keep, err := parseCookieObjectRaw(item)
		if err != nil {
			return nil, err
		}
		if keep {
			out = append(out, c)
		}
	}
	return out, nil
}

func parseCookieObjectRaw(raw json.RawMessage) (StoredCookie, bool, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return StoredCookie{}, false, ErrInvalidCookieFormat
	}
	if isPartitionedRaw(fields) {
		return StoredCookie{}, false, nil
	}

	var obj rawCookieObject
	if err := json.Unmarshal(raw, &obj); err != nil {
		return StoredCookie{}, false, ErrInvalidCookieFormat
	}

	name := strings.TrimSpace(obj.Name)
	if err := validateCookieNameValue(name, obj.Value); err != nil {
		return StoredCookie{}, false, err
	}

	domain := strings.ToLower(strings.TrimSpace(obj.Domain))
	path := strings.TrimSpace(obj.Path)
	var (
		hostOnly  bool
		secure    bool
		hasDomain = domain != ""
	)

	if obj.Secure != nil {
		secure = *obj.Secure
	}

	if !hasDomain && strings.TrimSpace(obj.URL) != "" {
		if parsedURL, err := url.Parse(strings.TrimSpace(obj.URL)); err == nil && parsedURL.Hostname() != "" {
			domain = strings.ToLower(parsedURL.Hostname())
			hasDomain = true
			if obj.HostOnly == nil {
				hostOnly = true
			}
			if path == "" && parsedURL.Path != "" {
				path = parsedURL.Path
			}
			if obj.Secure == nil && strings.EqualFold(parsedURL.Scheme, "https") {
				secure = true
			}
		}
	}

	if !hasDomain {
		def := buildDefaultScopedCookie(name, obj.Value)
		domain = def.Domain
		hostOnly = def.HostOnly
		if obj.Secure == nil {
			secure = def.Secure
		}
		if path == "" {
			path = def.Path
		}
	} else {
		if strings.HasPrefix(domain, ".") {
			hostOnly = false
		} else if obj.HostOnly != nil {
			hostOnly = *obj.HostOnly
		}
	}

	var expires int64
	if obj.Expires != nil {
		expires = parseUnixFloat(*obj.Expires)
	} else if obj.ExpirationDate != nil {
		expires = parseUnixFloat(*obj.ExpirationDate)
	}

	httpOnly := false
	if obj.HTTPOnly != nil {
		httpOnly = *obj.HTTPOnly
	}

	cookie := StoredCookie{
		Name:     name,
		Value:    obj.Value,
		Domain:   domain,
		HostOnly: hostOnly,
		Path:     path,
		Secure:   secure,
		HTTPOnly: httpOnly,
		SameSite: obj.SameSite,
		Expires:  expires,
	}
	return normalizeStoredCookie(cookie), true, nil
}

func isPartitionedRaw(fields map[string]json.RawMessage) bool {
	for _, key := range []string{"partitioned", "partitionKeyOpaque", "partition_key_opaque"} {
		if raw, ok := fields[key]; ok {
			var flag bool
			if json.Unmarshal(raw, &flag) == nil && flag {
				return true
			}
		}
	}
	for _, key := range []string{"partitionKey", "partition_key"} {
		raw, ok := fields[key]
		if !ok {
			continue
		}
		trimmed := strings.TrimSpace(string(raw))
		if trimmed == "" || trimmed == "null" || trimmed == `""` || trimmed == "false" || trimmed == "{}" {
			continue
		}
		var strVal string
		if json.Unmarshal(raw, &strVal) == nil {
			if strings.TrimSpace(strVal) != "" {
				return true
			}
			continue
		}
		var boolVal bool
		if json.Unmarshal(raw, &boolVal) == nil {
			if boolVal {
				return true
			}
			continue
		}
		var objVal map[string]any
		if json.Unmarshal(raw, &objVal) == nil {
			for _, v := range objVal {
				if v == nil {
					continue
				}
				if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
					continue
				}
				if b, ok := v.(bool); ok && !b {
					continue
				}
				return true
			}
			continue
		}
		return true
	}
	return false
}

func parseCookieHeaderString(raw string) ([]StoredCookie, error) {
	normalized := strings.ReplaceAll(raw, "\r\n", "\n")
	lines := strings.Split(normalized, "\n")

	var out []StoredCookie
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if len(line) >= len("cookie:") && strings.EqualFold(line[:len("cookie:")], "cookie:") {
			line = strings.TrimSpace(line[len("cookie:"):])
			if line == "" {
				continue
			}
		}

		parts := strings.Split(line, ";")
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			name, val, hasEq := strings.Cut(part, "=")
			if !hasEq {
				if isIgnoredSetCookieAttr(part) {
					continue
				}
				return nil, ErrInvalidCookieFormat
			}
			name = strings.TrimSpace(name)
			val = strings.TrimSpace(val)
			if isIgnoredSetCookieAttr(name) {
				continue
			}
			if err := validateCookieNameValue(name, val); err != nil {
				return nil, err
			}
			out = append(out, buildDefaultScopedCookie(name, val))
		}
	}
	return out, nil
}

func isIgnoredSetCookieAttr(name string) bool {
	_, ok := ignoredSetCookieAttributes[strings.ToLower(strings.TrimSpace(name))]
	return ok
}

func validateCookieNameValue(name, value string) error {
	if name == "" {
		return ErrInvalidCookieFormat
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		if b <= 0x20 || b == 0x7f || b == ';' || b == '=' {
			return ErrInvalidCookieFormat
		}
	}
	for i := 0; i < len(value); i++ {
		b := value[i]
		if b < 0x20 || b == 0x7f {
			return ErrInvalidCookieFormat
		}
	}
	return nil
}

func buildDefaultScopedCookie(name, value string) StoredCookie {
	if _, isGoogle := googleDomainCookies[name]; isGoogle {
		return normalizeStoredCookie(StoredCookie{
			Name:     name,
			Value:    value,
			Domain:   googleCookieDomain,
			HostOnly: false,
			Path:     "/",
			Secure:   strings.HasPrefix(name, "__Secure-") || strings.HasPrefix(name, "__Host-"),
		})
	}
	return normalizeStoredCookie(StoredCookie{
		Name:     name,
		Value:    value,
		Domain:   flowCookieHost,
		HostOnly: true,
		Path:     "/",
		Secure:   true,
	})
}

func normalizeStoredCookie(c StoredCookie) StoredCookie {
	c.Name = strings.TrimSpace(c.Name)
	c.Domain = strings.ToLower(strings.TrimSpace(c.Domain))
	c.Path = normalizeCookiePath(c.Path)
	c.SameSite = normalizeSameSite(c.SameSite)

	if strings.HasPrefix(c.Name, "__Secure-") {
		c.Secure = true
	}
	if strings.HasPrefix(c.Name, "__Host-") {
		c.Secure = true
		c.HostOnly = true
		c.Path = "/"
		c.Domain = strings.TrimPrefix(c.Domain, ".")
	}
	if c.HostOnly {
		c.Domain = strings.TrimPrefix(c.Domain, ".")
	}
	if c.SameSite == "None" && !c.Secure {
		c.SameSite = ""
	}
	if c.Expires < 0 {
		c.Expires = 0
	}
	return c
}

func normalizeCookiePath(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" || !strings.HasPrefix(trimmed, "/") {
		return "/"
	}
	return trimmed
}

func normalizeSameSite(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "none", "no_restriction":
		return "None"
	case "lax":
		return "Lax"
	case "strict":
		return "Strict"
	default:
		return ""
	}
}

func parseUnixFloat(v float64) int64 {
	if math.IsNaN(v) || math.IsInf(v, 0) || v <= 0 {
		return 0
	}
	return int64(v)
}

type cookieIdentity struct {
	name   string
	domain string
	path   string
}

func identityOf(c StoredCookie) cookieIdentity {
	return cookieIdentity{
		name:   c.Name,
		domain: strings.TrimPrefix(strings.ToLower(strings.TrimSpace(c.Domain)), "."),
		path:   normalizeCookiePath(c.Path),
	}
}

func deduplicateCookies(cookies []StoredCookie) []StoredCookie {
	if len(cookies) <= 1 {
		return cookies
	}
	indexByID := make(map[cookieIdentity]int, len(cookies))
	out := make([]StoredCookie, 0, len(cookies))
	for _, c := range cookies {
		id := identityOf(c)
		if idx, exists := indexByID[id]; exists {
			out[idx] = c
			continue
		}
		indexByID[id] = len(out)
		out = append(out, c)
	}
	return out
}

func matchCookiesForURL(cookies []StoredCookie, targetURL string, now time.Time) []StoredCookie {
	parsed, err := url.Parse(strings.TrimSpace(targetURL))
	if err != nil || parsed.Hostname() == "" {
		return nil
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()
	reqHost := strings.ToLower(parsed.Hostname())
	reqPath := parsed.Path
	if reqPath == "" {
		reqPath = "/"
	}
	isHTTPS := strings.EqualFold(parsed.Scheme, "https")

	var matched []StoredCookie
	for _, c := range cookies {
		if c.Name == "" || c.Value == "" {
			continue
		}
		if c.Secure && !isHTTPS {
			continue
		}
		if c.Expires > 0 && c.Expires <= nowUnix {
			continue
		}
		if !domainMatches(reqHost, c.Domain, c.HostOnly) {
			continue
		}
		if !pathMatches(reqPath, normalizeCookiePath(c.Path)) {
			continue
		}
		matched = append(matched, c)
	}

	slices.SortStableFunc(matched, func(a, b StoredCookie) int {
		la := len(normalizeCookiePath(a.Path))
		lb := len(normalizeCookiePath(b.Path))
		if la > lb {
			return -1
		}
		if la < lb {
			return 1
		}
		return 0
	})
	return matched
}

func domainMatches(reqHost, cookieDomain string, hostOnly bool) bool {
	dom := strings.ToLower(strings.TrimSpace(cookieDomain))
	if dom == "" {
		return false
	}
	bare := strings.TrimPrefix(dom, ".")
	if bare == "" {
		return false
	}
	if hostOnly {
		return reqHost == bare
	}
	return reqHost == bare || strings.HasSuffix(reqHost, "."+bare)
}

func pathMatches(reqPath, cookiePath string) bool {
	if reqPath == cookiePath {
		return true
	}
	if !strings.HasPrefix(reqPath, cookiePath) {
		return false
	}
	if strings.HasSuffix(cookiePath, "/") {
		return true
	}
	return len(reqPath) > len(cookiePath) && reqPath[len(cookiePath)] == '/'
}

// CookieHeaderForURL 返回匹配目标 URL 的 Cookie 请求头值（按路径长度降序稳定排列）。
func CookieHeaderForURL(cookies []StoredCookie, targetURL string, now time.Time) string {
	matched := matchCookiesForURL(cookies, targetURL, now)
	if len(matched) == 0 {
		return ""
	}
	parts := make([]string, 0, len(matched))
	for _, c := range matched {
		parts = append(parts, c.Name+"="+c.Value)
	}
	return strings.Join(parts, "; ")
}

// ValidateRequiredCookies 校验针对 flow.google.com 的必需 Flow 会话与 Google 账号 Cookie 是否齐备且未过期。
func ValidateRequiredCookies(cookies []StoredCookie, now time.Time) error {
	matched := matchCookiesForURL(cookies, flowValidationURL, now)
	var hasFlowSession, hasGoogleAccount bool
	for _, c := range matched {
		if _, ok := requiredFlowSessionCookies[c.Name]; ok {
			hasFlowSession = true
		}
		if _, ok := requiredGoogleAccountCookies[c.Name]; ok {
			hasGoogleAccount = true
		}
	}
	switch {
	case !hasFlowSession && !hasGoogleAccount:
		return fmt.Errorf("%w: missing Flow session cookie (__Secure-OSID or OSID) and Google account cookie (e.g. SID, __Secure-1PSID)", ErrMissingRequiredCookies)
	case !hasFlowSession:
		return fmt.Errorf("%w: missing Flow session cookie (__Secure-OSID or OSID)", ErrMissingRequiredCookies)
	case !hasGoogleAccount:
		return fmt.Errorf("%w: missing Google account cookie (e.g. SID, HSID, __Secure-1PSID)", ErrMissingRequiredCookies)
	default:
		return nil
	}
}

// ApplySetCookies 将 HTTP 响应中的 Set-Cookie 头部应用到已有 Cookie 集合，支持新增、更新与删除。
func ApplySetCookies(existing []StoredCookie, setCookies []*http.Cookie, defaultDomain string, now time.Time) []StoredCookie {
	out := slices.Clone(existing)
	if len(setCookies) == 0 {
		return out
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	cleanDefaultDomain := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(defaultDomain), "."))
	if cleanDefaultDomain == "" {
		cleanDefaultDomain = flowCookieHost
	}

	for _, sc := range setCookies {
		if sc == nil || strings.TrimSpace(sc.Name) == "" {
			continue
		}
		rawDom := strings.ToLower(strings.TrimSpace(sc.Domain))
		var (
			domain   string
			hostOnly bool
		)
		if rawDom == "" {
			domain = cleanDefaultDomain
			hostOnly = true
		} else {
			domain = "." + strings.TrimPrefix(rawDom, ".")
			hostOnly = false
		}

		path := normalizeCookiePath(sc.Path)
		deleted := sc.MaxAge < 0 || (!sc.Expires.IsZero() && !sc.Expires.After(now))

		var expiresUnix int64
		if sc.MaxAge > 0 {
			expiresUnix = now.Add(time.Duration(sc.MaxAge) * time.Second).Unix()
		} else if !sc.Expires.IsZero() {
			expiresUnix = sc.Expires.Unix()
		}

		updated := normalizeStoredCookie(StoredCookie{
			Name:     sc.Name,
			Value:    sc.Value,
			Domain:   domain,
			HostOnly: hostOnly,
			Path:     path,
			Secure:   sc.Secure,
			HTTPOnly: sc.HttpOnly,
			SameSite: httpSameSiteString(sc.SameSite),
			Expires:  expiresUnix,
		})
		targetID := identityOf(updated)

		if deleted {
			out = slices.DeleteFunc(out, func(c StoredCookie) bool {
				return identityOf(c) == targetID
			})
			continue
		}

		if err := validateCookieNameValue(updated.Name, updated.Value); err != nil {
			continue
		}

		replaced := false
		for i := range out {
			if identityOf(out[i]) == targetID {
				out[i] = updated
				replaced = true
				break
			}
		}
		if !replaced {
			out = append(out, updated)
		}
	}
	return out
}

func httpSameSiteString(mode http.SameSite) string {
	switch mode {
	case http.SameSiteLaxMode:
		return "Lax"
	case http.SameSiteStrictMode:
		return "Strict"
	case http.SameSiteNoneMode:
		return "None"
	default:
		return ""
	}
}
