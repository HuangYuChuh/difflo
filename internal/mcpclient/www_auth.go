package mcpclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	wellKnownProtectedResourcePath = "/.well-known/oauth-protected-resource"
	wellKnownOAuthPath             = "/.well-known/oauth-authorization-server"
	wellKnownOIDCPath              = "/.well-known/openid-configuration"
	maxOAuthRespBytes              = 1 << 20
)

// ProtectedResourceMetadata 描述 RFC 9728 /.well-known/oauth-protected-resource 元数据。
type ProtectedResourceMetadata struct {
	Resource               string   `json:"resource"`
	AuthorizationServers   []string `json:"authorization_servers"`
	ScopesSupported        []string `json:"scopes_supported,omitempty"`
	BearerMethodsSupported []string `json:"bearer_methods_supported,omitempty"`
}

// AuthServerMetadata 描述 RFC 8414 / OIDC 授权服务器发现元数据。
type AuthServerMetadata struct {
	Issuer                        string   `json:"issuer"`
	AuthorizationEndpoint         string   `json:"authorization_endpoint"`
	TokenEndpoint                 string   `json:"token_endpoint"`
	RegistrationEndpoint          string   `json:"registration_endpoint,omitempty"`
	RevocationEndpoint            string   `json:"revocation_endpoint,omitempty"`
	Resource                      string   `json:"resource,omitempty"`
	ScopesSupported               []string `json:"scopes_supported,omitempty"`
	ResponseTypesSupported        []string `json:"response_types_supported,omitempty"`
	GrantTypesSupported           []string `json:"grant_types_supported,omitempty"`
	CodeChallengeMethodsSupported []string `json:"code_challenge_methods_supported,omitempty"`
}

// ParseWWWAuthenticateResourceMetadata 解析 RFC 7235 WWW-Authenticate: Bearer resource_metadata=... 挑战头，
// 兼容带引号与无引号格式，并强制校验与 mcpEndpoint 同源以阻断跨源 SSRF。
func ParseWWWAuthenticateResourceMetadata(headerValues []string, mcpEndpoint string) (string, error) {
	epURL, err := parseOAuthBaseURL(mcpEndpoint)
	if err != nil {
		return "", err
	}
	expectedScheme := strings.ToLower(epURL.Scheme)
	expectedHost := strings.ToLower(epURL.Host)

	for _, rawHeader := range headerValues {
		val, found, parseErr := extractBearerParam(rawHeader, "resource_metadata")
		if parseErr != nil {
			return "", parseErr
		}
		if !found {
			continue
		}
		rmURL, urlErr := parseOAuthBaseURL(val)
		if urlErr != nil {
			return "", fmt.Errorf("%w: invalid resource_metadata url", ErrInvalidOAuthInput)
		}
		if !strings.EqualFold(rmURL.Scheme, expectedScheme) || !strings.EqualFold(rmURL.Host, expectedHost) {
			return "", fmt.Errorf(
				"%w: cross-origin resource_metadata %q does not match endpoint origin %s://%s",
				ErrInvalidOAuthInput,
				vault.Redact(rmURL.String()),
				expectedScheme,
				expectedHost,
			)
		}
		return rmURL.String(), nil
	}
	return "", nil
}

func extractBearerParam(header string, targetKey string) (string, bool, error) {
	s := strings.TrimSpace(header)
	for len(s) > 0 {
		schemeEnd := strings.IndexAny(s, " \t,")
		if schemeEnd < 0 {
			break
		}
		scheme := s[:schemeEnd]
		rest := strings.TrimLeft(s[schemeEnd:], " \t")
		if rest == "" || rest[0] == ',' {
			if len(rest) > 0 {
				s = strings.TrimSpace(rest[1:])
				continue
			}
			break
		}

		isBearer := strings.EqualFold(scheme, "Bearer")
		pos := 0
		for pos < len(rest) {
			for pos < len(rest) && (rest[pos] == ' ' || rest[pos] == '\t' || rest[pos] == ',') {
				pos++
			}
			if pos >= len(rest) {
				break
			}
			nextSpace := strings.IndexAny(rest[pos:], " \t=,")
			if nextSpace > 0 && pos+nextSpace < len(rest) && (rest[pos+nextSpace] == ' ' || rest[pos+nextSpace] == '\t') {
				afterToken := strings.TrimLeft(rest[pos+nextSpace:], " \t")
				if afterToken == "" || afterToken[0] != '=' {
					break
				}
			}

			eqIdx := strings.IndexByte(rest[pos:], '=')
			if eqIdx <= 0 {
				commaIdx := strings.IndexByte(rest[pos:], ',')
				if commaIdx < 0 {
					pos = len(rest)
					break
				}
				pos += commaIdx + 1
				continue
			}

			paramName := strings.TrimSpace(rest[pos : pos+eqIdx])
			pos += eqIdx + 1
			for pos < len(rest) && (rest[pos] == ' ' || rest[pos] == '\t') {
				pos++
			}
			if pos >= len(rest) {
				if isBearer && strings.EqualFold(paramName, targetKey) {
					return "", false, fmt.Errorf("%w: empty %s parameter", ErrInvalidOAuthInput, targetKey)
				}
				break
			}

			var paramVal string
			if rest[pos] == '"' {
				pos++
				var b strings.Builder
				closed := false
				for pos < len(rest) {
					ch := rest[pos]
					if ch == '\\' {
						pos++
						if pos >= len(rest) {
							return "", false, fmt.Errorf("%w: unterminated escape in WWW-Authenticate", ErrInvalidOAuthInput)
						}
						b.WriteByte(rest[pos])
						pos++
						continue
					}
					if ch == '"' {
						closed = true
						pos++
						break
					}
					b.WriteByte(ch)
					pos++
				}
				if !closed {
					return "", false, fmt.Errorf("%w: unterminated quoted-string in WWW-Authenticate", ErrInvalidOAuthInput)
				}
				paramVal = b.String()
			} else {
				end := pos
				for end < len(rest) && rest[end] != ',' && rest[end] != ';' && rest[end] != ' ' && rest[end] != '\t' {
					end++
				}
				paramVal = rest[pos:end]
				pos = end
			}

			if isBearer && strings.EqualFold(paramName, targetKey) {
				trimmedVal := strings.TrimSpace(paramVal)
				if trimmedVal == "" {
					return "", false, fmt.Errorf("%w: empty %s value", ErrInvalidOAuthInput, targetKey)
				}
				return trimmedVal, true, nil
			}

			for pos < len(rest) && (rest[pos] == ' ' || rest[pos] == '\t' || rest[pos] == ';') {
				pos++
			}
			if pos < len(rest) && rest[pos] == ',' {
				pos++
			}
		}
		s = strings.TrimSpace(rest[pos:])
	}
	return "", false, nil
}

// DiscoverMetadata 执行标准 MCP OAuth 2.1 元数据发现（RFC 9728 -> RFC 8414 / OIDC -> 401 WWW-Authenticate 回退）。
func (c *OAuthClient) DiscoverMetadata(ctx context.Context, baseURL string) (AuthServerMetadata, error) {
	return c.DiscoverMetadataWithChallenge(ctx, baseURL, nil)
}

// DiscoverMetadataWithChallenge 支持结合上游 401 WWW-Authenticate 挑战头执行 OAuth 2.1 元数据发现。
func (c *OAuthClient) DiscoverMetadataWithChallenge(
	ctx context.Context,
	baseURL string,
	wwwAuthHeaders []string,
) (AuthServerMetadata, error) {
	parsed, err := parseOAuthBaseURL(baseURL)
	if err != nil {
		return AuthServerMetadata{}, err
	}
	requireHTTPS := strings.EqualFold(parsed.Scheme, "https")
	origin := (&url.URL{Scheme: strings.ToLower(parsed.Scheme), Host: strings.ToLower(parsed.Host)}).String()
	cleanPath := strings.TrimRight(parsed.Path, "/")
	canonicalResource := (&url.URL{
		Scheme: strings.ToLower(parsed.Scheme),
		Host:   strings.ToLower(parsed.Host),
		Path:   cleanPath,
	}).String()

	var challengePRMURL string
	if len(wwwAuthHeaders) > 0 {
		challengePRMURL, err = ParseWWWAuthenticateResourceMetadata(wwwAuthHeaders, baseURL)
		if err != nil {
			return AuthServerMetadata{}, err
		}
	}

	prm, matchedFlexible, hasPRM, prmErr := c.discoverProtectedResource(ctx, origin, cleanPath, challengePRMURL)
	if prmErr != nil {
		return AuthServerMetadata{}, prmErr
	}
	if hasPRM && len(prm.AuthorizationServers) > 0 {
		return c.resolveMetadataFromPRM(ctx, prm, canonicalResource, origin, matchedFlexible, requireHTTPS)
	}

	candidates := buildDirectAuthServerCandidates(origin, cleanPath)
	meta, directErr := c.fetchFirstAuthServerMetadata(ctx, candidates, requireHTTPS, "")
	if directErr == nil {
		if strings.TrimSpace(meta.Resource) == "" && cleanPath != "" {
			meta.Resource = canonicalResource
		}
		return meta, nil
	}
	if errors_isSecurityViolation(directErr) {
		return AuthServerMetadata{}, directErr
	}

	if challengePRMURL == "" {
		probedPRMURL, probeErr := c.probeEndpointWWWAuthenticate(ctx, baseURL)
		if probeErr != nil {
			return AuthServerMetadata{}, probeErr
		}
		if probedPRMURL != "" {
			prm2, flex2, hasPRM2, err2 := c.discoverProtectedResource(ctx, origin, cleanPath, probedPRMURL)
			if err2 != nil {
				return AuthServerMetadata{}, err2
			}
			if hasPRM2 && len(prm2.AuthorizationServers) > 0 {
				return c.resolveMetadataFromPRM(ctx, prm2, canonicalResource, origin, flex2, requireHTTPS)
			}
		}
	}
	return AuthServerMetadata{}, directErr
}

func (c *OAuthClient) resolveMetadataFromPRM(
	ctx context.Context,
	prm ProtectedResourceMetadata,
	canonicalResource string,
	origin string,
	allowOriginMatch bool,
	requireHTTPS bool,
) (AuthServerMetadata, error) {
	validatedResource, err := validatePRMResource(prm.Resource, canonicalResource, origin, allowOriginMatch)
	if err != nil {
		return AuthServerMetadata{}, err
	}
	issuerURL, err := selectAuthorizationServer(prm.AuthorizationServers, requireHTTPS)
	if err != nil {
		return AuthServerMetadata{}, err
	}
	meta, err := c.discoverAuthServerFromIssuer(ctx, issuerURL, requireHTTPS)
	if err != nil {
		return AuthServerMetadata{}, err
	}
	meta.Resource = validatedResource
	return meta, nil
}

func (c *OAuthClient) probeEndpointWWWAuthenticate(ctx context.Context, endpointURL string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSpace(endpointURL), nil)
	if err != nil {
		return "", nil
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", nil
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusUnauthorized && resp.StatusCode != http.StatusForbidden {
		return "", nil
	}
	return ParseWWWAuthenticateResourceMetadata(resp.Header.Values("WWW-Authenticate"), endpointURL)
}

func (c *OAuthClient) discoverProtectedResource(
	ctx context.Context,
	origin string,
	cleanPath string,
	challengePRMURL string,
) (ProtectedResourceMetadata, bool, bool, error) {
	type prmCandidate struct {
		url              string
		allowOriginMatch bool
	}
	var candidates []prmCandidate
	addCandidate := func(u string, allowOrigin bool) {
		if u == "" {
			return
		}
		for _, existing := range candidates {
			if existing.url == u {
				return
			}
		}
		candidates = append(candidates, prmCandidate{url: u, allowOriginMatch: allowOrigin})
	}

	if challengePRMURL != "" {
		addCandidate(challengePRMURL, true)
	}
	if cleanPath != "" {
		addCandidate(origin+wellKnownProtectedResourcePath+cleanPath, false)
	}
	addCandidate(origin+wellKnownProtectedResourcePath, true)

	for _, candidate := range candidates {
		status, ct, body, err := c.getDiscoveryResponse(ctx, candidate.url)
		if err != nil {
			return ProtectedResourceMetadata{}, false, false, err
		}
		if status < 200 || status >= 300 || !isJSONContentType(ct) {
			continue
		}
		var prm ProtectedResourceMetadata
		if err := json.Unmarshal(body, &prm); err != nil {
			continue
		}
		if len(prm.AuthorizationServers) > 0 || strings.TrimSpace(prm.Resource) != "" {
			return prm, candidate.allowOriginMatch, true, nil
		}
	}
	return ProtectedResourceMetadata{}, false, false, nil
}

func buildDirectAuthServerCandidates(origin, cleanPath string) []string {
	var out []string
	add := func(u string) {
		if !slices.Contains(out, u) {
			out = append(out, u)
		}
	}
	add(origin + wellKnownOAuthPath)
	if cleanPath != "" {
		add(origin + wellKnownOAuthPath + cleanPath)
	}
	add(origin + wellKnownOIDCPath)
	if cleanPath != "" {
		add(origin + wellKnownOIDCPath + cleanPath)
		add(origin + cleanPath + wellKnownOIDCPath)
		add(origin + cleanPath + wellKnownOAuthPath)
	}
	return out
}

func (c *OAuthClient) discoverAuthServerFromIssuer(ctx context.Context, issuer *url.URL, requireHTTPS bool) (AuthServerMetadata, error) {
	asOrigin := (&url.URL{Scheme: strings.ToLower(issuer.Scheme), Host: strings.ToLower(issuer.Host)}).String()
	asPath := strings.TrimRight(issuer.Path, "/")
	expectedIssuer := (&url.URL{
		Scheme: strings.ToLower(issuer.Scheme),
		Host:   strings.ToLower(issuer.Host),
		Path:   asPath,
	}).String()

	var candidates []string
	add := func(u string) {
		if !slices.Contains(candidates, u) {
			candidates = append(candidates, u)
		}
	}
	if asPath != "" {
		add(asOrigin + wellKnownOAuthPath + asPath)
		add(asOrigin + asPath + wellKnownOIDCPath)
		add(asOrigin + wellKnownOIDCPath + asPath)
		add(asOrigin + asPath + wellKnownOAuthPath)
	}
	add(asOrigin + wellKnownOAuthPath)
	add(asOrigin + wellKnownOIDCPath)
	return c.fetchFirstAuthServerMetadata(ctx, candidates, requireHTTPS, expectedIssuer)
}

type securityMetadataError struct {
	err error
}

func (e *securityMetadataError) Error() string { return e.err.Error() }
func (e *securityMetadataError) Unwrap() error { return e.err }

func errors_isSecurityViolation(err error) bool {
	var target *securityMetadataError
	return err != nil && errorAsSecurity(err, &target)
}

func errorAsSecurity(err error, target **securityMetadataError) bool {
	for err != nil {
		if se, ok := err.(*securityMetadataError); ok {
			*target = se
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

func (c *OAuthClient) fetchFirstAuthServerMetadata(
	ctx context.Context,
	candidates []string,
	requireHTTPS bool,
	expectedIssuer string,
) (AuthServerMetadata, error) {
	var lastCandidateErr error
	for _, discoveryURL := range candidates {
		status, ct, body, err := c.getDiscoveryResponse(ctx, discoveryURL)
		if err != nil {
			return AuthServerMetadata{}, err
		}
		if status < 200 || status >= 300 {
			lastCandidateErr = fmt.Errorf("mcpclient oauth: discovery %s returned status %d: %s", vault.Redact(discoveryURL), status, vault.Redact(string(body)))
			continue
		}
		if !isJSONContentType(ct) {
			lastCandidateErr = fmt.Errorf("mcpclient oauth: discovery %s returned non-json content-type %q", vault.Redact(discoveryURL), vault.Redact(ct))
			continue
		}
		var meta AuthServerMetadata
		if err := json.Unmarshal(body, &meta); err != nil {
			lastCandidateErr = fmt.Errorf("mcpclient oauth: decode metadata from %s: %s", vault.Redact(discoveryURL), vault.Redact(err.Error()))
			continue
		}
		if strings.TrimSpace(meta.AuthorizationEndpoint) == "" || strings.TrimSpace(meta.TokenEndpoint) == "" {
			lastCandidateErr = fmt.Errorf("%w: metadata missing authorization_endpoint or token_endpoint", ErrInvalidOAuthInput)
			continue
		}
		if err := ValidateAuthServerMetadata(meta, requireHTTPS, expectedIssuer); err != nil {
			return AuthServerMetadata{}, &securityMetadataError{err: err}
		}
		return meta, nil
	}
	if lastCandidateErr != nil {
		return AuthServerMetadata{}, lastCandidateErr
	}
	return AuthServerMetadata{}, fmt.Errorf("%w: empty discovery candidates", ErrInvalidOAuthInput)
}

func isJSONContentType(rawCT string) bool {
	mediaType, _, err := mime.ParseMediaType(strings.TrimSpace(rawCT))
	if err != nil {
		return false
	}
	lower := strings.ToLower(mediaType)
	return lower == "application/json" || strings.HasSuffix(lower, "+json")
}

func validatePRMResource(rawPRMResource, canonicalResource, origin string, allowOriginMatch bool) (string, error) {
	trimmed := strings.TrimSpace(rawPRMResource)
	if trimmed == "" {
		return canonicalResource, nil
	}
	parsed, err := parseOAuthBaseURL(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: invalid protected resource identifier", ErrInvalidOAuthInput)
	}
	normalized := (&url.URL{
		Scheme: strings.ToLower(parsed.Scheme),
		Host:   strings.ToLower(parsed.Host),
		Path:   strings.TrimRight(parsed.Path, "/"),
	}).String()
	if normalized == canonicalResource || (allowOriginMatch && normalized == origin) {
		return normalized, nil
	}
	return "", fmt.Errorf("%w: protected resource metadata resource %q does not match %q", ErrInvalidOAuthInput, normalized, canonicalResource)
}

func selectAuthorizationServer(servers []string, requireHTTPS bool) (*url.URL, error) {
	for _, raw := range servers {
		parsed, err := parseOAuthBaseURL(strings.TrimSpace(raw))
		if err != nil {
			continue
		}
		if requireHTTPS && !strings.EqualFold(parsed.Scheme, "https") {
			continue
		}
		return parsed, nil
	}
	return nil, fmt.Errorf("%w: protected resource metadata contains no valid authorization_servers", ErrInvalidOAuthInput)
}

// ValidateAuthServerMetadata 校验授权服务器元数据完整性、issuer 一致性及防 HTTPS 降级。
func ValidateAuthServerMetadata(meta AuthServerMetadata, requireHTTPS bool, expectedIssuer string) error {
	if strings.TrimSpace(meta.AuthorizationEndpoint) == "" || strings.TrimSpace(meta.TokenEndpoint) == "" {
		return fmt.Errorf("%w: metadata missing authorization_endpoint or token_endpoint", ErrInvalidOAuthInput)
	}
	if expectedIssuer != "" && strings.TrimSpace(meta.Issuer) != "" {
		parsedIss, err := parseOAuthBaseURL(meta.Issuer)
		if err != nil {
			return fmt.Errorf("%w: invalid metadata issuer", ErrInvalidOAuthInput)
		}
		normalizedIss := (&url.URL{
			Scheme: strings.ToLower(parsedIss.Scheme),
			Host:   strings.ToLower(parsedIss.Host),
			Path:   strings.TrimRight(parsedIss.Path, "/"),
		}).String()
		if normalizedIss != expectedIssuer {
			return fmt.Errorf("%w: metadata issuer %q does not match expected %q", ErrInvalidOAuthInput, normalizedIss, expectedIssuer)
		}
	}
	for _, endpoint := range []string{
		meta.AuthorizationEndpoint,
		meta.TokenEndpoint,
		meta.RegistrationEndpoint,
		meta.RevocationEndpoint,
	} {
		trimmed := strings.TrimSpace(endpoint)
		if trimmed == "" {
			continue
		}
		parsed, err := parseOAuthBaseURL(trimmed)
		if err != nil {
			return fmt.Errorf("%w: invalid oauth endpoint metadata", ErrInvalidOAuthInput)
		}
		if requireHTTPS && !strings.EqualFold(parsed.Scheme, "https") {
			return fmt.Errorf("%w: oauth endpoint %q must use https", ErrInvalidOAuthInput, parsed.Host)
		}
	}
	return nil
}

func (c *OAuthClient) getDiscoveryResponse(ctx context.Context, discoveryURL string) (int, string, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, discoveryURL, nil)
	if err != nil {
		return 0, "", nil, fmt.Errorf("mcpclient oauth: build discovery request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, "", nil, fmt.Errorf("mcpclient oauth: discovery request failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return 0, "", nil, fmt.Errorf("mcpclient oauth: read discovery body: %s", vault.Redact(err.Error()))
	}
	return resp.StatusCode, resp.Header.Get("Content-Type"), body, nil
}

func parseOAuthBaseURL(raw string) (*url.URL, error) {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, fmt.Errorf("%w: invalid base url", ErrInvalidOAuthInput)
	}
	if !strings.EqualFold(parsed.Scheme, "https") && !strings.EqualFold(parsed.Scheme, "http") {
		return nil, fmt.Errorf("%w: invalid base url scheme", ErrInvalidOAuthInput)
	}
	return parsed, nil
}
