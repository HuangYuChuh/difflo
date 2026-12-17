package libtv

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// DefaultScopes 是 LibTV 官方 Remote MCP OAuth 2.1 授权所需的最小权限集。
	DefaultScopes = "libtv:account:read libtv:project:read libtv:project:write libtv:media:write libtv:task:write libtv:export:write"

	wellKnownProtectedResourcePath = "/.well-known/oauth-protected-resource"
	wellKnownOAuthPath             = "/.well-known/oauth-authorization-server"
	vaultKeyPrefix                 = "libtv/oauth/"
	defaultRefreshSkew             = 60 * time.Second
	maxOAuthRespBytes              = 1 << 20
)

var (
	ErrMissingVault      = errors.New("libtv oauth: vault is required")
	ErrTokenMissing      = errors.New("libtv oauth: token bundle not found")
	ErrTokenExpired      = errors.New("libtv oauth: access token expired and refresh unavailable")
	ErrInvalidOAuthInput = errors.New("libtv oauth: invalid oauth parameter")
)

// ProtectedResourceMetadata 描述 RFC 9728 /.well-known/oauth-protected-resource 元数据。
type ProtectedResourceMetadata struct {
	Resource               string   `json:"resource"`
	AuthorizationServers   []string `json:"authorization_servers"`
	ScopesSupported        []string `json:"scopes_supported,omitempty"`
	BearerMethodsSupported []string `json:"bearer_methods_supported,omitempty"`
}

// AuthServerMetadata 描述 RFC 8414 /.well-known/oauth-authorization-server 元数据。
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

// DCRRequest 描述 OAuth 2.0 Dynamic Client Registration (RFC 7591) 请求载荷。
type DCRRequest struct {
	ClientName              string   `json:"client_name"`
	RedirectURIs            []string `json:"redirect_uris"`
	GrantTypes              []string `json:"grant_types,omitempty"`
	ResponseTypes           []string `json:"response_types,omitempty"`
	TokenEndpointAuthMethod string   `json:"token_endpoint_auth_method,omitempty"`
	Scope                   string   `json:"scope,omitempty"`
}

// DCRResponse 描述动态客户端注册响应，ClientSecret 受 SecretString 脱敏保护。
type DCRResponse struct {
	ClientID     string             `json:"client_id"`
	ClientSecret vault.SecretString `json:"client_secret,omitempty"`
	ClientName   string             `json:"client_name,omitempty"`
	RedirectURIs []string           `json:"redirect_uris,omitempty"`
}

// PKCEPair 保存 PKCE S256 校验对；Verifier 在日志与序列化中自动脱敏。
type PKCEPair struct {
	Verifier  vault.SecretString
	Challenge string
	Method    string
}

// TokenBundle 保存单个账号的 OAuth 2.1 凭据包。
// 敏感字段均使用 vault.SecretString 包装，防止日志或 JSON 意外泄露明文。
type TokenBundle struct {
	AccessToken   vault.SecretString `json:"access_token"`
	RefreshToken  vault.SecretString `json:"refresh_token,omitempty"`
	TokenType     string             `json:"token_type,omitempty"`
	Scope         string             `json:"scope,omitempty"`
	ClientID      string             `json:"client_id,omitempty"`
	ClientSecret  vault.SecretString `json:"client_secret,omitempty"`
	TokenEndpoint string             `json:"token_endpoint,omitempty"`
	Resource      string             `json:"resource,omitempty"`
	ExpiresAt     time.Time          `json:"expires_at"`
}

type tokenBundleRecord struct {
	AccessToken   string    `json:"access_token"`
	RefreshToken  string    `json:"refresh_token,omitempty"`
	TokenType     string    `json:"token_type,omitempty"`
	Scope         string    `json:"scope,omitempty"`
	ClientID      string    `json:"client_id,omitempty"`
	ClientSecret  string    `json:"client_secret,omitempty"`
	TokenEndpoint string    `json:"token_endpoint,omitempty"`
	Resource      string    `json:"resource,omitempty"`
	ExpiresAt     time.Time `json:"expires_at"`
}

type tokenResponseJSON struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	Scope        string `json:"scope"`
	ExpiresIn    int64  `json:"expires_in"`
	Error        string `json:"error"`
	ErrorDesc    string `json:"error_description"`
}

// OAuthClient 管理 LibTV OAuth 2.1 元数据发现、DCR、PKCE、Vault 加密存取与自动刷新。
type OAuthClient struct {
	httpClient  *http.Client
	vault       vault.Vault
	clock       func() time.Time
	refreshSkew time.Duration

	mu        sync.Mutex
	accountMu map[string]*sync.Mutex
}

// NewOAuthClient 创建 OAuth 2.1 客户端。
func NewOAuthClient(v vault.Vault, httpClient *http.Client, clock func() time.Time) *OAuthClient {
	if httpClient == nil {
		httpClient = newDefaultHTTPClient(30 * time.Second)
	}
	if clock == nil {
		clock = time.Now
	}
	return &OAuthClient{
		httpClient:  httpClient,
		vault:       v,
		clock:       clock,
		refreshSkew: defaultRefreshSkew,
		accountMu:   make(map[string]*sync.Mutex),
	}
}

// GeneratePKCEPair 生成符合 RFC 7636 的 S256 PKCE code_verifier 与 code_challenge。
func GeneratePKCEPair() (PKCEPair, error) {
	buf := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return PKCEPair{}, fmt.Errorf("libtv oauth: generate pkce entropy: %s", vault.Redact(err.Error()))
	}
	verifier := base64.RawURLEncoding.EncodeToString(buf)
	sum := sha256.Sum256([]byte(verifier))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	return PKCEPair{
		Verifier:  vault.NewSecretString(verifier),
		Challenge: challenge,
		Method:    "S256",
	}, nil
}

// BuildAuthorizeURL 根据发现的授权元数据与 PKCE 参数构造 OAuth 2.1 授权跳转地址。
func BuildAuthorizeURL(
	meta AuthServerMetadata,
	clientID string,
	redirectURI string,
	state string,
	scope string,
	pkce PKCEPair,
) (string, error) {
	endpoint := strings.TrimSpace(meta.AuthorizationEndpoint)
	if endpoint == "" {
		return "", fmt.Errorf("%w: authorization_endpoint is required", ErrInvalidOAuthInput)
	}
	parsed, err := url.Parse(endpoint)
	if err != nil || (parsed.Scheme != "https" && parsed.Scheme != "http") || parsed.Host == "" {
		return "", fmt.Errorf("%w: invalid authorization_endpoint", ErrInvalidOAuthInput)
	}
	if strings.TrimSpace(clientID) == "" {
		return "", fmt.Errorf("%w: client_id is required", ErrInvalidOAuthInput)
	}
	if strings.TrimSpace(redirectURI) == "" {
		return "", fmt.Errorf("%w: redirect_uri is required", ErrInvalidOAuthInput)
	}
	if parsedRedirect, err := url.Parse(strings.TrimSpace(redirectURI)); err != nil || parsedRedirect.Scheme == "" || ((parsedRedirect.Scheme == "http" || parsedRedirect.Scheme == "https") && parsedRedirect.Host == "") {
		return "", fmt.Errorf("%w: invalid redirect_uri", ErrInvalidOAuthInput)
	}
	if strings.TrimSpace(pkce.Challenge) == "" {
		return "", fmt.Errorf("%w: pkce challenge is required", ErrInvalidOAuthInput)
	}
	method := strings.TrimSpace(pkce.Method)
	if method == "" {
		method = "S256"
	}
	if method != "S256" {
		return "", fmt.Errorf("%w: unsupported pkce method %q", ErrInvalidOAuthInput, method)
	}
	if strings.TrimSpace(scope) == "" {
		scope = DefaultScopes
	}

	q := parsed.Query()
	q.Set("response_type", "code")
	q.Set("client_id", strings.TrimSpace(clientID))
	q.Set("redirect_uri", strings.TrimSpace(redirectURI))
	q.Set("code_challenge", strings.TrimSpace(pkce.Challenge))
	q.Set("code_challenge_method", method)
	q.Set("scope", strings.TrimSpace(scope))
	if strings.TrimSpace(state) != "" {
		q.Set("state", strings.TrimSpace(state))
	}
	if res := strings.TrimSpace(meta.Resource); res != "" {
		q.Set("resource", res)
	}
	parsed.RawQuery = q.Encode()
	return parsed.String(), nil
}

// DiscoverMetadata 支持标准 MCP OAuth 2.1 发现链路：优先探测 RFC 9728 /.well-known/oauth-protected-resource，
// 再按授权服务器发行方拉取 RFC 8414 /.well-known/oauth-authorization-server（若上游未暴露 RFC 9728 则平滑回退同源发现）。
func (c *OAuthClient) DiscoverMetadata(ctx context.Context, baseURL string) (AuthServerMetadata, error) {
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

	prm, matchedRoot, hasPRM, prmErr := c.discoverProtectedResource(ctx, origin, cleanPath)
	if prmErr != nil {
		return AuthServerMetadata{}, prmErr
	}
	if hasPRM && len(prm.AuthorizationServers) > 0 {
		validatedResource, resErr := validatePRMResource(prm.Resource, canonicalResource, origin, matchedRoot)
		if resErr != nil {
			return AuthServerMetadata{}, resErr
		}
		issuerURL, issuerErr := selectAuthorizationServer(prm.AuthorizationServers, requireHTTPS)
		if issuerErr != nil {
			return AuthServerMetadata{}, issuerErr
		}
		meta, asErr := c.discoverAuthServerFromIssuer(ctx, issuerURL, requireHTTPS)
		if asErr != nil {
			return AuthServerMetadata{}, asErr
		}
		meta.Resource = validatedResource
		return meta, nil
	}

	candidates := []string{origin + wellKnownOAuthPath}
	if cleanPath != "" {
		candidates = append(candidates,
			origin+wellKnownOAuthPath+cleanPath,
			origin+cleanPath+wellKnownOAuthPath,
		)
	}
	meta, err := c.fetchFirstAuthServerMetadata(ctx, candidates, requireHTTPS, "")
	if err != nil {
		return AuthServerMetadata{}, err
	}
	if strings.TrimSpace(meta.Resource) == "" && cleanPath != "" {
		meta.Resource = canonicalResource
	}
	return meta, nil
}

func (c *OAuthClient) discoverProtectedResource(
	ctx context.Context,
	origin string,
	cleanPath string,
) (ProtectedResourceMetadata, bool, bool, error) {
	type prmCandidate struct {
		url    string
		isRoot bool
	}
	var candidates []prmCandidate
	if cleanPath != "" {
		candidates = append(candidates, prmCandidate{url: origin + wellKnownProtectedResourcePath + cleanPath, isRoot: false})
	}
	candidates = append(candidates, prmCandidate{url: origin + wellKnownProtectedResourcePath, isRoot: true})

	for _, candidate := range candidates {
		status, body, err := c.getDiscoveryJSON(ctx, candidate.url)
		if err != nil {
			return ProtectedResourceMetadata{}, false, false, err
		}
		if status < 200 || status >= 300 {
			continue
		}
		var prm ProtectedResourceMetadata
		if err := json.Unmarshal(body, &prm); err != nil {
			continue
		}
		if len(prm.AuthorizationServers) > 0 || strings.TrimSpace(prm.Resource) != "" {
			return prm, candidate.isRoot, true, nil
		}
	}
	return ProtectedResourceMetadata{}, false, false, nil
}

func validatePRMResource(rawPRMResource, canonicalResource, origin string, matchedRoot bool) (string, error) {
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
	if normalized == canonicalResource || (matchedRoot && normalized == origin) {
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

func (c *OAuthClient) discoverAuthServerFromIssuer(ctx context.Context, issuer *url.URL, requireHTTPS bool) (AuthServerMetadata, error) {
	asOrigin := (&url.URL{Scheme: strings.ToLower(issuer.Scheme), Host: strings.ToLower(issuer.Host)}).String()
	asPath := strings.TrimRight(issuer.Path, "/")
	expectedIssuer := (&url.URL{
		Scheme: strings.ToLower(issuer.Scheme),
		Host:   strings.ToLower(issuer.Host),
		Path:   asPath,
	}).String()
	var candidates []string
	if asPath != "" {
		candidates = append(candidates,
			asOrigin+wellKnownOAuthPath+asPath,
			asOrigin+asPath+wellKnownOAuthPath,
		)
	}
	candidates = append(candidates, asOrigin+wellKnownOAuthPath)
	return c.fetchFirstAuthServerMetadata(ctx, candidates, requireHTTPS, expectedIssuer)
}

func (c *OAuthClient) fetchFirstAuthServerMetadata(
	ctx context.Context,
	candidates []string,
	requireHTTPS bool,
	expectedIssuer string,
) (AuthServerMetadata, error) {
	var lastStatusErr error
	for _, discoveryURL := range candidates {
		status, body, err := c.getDiscoveryJSON(ctx, discoveryURL)
		if err != nil {
			return AuthServerMetadata{}, err
		}
		if status < 200 || status >= 300 {
			lastStatusErr = fmt.Errorf("libtv oauth: discovery returned status %d: %s", status, vault.Redact(string(body)))
			continue
		}
		var meta AuthServerMetadata
		if err := json.Unmarshal(body, &meta); err != nil {
			return AuthServerMetadata{}, fmt.Errorf("libtv oauth: decode metadata: %s", vault.Redact(err.Error()))
		}
		if err := validateAuthServerMetadata(meta, requireHTTPS, expectedIssuer); err != nil {
			return AuthServerMetadata{}, err
		}
		return meta, nil
	}
	if lastStatusErr != nil {
		return AuthServerMetadata{}, lastStatusErr
	}
	return AuthServerMetadata{}, fmt.Errorf("%w: empty discovery candidates", ErrInvalidOAuthInput)
}

func validateAuthServerMetadata(meta AuthServerMetadata, requireHTTPS bool, expectedIssuer string) error {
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

func (c *OAuthClient) getDiscoveryJSON(ctx context.Context, discoveryURL string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, discoveryURL, nil)
	if err != nil {
		return 0, nil, fmt.Errorf("libtv oauth: build discovery request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return 0, nil, fmt.Errorf("libtv oauth: discovery request failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return 0, nil, fmt.Errorf("libtv oauth: read discovery body: %s", vault.Redact(err.Error()))
	}
	return resp.StatusCode, body, nil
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

// RegisterClient 执行 OAuth 2.0 Dynamic Client Registration (DCR)。
func (c *OAuthClient) RegisterClient(ctx context.Context, registrationEndpoint string, reqBody DCRRequest) (DCRResponse, error) {
	endpoint := strings.TrimSpace(registrationEndpoint)
	if endpoint == "" {
		return DCRResponse{}, fmt.Errorf("%w: registration_endpoint is required", ErrInvalidOAuthInput)
	}
	if strings.TrimSpace(reqBody.ClientName) == "" || len(reqBody.RedirectURIs) == 0 {
		return DCRResponse{}, fmt.Errorf("%w: client_name and redirect_uris are required", ErrInvalidOAuthInput)
	}
	if len(reqBody.GrantTypes) == 0 {
		reqBody.GrantTypes = []string{"authorization_code", "refresh_token"}
	}
	if len(reqBody.ResponseTypes) == 0 {
		reqBody.ResponseTypes = []string{"code"}
	}
	if reqBody.TokenEndpointAuthMethod == "" {
		reqBody.TokenEndpointAuthMethod = "none"
	}
	if reqBody.Scope == "" {
		reqBody.Scope = DefaultScopes
	}

	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return DCRResponse{}, fmt.Errorf("libtv oauth: encode dcr request: %s", vault.Redact(err.Error()))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return DCRResponse{}, fmt.Errorf("libtv oauth: build dcr request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return DCRResponse{}, fmt.Errorf("libtv oauth: dcr request failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return DCRResponse{}, fmt.Errorf("libtv oauth: read dcr body: %s", vault.Redact(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DCRResponse{}, fmt.Errorf("libtv oauth: dcr returned status %d: %s", resp.StatusCode, vault.Redact(string(body)))
	}

	var parsed struct {
		ClientID     string   `json:"client_id"`
		ClientSecret string   `json:"client_secret"`
		ClientName   string   `json:"client_name"`
		RedirectURIs []string `json:"redirect_uris"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return DCRResponse{}, fmt.Errorf("libtv oauth: decode dcr response: %s", vault.Redact(err.Error()))
	}
	if strings.TrimSpace(parsed.ClientID) == "" {
		return DCRResponse{}, fmt.Errorf("%w: dcr response missing client_id", ErrInvalidOAuthInput)
	}
	return DCRResponse{
		ClientID:     parsed.ClientID,
		ClientSecret: vault.NewSecretString(parsed.ClientSecret),
		ClientName:   parsed.ClientName,
		RedirectURIs: parsed.RedirectURIs,
	}, nil
}

// ExchangeCode 使用授权码与 PKCE code_verifier 换取 TokenBundle。
func (c *OAuthClient) ExchangeCode(
	ctx context.Context,
	tokenEndpoint string,
	clientID string,
	clientSecret vault.SecretString,
	code string,
	redirectURI string,
	pkceVerifier vault.SecretString,
) (TokenBundle, error) {
	return c.ExchangeCodeWithResource(ctx, tokenEndpoint, clientID, clientSecret, code, redirectURI, pkceVerifier, "")
}

// ExchangeCodeWithResource 使用授权码、PKCE code_verifier 与可选 RFC 8707 resource 指示符换取 TokenBundle。
func (c *OAuthClient) ExchangeCodeWithResource(
	ctx context.Context,
	tokenEndpoint string,
	clientID string,
	clientSecret vault.SecretString,
	code string,
	redirectURI string,
	pkceVerifier vault.SecretString,
	resource string,
) (TokenBundle, error) {
	if strings.TrimSpace(tokenEndpoint) == "" || strings.TrimSpace(code) == "" {
		return TokenBundle{}, fmt.Errorf("%w: token_endpoint and code are required", ErrInvalidOAuthInput)
	}
	cleanRes := strings.TrimSpace(resource)
	form := url.Values{}
	form.Set("grant_type", "authorization_code")
	form.Set("code", strings.TrimSpace(code))
	form.Set("redirect_uri", strings.TrimSpace(redirectURI))
	form.Set("client_id", strings.TrimSpace(clientID))
	if cleanRes != "" {
		form.Set("resource", cleanRes)
	}
	if !pkceVerifier.IsEmpty() {
		form.Set("code_verifier", pkceVerifier.Expose())
	}
	if !clientSecret.IsEmpty() {
		form.Set("client_secret", clientSecret.Expose())
	}
	bundle, err := c.postTokenForm(ctx, tokenEndpoint, clientID, clientSecret, form)
	if err != nil {
		return TokenBundle{}, err
	}
	bundle.Resource = cleanRes
	return bundle, nil
}
