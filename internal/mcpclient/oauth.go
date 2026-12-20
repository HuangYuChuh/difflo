package mcpclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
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

const defaultRefreshSkew = 60 * time.Second

var (
	ErrMissingVault      = errors.New("mcpclient oauth: vault is required")
	ErrTokenMissing      = errors.New("mcpclient oauth: token bundle not found")
	ErrLoginPending      = errors.New("mcpclient oauth: another authorization is still pending")
	ErrTokenExpired      = errors.New("mcpclient oauth: access token expired and refresh unavailable")
	ErrInvalidOAuthInput = errors.New("mcpclient oauth: invalid oauth parameter")
)

// KeyLayout 定义 OAuth 凭据在 Vault 中的键映射规则（不同键前缀拥有独立 AES-256-GCM AAD）。
type KeyLayout struct {
	TokenKey   func(accountID string) (string, error)
	PendingKey func(accountID string) (string, error)
}

// PrefixKeyLayout 构造按固定前缀拼接 accountID 的 Vault KeyLayout。
func PrefixKeyLayout(tokenPrefix, pendingPrefix string) KeyLayout {
	build := func(prefix string) func(string) (string, error) {
		return func(accountID string) (string, error) {
			trimmed := strings.TrimSpace(accountID)
			if trimmed == "" {
				return "", fmt.Errorf("%w: account_id is required", ErrInvalidOAuthInput)
			}
			return prefix + trimmed, nil
		}
	}
	return KeyLayout{
		TokenKey:   build(tokenPrefix),
		PendingKey: build(pendingPrefix),
	}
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
type TokenBundle struct {
	// RequestedScope 保留本地授权时用户同意的权限上限，刷新不会扩大授权。
	RequestedScope string             `json:"-"`
	Subject        vault.SecretString `json:"-"`
	AccessToken    vault.SecretString `json:"access_token"`
	RefreshToken   vault.SecretString `json:"refresh_token,omitempty"`
	TokenType      string             `json:"token_type,omitempty"`
	Scope          string             `json:"scope,omitempty"`
	ClientID       string             `json:"client_id,omitempty"`
	ClientSecret   vault.SecretString `json:"client_secret,omitempty"`
	TokenEndpoint  string             `json:"token_endpoint,omitempty"`
	Resource       string             `json:"resource,omitempty"`
	ExpiresAt      time.Time          `json:"expires_at"`
}

// PendingSession 保存两步式 OAuth 登录过程中的临时 PKCE/State 会话。
type PendingSession struct {
	Scope         string             `json:"scope,omitempty"`
	AccountID     string             `json:"account_id"`
	Endpoint      string             `json:"endpoint"`
	TokenEndpoint string             `json:"token_endpoint"`
	Resource      string             `json:"resource,omitempty"`
	RedirectURI   string             `json:"redirect_uri"`
	ClientID      string             `json:"client_id"`
	ClientSecret  vault.SecretString `json:"client_secret,omitempty"`
	State         string             `json:"state"`
	Verifier      vault.SecretString `json:"verifier"`
	CreatedAt     time.Time          `json:"created_at"`
}

type tokenBundleRecord struct {
	RequestedScope string    `json:"requested_scope,omitempty"`
	Subject        string    `json:"subject,omitempty"`
	AccessToken    string    `json:"access_token"`
	RefreshToken   string    `json:"refresh_token,omitempty"`
	TokenType      string    `json:"token_type,omitempty"`
	Scope          string    `json:"scope,omitempty"`
	ClientID       string    `json:"client_id,omitempty"`
	ClientSecret   string    `json:"client_secret,omitempty"`
	TokenEndpoint  string    `json:"token_endpoint,omitempty"`
	Resource       string    `json:"resource,omitempty"`
	ExpiresAt      time.Time `json:"expires_at"`
}

type pendingSessionRecord struct {
	Scope         string    `json:"scope,omitempty"`
	AccountID     string    `json:"account_id"`
	Endpoint      string    `json:"endpoint"`
	TokenEndpoint string    `json:"token_endpoint"`
	Resource      string    `json:"resource,omitempty"`
	RedirectURI   string    `json:"redirect_uri"`
	ClientID      string    `json:"client_id"`
	ClientSecret  string    `json:"client_secret,omitempty"`
	State         string    `json:"state"`
	Verifier      string    `json:"verifier"`
	CreatedAt     time.Time `json:"created_at"`
}

type tokenResponseJSON struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	TokenType    string `json:"token_type"`
	Scope        string `json:"scope"`
	ExpiresIn    int64  `json:"expires_in"`
	Error        string `json:"error"`
}

// OAuthConfig 定义 OAuthClient 构造参数。
type OAuthConfig struct {
	Vault         vault.Vault
	HTTPClient    *http.Client
	Clock         func() time.Time
	RefreshSkew   time.Duration
	DefaultScopes string
	KeyLayout     KeyLayout
}

// OAuthClient 管理 MCP OAuth 2.1 元数据发现、DCR、S256 PKCE、Vault 加密存取与单飞互斥刷新。
type OAuthClient struct {
	httpClient    *http.Client
	vault         vault.Vault
	clock         func() time.Time
	refreshSkew   time.Duration
	defaultScopes string
	keyLayout     KeyLayout

	mu        sync.Mutex
	accountMu map[string]*sync.Mutex
}

// NewOAuthClient 创建通用 OAuth 2.1 客户端。
func NewOAuthClient(cfg OAuthConfig) *OAuthClient {
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = NewHTTPClient(30*time.Second, true)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	skew := cfg.RefreshSkew
	if skew <= 0 {
		skew = defaultRefreshSkew
	}
	layout := cfg.KeyLayout
	defaultLayout := PrefixKeyLayout("mcp/oauth/", "mcp/oauth_pending/")
	if layout.TokenKey == nil {
		layout.TokenKey = defaultLayout.TokenKey
	}
	if layout.PendingKey == nil {
		layout.PendingKey = defaultLayout.PendingKey
	}
	return &OAuthClient{
		httpClient:    httpClient,
		vault:         cfg.Vault,
		clock:         clock,
		refreshSkew:   skew,
		defaultScopes: strings.TrimSpace(cfg.DefaultScopes),
		keyLayout:     layout,
		accountMu:     make(map[string]*sync.Mutex),
	}
}

// GeneratePKCEPair 生成符合 RFC 7636 的 S256 PKCE code_verifier 与 code_challenge。
func GeneratePKCEPair() (PKCEPair, error) {
	buf := make([]byte, 32)
	if _, err := io.ReadFull(rand.Reader, buf); err != nil {
		return PKCEPair{}, fmt.Errorf("mcpclient oauth: generate pkce entropy: %s", vault.Redact(err.Error()))
	}
	return PKCEFromVerifier(vault.NewSecretString(base64.RawURLEncoding.EncodeToString(buf))), nil
}

// PKCEFromVerifier 用加密保存的验证串恢复同一授权请求，不延长其有效期。
func PKCEFromVerifier(verifier vault.SecretString) PKCEPair {
	sum := sha256.Sum256([]byte(verifier.Expose()))
	challenge := base64.RawURLEncoding.EncodeToString(sum[:])
	return PKCEPair{
		Verifier:  verifier,
		Challenge: challenge,
		Method:    "S256",
	}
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

	q := parsed.Query()
	q.Set("response_type", "code")
	q.Set("client_id", strings.TrimSpace(clientID))
	q.Set("redirect_uri", strings.TrimSpace(redirectURI))
	q.Set("code_challenge", strings.TrimSpace(pkce.Challenge))
	q.Set("code_challenge_method", method)
	if cleanScope := strings.TrimSpace(scope); cleanScope != "" {
		q.Set("scope", cleanScope)
	}
	if cleanState := strings.TrimSpace(state); cleanState != "" {
		q.Set("state", cleanState)
	}
	if res := strings.TrimSpace(meta.Resource); res != "" {
		q.Set("resource", res)
	}
	parsed.RawQuery = q.Encode()
	return parsed.String(), nil
}

// RegisterClient 执行 OAuth 2.0 Dynamic Client Registration (RFC 7591)。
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
	if reqBody.Scope == "" && c.defaultScopes != "" {
		reqBody.Scope = c.defaultScopes
	}

	rawReq, err := json.Marshal(reqBody)
	if err != nil {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: encode dcr request: %s", vault.Redact(err.Error()))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(rawReq))
	if err != nil {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: build dcr request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: dcr request failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: read dcr body: %s", vault.Redact(err.Error()))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: dcr returned status %d: %s", resp.StatusCode, vault.Redact(string(body)))
	}

	var parsed struct {
		ClientID     string   `json:"client_id"`
		ClientSecret string   `json:"client_secret"`
		ClientName   string   `json:"client_name"`
		RedirectURIs []string `json:"redirect_uris"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return DCRResponse{}, fmt.Errorf("mcpclient oauth: decode dcr response: %s", vault.Redact(err.Error()))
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

// SaveTokenBundle 按 KeyLayout.TokenKey 将 TokenBundle 以 AES-256-GCM 加密写入 Vault。
func (c *OAuthClient) SaveTokenBundle(accountID string, bundle TokenBundle) error {
	return c.SaveTokenTo(c.vault, accountID, bundle)
}

// SaveTokenTo 允许账号绑定和凭据在同一个 Vault 事务中写入。
func (c *OAuthClient) SaveTokenTo(store vault.Vault, accountID string, bundle TokenBundle) error {
	if store == nil {
		return ErrMissingVault
	}
	key, err := c.resolveTokenKey(accountID)
	if err != nil {
		return err
	}
	rec := tokenBundleRecord{
		Subject:        bundle.Subject.Expose(),
		RequestedScope: bundle.RequestedScope,
		AccessToken:    bundle.AccessToken.Expose(),
		RefreshToken:   bundle.RefreshToken.Expose(),
		TokenType:      bundle.TokenType,
		Scope:          bundle.Scope,
		ClientID:       bundle.ClientID,
		ClientSecret:   bundle.ClientSecret.Expose(),
		TokenEndpoint:  bundle.TokenEndpoint,
		Resource:       bundle.Resource,
		ExpiresAt:      bundle.ExpiresAt,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("mcpclient oauth: encode token bundle: %s", vault.Redact(err.Error()))
	}
	defer clear(raw)
	return store.Set(key, vault.NewSecretString(string(raw)))
}

// LoadTokenBundle 按 KeyLayout.TokenKey 从 Vault 读取并认证解密账号的 TokenBundle。
func (c *OAuthClient) LoadTokenBundle(accountID string) (TokenBundle, error) {
	return c.LoadTokenFrom(c.vault, accountID)
}

func (c *OAuthClient) LoadTokenFrom(store vault.Vault, accountID string) (TokenBundle, error) {
	if store == nil {
		return TokenBundle{}, ErrMissingVault
	}
	key, err := c.resolveTokenKey(accountID)
	if err != nil {
		return TokenBundle{}, err
	}
	secret, err := store.Get(key)
	if err != nil {
		if errors.Is(err, vault.ErrSecretNotFound) {
			return TokenBundle{}, fmt.Errorf("%w: %s", ErrTokenMissing, accountID)
		}
		return TokenBundle{}, fmt.Errorf("mcpclient oauth: load token bundle: %s", vault.Redact(err.Error()))
	}
	var rec tokenBundleRecord
	if err := json.Unmarshal([]byte(secret.Expose()), &rec); err != nil {
		return TokenBundle{}, fmt.Errorf("mcpclient oauth: decode stored token bundle: %s", vault.Redact(err.Error()))
	}
	return TokenBundle{
		Subject:        vault.NewSecretString(rec.Subject),
		RequestedScope: rec.RequestedScope,
		AccessToken:    vault.NewSecretString(rec.AccessToken),
		RefreshToken:   vault.NewSecretString(rec.RefreshToken),
		TokenType:      rec.TokenType,
		Scope:          rec.Scope,
		ClientID:       rec.ClientID,
		ClientSecret:   vault.NewSecretString(rec.ClientSecret),
		TokenEndpoint:  rec.TokenEndpoint,
		Resource:       rec.Resource,
		ExpiresAt:      rec.ExpiresAt,
	}, nil
}

// SavePendingSession 按 KeyLayout.PendingKey 加密保存待回调 OAuth 临时会话。
func (c *OAuthClient) SavePendingSession(accountID string, session PendingSession) error {
	return c.savePendingTo(c.vault, accountID, session)
}

// ReservePendingSession 在同一事务内检查有效期和写入，防止另一个进程覆盖待授权请求。
func (c *OAuthClient) ReservePendingSession(accountID string, session PendingSession, ttl time.Duration) error {
	if c.vault == nil {
		return ErrMissingVault
	}
	if ttl <= 0 || session.AccountID != accountID || session.State == "" {
		return ErrInvalidOAuthInput
	}
	return c.vault.Update(func(tx vault.Vault) error {
		current, err := c.loadPendingFrom(tx, accountID)
		if err != nil && !errors.Is(err, ErrTokenMissing) {
			return err
		}
		now := c.clock()
		if err == nil && now.Before(current.CreatedAt.Add(ttl)) {
			return ErrLoginPending
		}
		if session.CreatedAt.After(now) || !now.Before(session.CreatedAt.Add(ttl)) {
			return ErrInvalidOAuthInput
		}
		return c.savePendingTo(tx, accountID, session)
	})
}

func (c *OAuthClient) savePendingTo(store vault.Vault, accountID string, session PendingSession) error {
	if store == nil {
		return ErrMissingVault
	}
	key, err := c.resolvePendingKey(accountID)
	if err != nil {
		return err
	}
	rec := pendingSessionRecord{
		Scope:         session.Scope,
		AccountID:     session.AccountID,
		Endpoint:      session.Endpoint,
		TokenEndpoint: session.TokenEndpoint,
		Resource:      session.Resource,
		RedirectURI:   session.RedirectURI,
		ClientID:      session.ClientID,
		ClientSecret:  session.ClientSecret.Expose(),
		State:         session.State,
		Verifier:      session.Verifier.Expose(),
		CreatedAt:     session.CreatedAt,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("mcpclient oauth: encode pending session: %s", vault.Redact(err.Error()))
	}
	defer clear(raw)
	return store.Set(key, vault.NewSecretString(string(raw)))
}

// LoadPendingSession 按 KeyLayout.PendingKey 读取并解密待回调 OAuth 临时会话。
func (c *OAuthClient) LoadPendingSession(accountID string) (PendingSession, error) {
	return c.loadPendingFrom(c.vault, accountID)
}

func (c *OAuthClient) loadPendingFrom(store vault.Vault, accountID string) (PendingSession, error) {
	if store == nil {
		return PendingSession{}, ErrMissingVault
	}
	key, err := c.resolvePendingKey(accountID)
	if err != nil {
		return PendingSession{}, err
	}
	secret, err := store.Get(key)
	if err != nil {
		if errors.Is(err, vault.ErrSecretNotFound) {
			return PendingSession{}, fmt.Errorf("%w: %s", ErrTokenMissing, accountID)
		}
		return PendingSession{}, fmt.Errorf("mcpclient oauth: load pending session: %s", vault.Redact(err.Error()))
	}
	var rec pendingSessionRecord
	if err := json.Unmarshal([]byte(secret.Expose()), &rec); err != nil {
		return PendingSession{}, fmt.Errorf("mcpclient oauth: decode pending session: %s", vault.Redact(err.Error()))
	}
	return PendingSession{
		Scope:         rec.Scope,
		AccountID:     rec.AccountID,
		Endpoint:      rec.Endpoint,
		TokenEndpoint: rec.TokenEndpoint,
		Resource:      rec.Resource,
		RedirectURI:   rec.RedirectURI,
		ClientID:      rec.ClientID,
		ClientSecret:  vault.NewSecretString(rec.ClientSecret),
		State:         rec.State,
		Verifier:      vault.NewSecretString(rec.Verifier),
		CreatedAt:     rec.CreatedAt,
	}, nil
}

// ConsumePendingSession 在同一事务中核对并删除本次请求，旧窗口不能清除新授权。
func (c *OAuthClient) ConsumePendingSession(accountID, state string) (bool, error) {
	if c.vault == nil {
		return false, ErrMissingVault
	}
	key, err := c.resolvePendingKey(accountID)
	if err != nil {
		return false, err
	}
	var consumed bool
	err = c.vault.Update(func(tx vault.Vault) error {
		current, err := c.loadPendingFrom(tx, accountID)
		if errors.Is(err, ErrTokenMissing) {
			return nil
		}
		if err != nil {
			return err
		}
		if state == "" || subtle.ConstantTimeCompare([]byte(state), []byte(current.State)) != 1 {
			return nil
		}
		consumed = true
		return tx.Delete(key)
	})
	return consumed && err == nil, err
}

// ValidAccessToken 返回可用 access_token；若已过期或临近过期则按单账号单飞互斥锁刷新并回写 Vault。
func (c *OAuthClient) ValidAccessToken(ctx context.Context, accountID string) (vault.SecretString, error) {
	bundle, err := c.LoadTokenBundle(accountID)
	if err != nil {
		return vault.SecretString{}, err
	}
	if !c.needsRefresh(bundle) && !bundle.AccessToken.IsEmpty() {
		return bundle.AccessToken, nil
	}

	mu := c.lockForAccount(accountID)
	mu.Lock()
	defer mu.Unlock()

	bundle, err = c.LoadTokenBundle(accountID)
	if err != nil {
		return vault.SecretString{}, err
	}
	if !c.needsRefresh(bundle) && !bundle.AccessToken.IsEmpty() {
		return bundle.AccessToken, nil
	}
	if bundle.RefreshToken.IsEmpty() || strings.TrimSpace(bundle.TokenEndpoint) == "" {
		return vault.SecretString{}, ErrTokenExpired
	}

	form := url.Values{}
	form.Set("grant_type", "refresh_token")
	form.Set("refresh_token", bundle.RefreshToken.Expose())
	if bundle.ClientID != "" {
		form.Set("client_id", bundle.ClientID)
	}
	if cleanRes := strings.TrimSpace(bundle.Resource); cleanRes != "" {
		form.Set("resource", cleanRes)
	}
	if !bundle.ClientSecret.IsEmpty() {
		form.Set("client_secret", bundle.ClientSecret.Expose())
	}

	refreshed, err := c.postTokenForm(ctx, bundle.TokenEndpoint, bundle.ClientID, bundle.ClientSecret, form)
	if err != nil {
		return vault.SecretString{}, err
	}
	if refreshed.RefreshToken.IsEmpty() {
		refreshed.RefreshToken = bundle.RefreshToken
	}
	if refreshed.Scope == "" {
		refreshed.Scope = bundle.Scope
	}
	refreshed.Resource = bundle.Resource
	refreshed.Subject = bundle.Subject
	refreshed.RequestedScope = bundle.RequestedScope
	if err := c.saveRefresh(accountID, bundle, refreshed); err != nil {
		return vault.SecretString{}, err
	}
	return refreshed.AccessToken, nil
}

// 网络请求完成时凭据可能已删除或更换，不能用旧授权覆盖新登录。
func (c *OAuthClient) saveRefresh(accountID string, old, refreshed TokenBundle) error {
	return c.vault.Update(func(tx vault.Vault) error {
		current, err := c.LoadTokenFrom(tx, accountID)
		if err != nil {
			return err
		}
		if current != old {
			return errors.New("mcpclient oauth: login changed during refresh")
		}
		return c.SaveTokenTo(tx, accountID, refreshed)
	})
}

func (c *OAuthClient) resolveTokenKey(accountID string) (string, error) {
	key, err := c.keyLayout.TokenKey(accountID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(key) == "" {
		return "", fmt.Errorf("%w: empty token vault key", ErrInvalidOAuthInput)
	}
	return key, nil
}

func (c *OAuthClient) resolvePendingKey(accountID string) (string, error) {
	key, err := c.keyLayout.PendingKey(accountID)
	if err != nil {
		return "", err
	}
	if strings.TrimSpace(key) == "" {
		return "", fmt.Errorf("%w: empty pending vault key", ErrInvalidOAuthInput)
	}
	return key, nil
}

func (c *OAuthClient) needsRefresh(bundle TokenBundle) bool {
	if bundle.AccessToken.IsEmpty() {
		return true
	}
	if bundle.ExpiresAt.IsZero() {
		return false
	}
	return !c.clock().Add(c.refreshSkew).Before(bundle.ExpiresAt)
}

func (c *OAuthClient) lockForAccount(accountID string) *sync.Mutex {
	c.mu.Lock()
	defer c.mu.Unlock()
	mu, ok := c.accountMu[accountID]
	if !ok {
		mu = &sync.Mutex{}
		c.accountMu[accountID] = mu
	}
	return mu
}

func (c *OAuthClient) postTokenForm(
	ctx context.Context,
	tokenEndpoint string,
	clientID string,
	clientSecret vault.SecretString,
	form url.Values,
) (TokenBundle, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimSpace(tokenEndpoint), strings.NewReader(form.Encode()))
	if err != nil {
		return TokenBundle{}, &TokenError{reason: "invalid token request"}
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return TokenBundle{}, tokenTransportError(err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return TokenBundle{}, tokenTransportError(err)
	}

	var parsed tokenResponseJSON
	if err := json.Unmarshal(body, &parsed); err != nil {
		return TokenBundle{}, &TokenError{status: resp.StatusCode, reason: "invalid token response"}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || parsed.Error != "" {
		return TokenBundle{}, tokenEndpointError(resp.StatusCode, parsed.Error)
	}
	if strings.TrimSpace(parsed.AccessToken) == "" {
		return TokenBundle{}, fmt.Errorf("%w: token endpoint returned empty access_token", ErrInvalidOAuthInput)
	}

	var expiresAt time.Time
	if parsed.ExpiresIn > 0 {
		expiresAt = c.clock().Add(time.Duration(parsed.ExpiresIn) * time.Second)
	}
	tokenType := strings.TrimSpace(parsed.TokenType)
	if tokenType == "" {
		tokenType = "Bearer"
	}

	return TokenBundle{
		AccessToken:   vault.NewSecretString(parsed.AccessToken),
		RefreshToken:  vault.NewSecretString(parsed.RefreshToken),
		TokenType:     tokenType,
		Scope:         parsed.Scope,
		ClientID:      clientID,
		ClientSecret:  clientSecret,
		TokenEndpoint: strings.TrimSpace(tokenEndpoint),
		ExpiresAt:     expiresAt,
	}, nil
}
