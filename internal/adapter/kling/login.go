package kling

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const LoginTimeout = 15 * time.Minute

func loginClockError() error {
	return atLoginStage("clock_skew", errors.New("本机时间早于授权请求的创建时间，请校准系统时间后继续本次授权"))
}

// LoginError 的阶段名可单独用于本地页面，无需显示上游返回的错误内容。
type LoginError struct {
	Stage string
	cause error
}

func (e *LoginError) Error() string { return "kling [" + e.Stage + "]: " + e.cause.Error() }
func (e *LoginError) Unwrap() error { return e.cause }

func atLoginStage(stage string, err error) error {
	return &LoginError{Stage: stage, cause: err}
}

func (c *Client) checkMetadata(m mcpclient.AuthServerMetadata) error {
	return c.checkResourceMetadata(m, c.mcp.Endpoint())
}

func (c *Client) checkResourceMetadata(m mcpclient.AuthServerMetadata, expected string) error {
	issuer := c.origin + "/auth"
	if _, err := c.remote(expected); err != nil || m.Issuer != issuer || m.AuthorizationEndpoint != issuer+"/authorize" ||
		m.TokenEndpoint != issuer+"/token" || m.RegistrationEndpoint != issuer+"/register" ||
		m.Resource != expected || !slices.Contains(m.CodeChallengeMethodsSupported, "S256") {
		return errors.New("kling: unexpected OAuth server, resource or PKCE method")
	}
	for _, scope := range strings.Fields(c.scopes) {
		if !slices.Contains(m.ScopesSupported, scope) {
			return fmt.Errorf("kling: required scope %s is unavailable", scope)
		}
	}
	return nil
}

// LoginName 供本机页面和可灵注册请求使用同一应用名称。
func (c *Client) LoginName() string {
	if c.scopes == GenerationScopes {
		return "Difflo Media"
	}
	return "Difflo Read Only"
}

// BeginLogin 默认只申请查询权限。生成权限须由登录者显式选择。
func (c *Client) BeginLogin(ctx context.Context, account, redirect string) (*LoginRequest, error) {
	if !validRedirect(redirect) {
		return nil, errors.New("kling: expected a loopback OAuth callback")
	}
	waiting, err := c.ResumeLogin(account)
	if err != nil {
		return nil, err
	}
	if waiting != nil {
		if waiting.RedirectURI != redirect {
			return nil, atLoginStage("login_pending", mcpclient.ErrLoginPending)
		}
		return waiting, nil
	}
	meta, err := c.auth.DiscoverMetadata(ctx, c.mcp.Endpoint())
	if err != nil {
		return nil, atLoginStage("discovery", err)
	}
	if err := c.checkMetadata(meta); err != nil {
		return nil, atLoginStage("discovery", err)
	}
	client, err := c.auth.RegisterClient(ctx, meta.RegistrationEndpoint, mcpclient.DCRRequest{
		ClientName: c.LoginName(), RedirectURIs: []string{redirect}, Scope: c.scopes,
	})
	if err != nil {
		return nil, atLoginStage("registration", err)
	}
	if len(client.RedirectURIs) != 0 && !slices.Contains(client.RedirectURIs, redirect) {
		return nil, atLoginStage("registration", errors.New("registered callback does not match this listener"))
	}
	pkce, err := mcpclient.GeneratePKCEPair()
	if err != nil {
		return nil, err
	}
	state := rand.Text()
	link, err := mcpclient.BuildAuthorizeURL(meta, client.ClientID, redirect, state, c.scopes, pkce)
	if err != nil {
		return nil, err
	}
	pending := mcpclient.PendingSession{
		Scope:     c.scopes,
		AccountID: account, Endpoint: c.mcp.Endpoint(), TokenEndpoint: meta.TokenEndpoint,
		Resource: meta.Resource, RedirectURI: redirect, ClientID: client.ClientID,
		ClientSecret: client.ClientSecret, State: state, Verifier: pkce.Verifier, CreatedAt: time.Now().UTC(),
	}
	if err := c.auth.ReservePendingSession(account, pending, LoginTimeout); err != nil {
		if errors.Is(err, mcpclient.ErrLoginPending) {
			return nil, atLoginStage("login_pending", err)
		}
		return nil, atLoginStage("pending_save", err)
	}
	return &LoginRequest{AuthorizeURL: link, RedirectURI: redirect, ExpiresAt: pending.CreatedAt.Add(LoginTimeout)}, nil
}

func validRedirect(redirect string) bool {
	u, err := url.Parse(redirect)
	if err != nil {
		return false
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	return err == nil && port > 0 && redirect == fmt.Sprintf("http://127.0.0.1:%d/oauth/callback", port)
}

func (c *Client) validatePending(account string, p mcpclient.PendingSession) error {
	_, err := c.remote(p.Endpoint)
	if err != nil || p.AccountID != account || p.Resource != p.Endpoint ||
		p.TokenEndpoint != c.origin+"/auth/token" || p.Verifier.IsEmpty() || p.ClientID == "" ||
		p.State == "" || !validRedirect(p.RedirectURI) {
		return atLoginStage("pending_load", errors.New("invalid pending login"))
	}
	if p.Scope != c.scopes && !(p.Scope == "" && c.scopes == ReadScopes) {
		return atLoginStage("permissions", errors.New("login scope mismatch, use the same login flags"))
	}
	return nil
}

// LoginRequest 的授权地址不可写到进度页或日志。
type LoginRequest struct {
	AuthorizeURL string `json:"-"`
	RedirectURI  string
	ExpiresAt    time.Time
}

// ResumeLogin 从原凭据库恢复尚在有效期内的请求，不重新注册应用。
func (c *Client) ResumeLogin(account string) (*LoginRequest, error) {
	if err := validateAccount(account); err != nil {
		return nil, err
	}
	p, err := c.auth.LoadPendingSession(account)
	if errors.Is(err, mcpclient.ErrTokenMissing) {
		return nil, nil
	}
	if err != nil {
		return nil, atLoginStage("pending_load", err)
	}
	age := time.Since(p.CreatedAt)
	if age >= LoginTimeout {
		return nil, nil
	}
	if age < 0 {
		return nil, loginClockError()
	}
	if err := c.validatePending(account, p); err != nil {
		return nil, err
	}
	meta := mcpclient.AuthServerMetadata{AuthorizationEndpoint: c.origin + "/auth/authorize", Resource: p.Resource}
	link, err := mcpclient.BuildAuthorizeURL(meta, p.ClientID, p.RedirectURI, p.State, c.scopes,
		mcpclient.PKCEFromVerifier(p.Verifier))
	if err != nil {
		return nil, atLoginStage("pending_load", err)
	}
	return &LoginRequest{AuthorizeURL: link, RedirectURI: p.RedirectURI, ExpiresAt: p.CreatedAt.Add(LoginTimeout)}, nil
}

func (c *Client) CompleteLogin(ctx context.Context, account, callback string) (Report, error) {
	if err := validateAccount(account); err != nil {
		return Report{}, err
	}
	p, err := c.auth.LoadPendingSession(account)
	if err != nil {
		return Report{}, atLoginStage("pending_load", err)
	}
	if err := c.validatePending(account, p); err != nil {
		return Report{}, err
	}
	age := time.Since(p.CreatedAt)
	if age < 0 {
		return Report{}, loginClockError()
	}
	if age >= LoginTimeout {
		return Report{}, errors.Join(atLoginStage("expired", errors.New("login expired")), c.CancelLogin(account, p.State))
	}
	cb, err := url.Parse(callback)
	if err != nil || cb.User != nil || cb.Fragment != "" || cb.Opaque != "" {
		return Report{}, atLoginStage("callback_mismatch", errors.New("invalid OAuth callback"))
	}
	q, err := url.ParseQuery(cb.RawQuery)
	cb.RawQuery, cb.ForceQuery = "", false
	if err != nil || cb.String() != p.RedirectURI || len(q["state"]) != 1 ||
		p.State == "" || subtle.ConstantTimeCompare([]byte(q.Get("state")), []byte(p.State)) != 1 {
		return Report{}, atLoginStage("callback_mismatch", errors.New("OAuth callback target or state mismatch"))
	}
	consumed, err := c.auth.ConsumePendingSession(account, p.State)
	if err != nil {
		return Report{}, atLoginStage("pending_load", err)
	}
	if !consumed {
		return Report{}, atLoginStage("superseded", errors.New("login was already consumed or replaced"))
	}
	if q.Has("error") {
		return Report{}, atLoginStage("denied", errors.New("authorization was denied"))
	}
	if len(q["code"]) != 1 || q.Get("code") == "" {
		return Report{}, atLoginStage("missing_code", errors.New("no unique code was returned"))
	}
	token, err := c.auth.ExchangeCodeWithResource(ctx, p.TokenEndpoint, p.ClientID, p.ClientSecret,
		q.Get("code"), p.RedirectURI, p.Verifier, p.Resource)
	if err != nil {
		var safe *mcpclient.TokenError
		if errors.As(err, &safe) {
			return Report{}, atLoginStage("exchange", safe)
		}
		return Report{}, atLoginStage("exchange", errors.New("OAuth code exchange failed, restart login"))
	}
	// RFC 6749 允许在授予范围与请求一致时省略 scope。
	if token.Scope == "" {
		token.Scope = c.scopes
	}
	if !hasScopes(token.Scope, c.scopes) {
		return Report{}, atLoginStage("permissions", errors.New("required permissions were not granted"))
	}
	report, subject, err := c.inspect(ctx, account, token)
	if err != nil {
		return Report{}, err
	}
	token.Subject = vault.NewSecretString(subject)
	token.RequestedScope = c.scopes
	if err := c.saveLogin(account, token); err != nil {
		return Report{}, atLoginStage("save", err)
	}
	saved, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return Report{}, atLoginStage("readback", err)
	}
	if saved.Subject != token.Subject || saved.Resource != token.Resource ||
		saved.AccessToken != token.AccessToken || saved.RequestedScope != c.scopes || saved.Scope != token.Scope {
		return Report{}, atLoginStage("readback", errors.New("saved login changed during verification"))
	}
	report.CanGenerate = c.canGenerate(saved)
	return report, nil
}

func (c *Client) canGenerate(token mcpclient.TokenBundle) bool {
	return c.region.GenerationReady() && hasScopes(token.RequestedScope, GenerationScopes) && hasScopes(token.Scope, GenerationScopes)
}

func hasScopes(granted, required string) bool {
	have := strings.Fields(granted)
	for _, s := range strings.Fields(required) {
		if !slices.Contains(have, s) {
			return false
		}
	}
	return true
}

// 任务通过本地账号名查回原凭据。重新登录不能将旧任务转交给另一位用户。
func (c *Client) saveLogin(account string, token mcpclient.TokenBundle) error {
	if token.Subject.IsEmpty() {
		return errors.New("kling: missing account identity")
	}
	return c.store.Update(func(tx vault.Vault) error {
		return c.bindLogin(tx, account, token)
	})
}

func (c *Client) bindLogin(tx vault.Vault, account string, token mcpclient.TokenBundle) error {
	old, err := c.auth.LoadTokenFrom(tx, account)
	if err != nil && !errors.Is(err, mcpclient.ErrTokenMissing) {
		return err
	}
	if err == nil && old.Subject.Expose() != token.Subject.Expose() {
		return errors.New("kling: this local name is bound to a different user, choose a new account name")
	}
	id := tx.BindingID(c.prefix, token.Subject)
	key := BindingPrefix + string(c.region) + "/" + account
	bound, err := tx.Get(key)
	if err != nil && !errors.Is(err, vault.ErrSecretNotFound) {
		return err
	}
	if err == nil && bound.Expose() != id {
		return errors.New("kling: account name already bound, choose a new name")
	}
	if err := tx.Set(key, vault.NewSecretString(id)); err != nil {
		return err
	}
	return c.auth.SaveTokenTo(tx, account, token)
}

// CancelLogin 只清理当前窗口创建的登录。
func (c *Client) CancelLogin(account, state string) error {
	if err := validateAccount(account); err != nil {
		return err
	}
	_, err := c.auth.ConsumePendingSession(account, state)
	return err
}
