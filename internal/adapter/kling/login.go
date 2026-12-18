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

func (c *Client) checkMetadata(m mcpclient.AuthServerMetadata) error {
	issuer := c.origin + "/auth"
	if m.Issuer != issuer || m.AuthorizationEndpoint != issuer+"/authorize" ||
		m.TokenEndpoint != issuer+"/token" || m.RegistrationEndpoint != issuer+"/register" ||
		m.Resource != c.mcp.Endpoint() || !slices.Contains(m.CodeChallengeMethodsSupported, "S256") {
		return errors.New("kling: unexpected OAuth server, resource or PKCE method")
	}
	for _, scope := range strings.Fields(c.scopes) {
		if !slices.Contains(m.ScopesSupported, scope) {
			return fmt.Errorf("kling: required scope %s is unavailable", scope)
		}
	}
	return nil
}

// BeginLogin 默认只申请查询权限。生成权限须由登录者显式选择。
func (c *Client) BeginLogin(ctx context.Context, account, redirect string) (string, error) {
	if err := validateAccount(account); err != nil {
		return "", err
	}
	if !validRedirect(redirect) {
		return "", errors.New("kling: expected a loopback OAuth callback")
	}
	meta, err := c.auth.DiscoverMetadata(ctx, c.mcp.Endpoint())
	if err != nil {
		return "", err
	}
	if err := c.checkMetadata(meta); err != nil {
		return "", err
	}
	clientName := "Difflo Read Only"
	if c.scopes == GenerationScopes {
		clientName = "Difflo Media"
	}
	client, err := c.auth.RegisterClient(ctx, meta.RegistrationEndpoint, mcpclient.DCRRequest{
		ClientName: clientName, RedirectURIs: []string{redirect}, Scope: c.scopes,
	})
	if err != nil {
		return "", err
	}
	pkce, err := mcpclient.GeneratePKCEPair()
	if err != nil {
		return "", err
	}
	state := rand.Text()
	link, err := mcpclient.BuildAuthorizeURL(meta, client.ClientID, redirect, state, c.scopes, pkce)
	if err != nil {
		return "", err
	}
	pending := mcpclient.PendingSession{
		Scope:     c.scopes,
		AccountID: account, Endpoint: c.mcp.Endpoint(), TokenEndpoint: meta.TokenEndpoint,
		Resource: meta.Resource, RedirectURI: redirect, ClientID: client.ClientID,
		ClientSecret: client.ClientSecret, State: state, Verifier: pkce.Verifier, CreatedAt: time.Now().UTC(),
	}
	if err := c.auth.SavePendingSession(account, pending); err != nil {
		return "", err
	}
	return link, nil
}

func validRedirect(redirect string) bool {
	u, err := url.Parse(redirect)
	if err != nil {
		return false
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	return err == nil && port > 0 && redirect == fmt.Sprintf("http://127.0.0.1:%d/oauth/callback", port)
}

func (c *Client) CompleteLogin(ctx context.Context, account, callback string) (Report, error) {
	if err := validateAccount(account); err != nil {
		return Report{}, err
	}
	p, err := c.auth.LoadPendingSession(account)
	if err != nil {
		return Report{}, err
	}
	if p.AccountID != account || p.Endpoint != c.mcp.Endpoint() || p.Resource != p.Endpoint ||
		p.TokenEndpoint != c.origin+"/auth/token" || p.Verifier.IsEmpty() || p.ClientID == "" || !validRedirect(p.RedirectURI) {
		return Report{}, errors.New("kling: invalid pending login")
	}
	if p.Scope != c.scopes && !(p.Scope == "" && c.scopes == ReadScopes) {
		return Report{}, errors.New("kling: login scope mismatch, use the same login flags")
	}
	if age := time.Since(p.CreatedAt); age < 0 || age >= LoginTimeout {
		return Report{}, errors.Join(errors.New("kling: login expired"), c.auth.DeletePendingSession(account))
	}
	cb, err := url.Parse(callback)
	if err != nil || cb.User != nil || cb.Fragment != "" || cb.Opaque != "" {
		return Report{}, errors.New("kling: invalid callback")
	}
	q, err := url.ParseQuery(cb.RawQuery)
	cb.RawQuery, cb.ForceQuery = "", false
	if err != nil || cb.String() != p.RedirectURI || len(q["state"]) != 1 ||
		p.State == "" || subtle.ConstantTimeCompare([]byte(q.Get("state")), []byte(p.State)) != 1 {
		return Report{}, errors.New("kling: OAuth callback target or state mismatch")
	}
	if err := c.auth.DeletePendingSession(account); err != nil {
		return Report{}, err
	}
	if q.Has("error") || len(q["code"]) != 1 || q.Get("code") == "" {
		return Report{}, errors.New("kling: authorization was denied or no unique code was returned")
	}
	token, err := c.auth.ExchangeCodeWithResource(ctx, p.TokenEndpoint, p.ClientID, p.ClientSecret,
		q.Get("code"), p.RedirectURI, p.Verifier, p.Resource)
	if err != nil {
		return Report{}, errors.New("kling: OAuth code exchange failed, restart login")
	}
	// RFC 6749 允许在授予范围与请求一致时省略 scope。
	if token.Scope == "" {
		token.Scope = c.scopes
	}
	if !hasScopes(token.Scope, c.scopes) {
		return Report{}, errors.New("kling: required permissions were not granted")
	}
	report, subject, err := c.inspect(ctx, account, token.AccessToken)
	if err != nil {
		return Report{}, err
	}
	token.Subject = vault.NewSecretString(subject)
	token.RequestedScope = c.scopes
	if err := c.saveLogin(account, token); err != nil {
		return Report{}, err
	}
	report.CanGenerate = c.canGenerate(token)
	return report, nil
}

func (c *Client) canGenerate(token mcpclient.TokenBundle) bool {
	return c.region == RegionCN && hasScopes(token.RequestedScope, GenerationScopes) && hasScopes(token.Scope, GenerationScopes)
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

// CancelLogin 仅删除未完成的登录，保留先前验证成功的凭据。
func (c *Client) CancelLogin(account string) error {
	if err := validateAccount(account); err != nil {
		return err
	}
	return c.auth.DeletePendingSession(account)
}
