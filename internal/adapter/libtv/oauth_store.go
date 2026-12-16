package libtv

import (
	"context"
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

// SaveTokenBundle 将 TokenBundle 序列化后以 AES-256-GCM 加密写入 Vault。
func (c *OAuthClient) SaveTokenBundle(accountID string, bundle TokenBundle) error {
	if c.vault == nil {
		return ErrMissingVault
	}
	key, err := tokenVaultKey(accountID)
	if err != nil {
		return err
	}
	rec := tokenBundleRecord{
		AccessToken:   bundle.AccessToken.Expose(),
		RefreshToken:  bundle.RefreshToken.Expose(),
		TokenType:     bundle.TokenType,
		Scope:         bundle.Scope,
		ClientID:      bundle.ClientID,
		ClientSecret:  bundle.ClientSecret.Expose(),
		TokenEndpoint: bundle.TokenEndpoint,
		Resource:      bundle.Resource,
		ExpiresAt:     bundle.ExpiresAt,
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("libtv oauth: encode token bundle: %s", vault.Redact(err.Error()))
	}
	defer clear(raw)
	return c.vault.Set(key, vault.NewSecretString(string(raw)))
}

// LoadTokenBundle 从 Vault 读取并解密账号的 TokenBundle。
func (c *OAuthClient) LoadTokenBundle(accountID string) (TokenBundle, error) {
	if c.vault == nil {
		return TokenBundle{}, ErrMissingVault
	}
	key, err := tokenVaultKey(accountID)
	if err != nil {
		return TokenBundle{}, err
	}
	secret, err := c.vault.Get(key)
	if err != nil {
		if errors.Is(err, vault.ErrSecretNotFound) {
			return TokenBundle{}, fmt.Errorf("%w: %s", ErrTokenMissing, accountID)
		}
		return TokenBundle{}, fmt.Errorf("libtv oauth: load token bundle: %s", vault.Redact(err.Error()))
	}
	var rec tokenBundleRecord
	if err := json.Unmarshal([]byte(secret.Expose()), &rec); err != nil {
		return TokenBundle{}, fmt.Errorf("libtv oauth: decode stored token bundle: %s", vault.Redact(err.Error()))
	}
	return TokenBundle{
		AccessToken:   vault.NewSecretString(rec.AccessToken),
		RefreshToken:  vault.NewSecretString(rec.RefreshToken),
		TokenType:     rec.TokenType,
		Scope:         rec.Scope,
		ClientID:      rec.ClientID,
		ClientSecret:  vault.NewSecretString(rec.ClientSecret),
		TokenEndpoint: rec.TokenEndpoint,
		Resource:      rec.Resource,
		ExpiresAt:     rec.ExpiresAt,
	}, nil
}

// ValidAccessToken 返回可用 access_token；若已过期或临近过期则自动加锁刷新并回写 Vault。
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
	if err := c.SaveTokenBundle(accountID, refreshed); err != nil {
		return vault.SecretString{}, err
	}
	return refreshed.AccessToken, nil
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
		return TokenBundle{}, fmt.Errorf("libtv oauth: build token request: %s", vault.Redact(err.Error()))
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Accept", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return TokenBundle{}, fmt.Errorf("libtv oauth: token request failed: %s", vault.Redact(err.Error()))
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, maxOAuthRespBytes))
	if err != nil {
		return TokenBundle{}, fmt.Errorf("libtv oauth: read token response: %s", vault.Redact(err.Error()))
	}

	var parsed tokenResponseJSON
	if err := json.Unmarshal(body, &parsed); err != nil {
		return TokenBundle{}, fmt.Errorf("libtv oauth: decode token response (status %d): %s", resp.StatusCode, vault.Redact(string(body)))
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || parsed.Error != "" {
		msg := parsed.ErrorDesc
		if msg == "" {
			msg = parsed.Error
		}
		if msg == "" {
			msg = string(body)
		}
		return TokenBundle{}, fmt.Errorf("libtv oauth: token endpoint error (status %d): %s", resp.StatusCode, vault.Redact(msg))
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

func tokenVaultKey(accountID string) (string, error) {
	trimmed := strings.TrimSpace(accountID)
	if trimmed == "" {
		return "", fmt.Errorf("%w: account_id is required", ErrInvalidOAuthInput)
	}
	return vaultKeyPrefix + trimmed, nil
}
