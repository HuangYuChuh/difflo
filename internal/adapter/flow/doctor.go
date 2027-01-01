package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

type SessionCheckStatus string

const (
	SessionCheckValid         SessionCheckStatus = "valid"
	SessionCheckCookieExpired SessionCheckStatus = "cookie_expired"
	SessionCheckCookieMissing SessionCheckStatus = "cookie_missing"
	SessionCheckNetworkError  SessionCheckStatus = "network_error"
	SessionCheckVaultError    SessionCheckStatus = "vault_error"
)

type AccountSessionCheck struct {
	AccountID string
	Email     string
	ProxyURL  string
	Valid     bool
	Status    SessionCheckStatus
	Error     string
}

func collectProviderSecrets(cfg Config, defaultBase string) []string {
	secrets := appendURLSecrets(nil, defaultBase)
	if cfg.CaptchaConfig == nil {
		return secrets
	}
	secrets = appendURLSecrets(secrets, cfg.CaptchaConfig.BaseURL)
	if apiKey := strings.TrimSpace(cfg.CaptchaConfig.APIKey); apiKey != "" {
		secrets = append(secrets, apiKey)
	}
	v := cfg.CaptchaConfig.Vault
	if v == nil {
		v = cfg.Vault
	}
	if vk := strings.TrimSpace(cfg.CaptchaConfig.VaultKey); vk != "" && v != nil {
		if sec, err := v.Get(vk); err == nil {
			if val := strings.TrimSpace(sec.Expose()); val != "" {
				secrets = append(secrets, val)
			}
		}
	}
	return secrets
}

func (a *Adapter) AccountEmail(accountID string) string {
	if a == nil || a.client == nil {
		return ""
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return ""
	}
	var vaultKey string
	if acc, ok := a.accounts[cleanID]; ok {
		vaultKey = acc.cfg.VaultKey
	}
	return a.client.resolveAccountEmail(context.Background(), cleanID, vaultKey)
}

func (a *Adapter) RedactText(text string) string {
	if text == "" {
		return ""
	}
	if a == nil {
		return vault.Redact(text)
	}
	secrets := slices.Clone(a.providerSecrets)
	for id, acc := range a.accounts {
		secrets = append(secrets, acc.secrets...)
		if a.vault != nil {
			if rec, err := LoadSession(a.vault, id, acc.cfg.VaultKey); err == nil {
				secrets = appendCookieSecrets(secrets, rec.Cookies)
			}
		}
	}
	return redactSecrets(text, secrets...)
}

func (a *Adapter) CheckAccountSession(ctx context.Context, accountID string) (AccountSessionCheck, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return AccountSessionCheck{}, err
	}
	cleanID := strings.TrimSpace(accountID)
	acc, err := a.account(cleanID)
	if err != nil {
		return AccountSessionCheck{}, err
	}

	out := AccountSessionCheck{
		AccountID: cleanID,
		ProxyURL:  vault.RedactURL(acc.cfg.ProxyURL),
	}
	if strings.Contains(cleanID, "@") {
		out.Email = CanonicalEmail(cleanID)
	}

	if a.vault == nil {
		out.Status = SessionCheckCookieMissing
		out.Error = fmt.Sprintf(`flow: no session cookies found for account %q; please import cookies via "difflo auth flow-login"`, cleanID)
		return out, nil
	}

	rec, loadErr := LoadSession(a.vault, cleanID, acc.cfg.VaultKey)
	if loadErr != nil {
		switch {
		case errors.Is(loadErr, vault.ErrSecretNotFound):
			out.Status = SessionCheckCookieMissing
			out.Error = fmt.Sprintf(`flow: no session cookies found for account %q; please import cookies via "difflo auth flow-login"`, cleanID)
		case errors.Is(loadErr, ErrInvalidCookieFormat), errors.Is(loadErr, ErrEmptyCookies):
			out.Status = SessionCheckCookieExpired
			out.Error = redactSecrets(loadErr.Error(), acc.secrets...)
		default:
			out.Status = SessionCheckVaultError
			out.Error = redactSecrets(loadErr.Error(), acc.secrets...)
		}
		return out, nil
	}

	if rec.Email != "" {
		out.Email = CanonicalEmail(rec.Email)
	}
	secrets := appendCookieSecrets(slices.Clone(acc.secrets), rec.Cookies)

	var valClient *http.Client
	if acc.httpClient != nil {
		cloned := *acc.httpClient
		cloned.Timeout = DefaultValidationTimeout
		valClient = &cloned
	}

	validator := &Validator{
		BaseURL:    acc.cfg.BaseURL,
		HTTPClient: valClient,
		Now:        a.clock,
	}
	validated, valErr := validator.ValidateCookies(ctx, rec.Cookies)
	if valErr != nil {
		out.Error = redactSecrets(valErr.Error(), secrets...)
		if errors.Is(valErr, ErrSessionExpired) || errors.Is(valErr, ErrEmptyCookies) || errors.Is(valErr, ErrInvalidCookieFormat) {
			out.Status = SessionCheckCookieExpired
		} else {
			out.Status = SessionCheckNetworkError
		}
		return out, nil
	}

	if validated.Email != "" {
		out.Email = CanonicalEmail(validated.Email)
	}
	out.Valid = true
	out.Status = SessionCheckValid
	return out, nil
}
