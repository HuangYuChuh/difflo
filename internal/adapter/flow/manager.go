package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	DefaultRotateInterval = 30 * time.Minute
	DefaultInitialBackoff = 1 * time.Minute
	DefaultMaxBackoff     = 30 * time.Minute

	defaultRotationConcurrency = 4
	minWakeupDelay             = time.Millisecond
	minCookieScrubLen          = 8
)

// AccountTarget 描述单个 Flow 账号的轮换端点、代理与禁用配置。
type AccountTarget struct {
	AccountID        string
	VaultKey         string
	BaseURL          string
	RotateCookiesURL string
	ProxyURL         string
	BypassProxy      bool
	Disabled         bool
	HTTPClient       *http.Client
}

// SessionManagerConfig 配置 Flow 会话管理器与后台轮换器。
type SessionManagerConfig struct {
	Vault            vault.Vault
	Accounts         []AccountTarget
	DefaultBaseURL   string
	RotateCookiesURL string
	BypassProxy      bool
	HTTPClient       *http.Client
	Interval         time.Duration
	InitialBackoff   time.Duration
	MaxBackoff       time.Duration
	Now              func() time.Time
}

type resolvedTarget struct {
	target AccountTarget
	client *http.Client
}

// SessionManager 管理所有 Flow 账号的后台 Cookie 轮换、失败退避以及生成请求的非阻塞会话读取。
type SessionManager struct {
	vault            vault.Vault
	defaultBaseURL   string
	rotateCookiesURL string
	bypassProxy      bool
	defaultClient    *http.Client
	interval         time.Duration
	initialBackoff   time.Duration
	maxBackoff       time.Duration
	now              func() time.Time

	targets          []resolvedTarget
	targetByAccount  map[string]resolvedTarget
	targetByVaultKey map[string]resolvedTarget
	targetByEmail    map[string]resolvedTarget

	mu                sync.RWMutex
	states            map[string]AccountRotationState
	inFlight          map[string]bool
	disabledOverrides map[string]bool
}

// NewSessionManager 校验配置并创建 Flow 会话管理器。
func NewSessionManager(cfg SessionManagerConfig) (*SessionManager, error) {
	if cfg.Vault == nil {
		return nil, errors.New("flow: vault store must not be nil")
	}

	defaultBase := strings.TrimSpace(cfg.DefaultBaseURL)
	if defaultBase != "" {
		if _, err := parseEndpointURL(defaultBase); err != nil {
			return nil, fmt.Errorf("flow: invalid default base URL: %w", err)
		}
	}
	rotateURL := strings.TrimSpace(cfg.RotateCookiesURL)
	if rotateURL != "" {
		if _, err := parseEndpointURL(rotateURL); err != nil {
			return nil, fmt.Errorf("flow: invalid rotate cookies URL: %w", err)
		}
	}

	defaultClient := cfg.HTTPClient
	if defaultClient == nil {
		var err error
		defaultClient, err = NewHTTPClient(DefaultValidationTimeout, "", cfg.BypassProxy)
		if err != nil {
			return nil, err
		}
	}

	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultRotateInterval
	}
	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = DefaultMaxBackoff
		if interval < maxBackoff {
			maxBackoff = interval
		}
	}
	initialBackoff := cfg.InitialBackoff
	if initialBackoff <= 0 {
		initialBackoff = DefaultInitialBackoff
		if maxBackoff < initialBackoff {
			initialBackoff = maxBackoff
		}
	}
	if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}

	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	resolved := make([]resolvedTarget, 0, len(cfg.Accounts))
	byAccount := make(map[string]resolvedTarget, len(cfg.Accounts))
	byVaultKey := make(map[string]resolvedTarget, len(cfg.Accounts))
	byEmail := make(map[string]resolvedTarget, len(cfg.Accounts))

	for _, raw := range cfg.Accounts {
		t := AccountTarget{
			AccountID:        strings.TrimSpace(raw.AccountID),
			VaultKey:         strings.TrimSpace(raw.VaultKey),
			BaseURL:          strings.TrimSpace(raw.BaseURL),
			RotateCookiesURL: strings.TrimSpace(raw.RotateCookiesURL),
			ProxyURL:         strings.TrimSpace(raw.ProxyURL),
			BypassProxy:      raw.BypassProxy,
			Disabled:         raw.Disabled,
			HTTPClient:       raw.HTTPClient,
		}
		if t.BaseURL != "" {
			if _, err := parseEndpointURL(t.BaseURL); err != nil {
				return nil, fmt.Errorf("flow: account %q has invalid base URL: %w", t.AccountID, err)
			}
		}
		if t.RotateCookiesURL != "" {
			if _, err := parseEndpointURL(t.RotateCookiesURL); err != nil {
				return nil, fmt.Errorf("flow: account %q has invalid rotate cookies URL: %w", t.AccountID, err)
			}
		}
		if t.ProxyURL != "" {
			if _, err := parseProxyURL(t.ProxyURL); err != nil {
				return nil, fmt.Errorf("flow: account %q has invalid proxy URL: %w", t.AccountID, err)
			}
		}

		client := t.HTTPClient
		if client == nil {
			switch {
			case t.ProxyURL != "":
				var err error
				client, err = NewHTTPClientWithBase(cfg.HTTPClient, DefaultValidationTimeout, t.ProxyURL, t.BypassProxy)
				if err != nil {
					return nil, fmt.Errorf("flow: account %q proxy client: %s", t.AccountID, vault.Redact(err.Error()))
				}
			case cfg.HTTPClient != nil:
				client = cfg.HTTPClient
			case t.BypassProxy != cfg.BypassProxy:
				var err error
				client, err = NewHTTPClient(DefaultValidationTimeout, "", t.BypassProxy)
				if err != nil {
					return nil, fmt.Errorf("flow: account %q client: %w", t.AccountID, err)
				}
			default:
				client = defaultClient
			}
		}

		rt := resolvedTarget{target: t, client: client}
		resolved = append(resolved, rt)
		if t.AccountID != "" {
			byAccount[t.AccountID] = rt
			if strings.Contains(t.AccountID, "@") {
				byEmail[CanonicalEmail(t.AccountID)] = rt
			}
		}
		if t.VaultKey != "" {
			byVaultKey[t.VaultKey] = rt
		}
	}

	return &SessionManager{
		vault:            cfg.Vault,
		defaultBaseURL:   defaultBase,
		rotateCookiesURL: rotateURL,
		bypassProxy:      cfg.BypassProxy,
		defaultClient:    defaultClient,
		interval:         interval,
		initialBackoff:   initialBackoff,
		maxBackoff:       maxBackoff,
		now:              nowFn,
		targets:          resolved,
		targetByAccount:  byAccount,
		targetByVaultKey: byVaultKey,
		targetByEmail:    byEmail,
		states:            make(map[string]AccountRotationState),
		inFlight:          make(map[string]bool),
		disabledOverrides: make(map[string]bool),
	}, nil
}

// SetAccountDisabled 动态更新指定账号是否暂停后台会话轮换（供自动停用与手动重新启用联动调用）。
func (m *SessionManager) SetAccountDisabled(accountID string, disabled bool) {
	if m == nil {
		return
	}
	clean := strings.TrimSpace(accountID)
	if clean == "" {
		return
	}
	m.mu.Lock()
	if m.disabledOverrides == nil {
		m.disabledOverrides = make(map[string]bool)
	}
	m.disabledOverrides[clean] = disabled
	m.mu.Unlock()
}

func (m *SessionManager) isTargetDisabledLocked(matched bool, rt resolvedTarget, rec SessionRecord) bool {
	if matched {
		if override, hasOverride := m.disabledOverrides[rt.target.AccountID]; hasOverride {
			return override
		}
		if rt.target.Disabled {
			return true
		}
	}
	if rec.AccountID != "" {
		if override, hasOverride := m.disabledOverrides[strings.TrimSpace(rec.AccountID)]; hasOverride {
			return override
		}
	}
	return false
}

// SessionForAccount 为生成请求非阻塞加载账号当前可用会话；若会话已失效则返回明确的重导入错误。
func (m *SessionManager) SessionForAccount(ctx context.Context, accountID string) (SessionRecord, error) {
	if ctx != nil && ctx.Err() != nil {
		return SessionRecord{}, ctx.Err()
	}

	cleanAccount := strings.TrimSpace(accountID)
	var vaultKeyHint string
	if rt, ok := m.lookupTargetByAccount(cleanAccount); ok {
		vaultKeyHint = rt.target.VaultKey
	}

	rec, err := LoadSession(m.vault, cleanAccount, vaultKeyHint)
	if err != nil {
		if errors.Is(err, vault.ErrSecretNotFound) {
			return SessionRecord{}, fmt.Errorf(`flow: no session cookies found for account %q; please import cookies via "difflo auth flow-login" (%w)`, cleanAccount, vault.ErrSecretNotFound)
		}
		return SessionRecord{}, err
	}

	vaultKey, keyErr := SessionVaultKey(rec.Email)
	if keyErr != nil {
		vaultKey = vaultKeyHint
	}

	recUpdatedUTC := rec.UpdatedAt.UTC()
	if vaultKey != "" {
		m.mu.Lock()
		stillExpired := m.clearExpiredOnReimportLocked(vaultKey, recUpdatedUTC)
		m.mu.Unlock()
		if stillExpired {
			return SessionRecord{}, fmt.Errorf("%w: account %s (%w)", ErrSessionExpired, CanonicalEmail(rec.Email), ErrSessionInvalid)
		}
	}

	now := m.now().UTC()
	if valErr := ValidateRequiredCookies(rec.Cookies, now); valErr != nil {
		if vaultKey != "" {
			m.markExpired(vaultKey, firstNonEmpty(rec.AccountID, cleanAccount), rec.Email, recUpdatedUTC, redactFlowError(valErr, rec.Cookies))
		}
		return SessionRecord{}, fmt.Errorf("%w: %w (%w)", ErrSessionExpired, valErr, ErrSessionInvalid)
	}

	return rec, nil
}

// CookieHeaderForAccount 为生成请求非阻塞返回目标 URL 对应的 Cookie 请求头与当前会话快照。
func (m *SessionManager) CookieHeaderForAccount(ctx context.Context, accountID, targetURL string) (string, SessionRecord, error) {
	rec, err := m.SessionForAccount(ctx, accountID)
	if err != nil {
		return "", SessionRecord{}, err
	}
	target := strings.TrimSpace(targetURL)
	if target == "" {
		target = flowValidationURL
	}
	hdr := CookieHeaderForURL(rec.Cookies, target, m.now().UTC())
	if hdr == "" {
		return "", SessionRecord{}, fmt.Errorf("%w: no active cookies matched target URL (%w)", ErrSessionExpired, ErrSessionInvalid)
	}
	return hdr, rec, nil
}

// CheckResponse 检查生成请求的上游响应；若判定会话失效则立即标记该会话版本过期并返回重导入提示错误。
func (m *SessionManager) CheckResponse(accountID string, session SessionRecord, resp *http.Response) error {
	cleanAccount := strings.TrimSpace(accountID)
	baseURL := m.defaultBaseURL
	if rt, ok := m.lookupTargetByAccount(cleanAccount); ok && rt.target.BaseURL != "" {
		baseURL = rt.target.BaseURL
	}

	err := ClassifyAuthResponse(resp, baseURL)
	if err == nil {
		return nil
	}
	if errors.Is(err, ErrSessionExpired) {
		vaultKey, keyErr := SessionVaultKey(session.Email)
		if keyErr != nil {
			if rt, ok := m.lookupTargetByAccount(cleanAccount); ok {
				vaultKey = rt.target.VaultKey
			}
		}
		if vaultKey != "" {
			m.markExpired(vaultKey, firstNonEmpty(session.AccountID, cleanAccount), session.Email, session.UpdatedAt.UTC(), redactFlowError(err, session.Cookies))
		}
	}
	return err
}

func (m *SessionManager) clearExpiredOnReimportLocked(vaultKey string, recUpdatedUTC time.Time) bool {
	st, exists := m.states[vaultKey]
	if !exists || st.Status != RotationStatusExpired {
		return false
	}
	if !st.ExpiredRevision.IsZero() && st.ExpiredRevision.Equal(recUpdatedUTC) {
		return true
	}
	st.Status = RotationStatusHealthy
	st.ConsecutiveFailures = 0
	st.ExpiredRevision = time.Time{}
	st.LastError = ""
	st.NextAttemptAt = time.Time{}
	m.states[vaultKey] = st
	return false
}

func (m *SessionManager) markExpired(vaultKey, accountID, email string, revision time.Time, cleanErr string) {
	now := m.now().UTC()
	m.mu.Lock()
	prev := m.states[vaultKey]
	if !prev.ExpiredRevision.IsZero() && !revision.IsZero() && revision.Before(prev.ExpiredRevision) {
		m.mu.Unlock()
		return
	}
	m.states[vaultKey] = AccountRotationState{
		AccountID:           firstNonEmpty(accountID, prev.AccountID),
		Email:               firstNonEmpty(CanonicalEmail(email), prev.Email),
		VaultKey:            vaultKey,
		Status:              RotationStatusExpired,
		ConsecutiveFailures: prev.ConsecutiveFailures,
		NextAttemptAt:       time.Time{},
		LastAttemptAt:       now,
		LastSuccessAt:       prev.LastSuccessAt,
		LastError:           cleanErr,
		ExpiredRevision:     revision.UTC(),
	}
	m.mu.Unlock()
}

func (m *SessionManager) lookupTargetByAccount(accountID string) (resolvedTarget, bool) {
	if accountID == "" {
		return resolvedTarget{}, false
	}
	if rt, ok := m.targetByAccount[accountID]; ok {
		return rt, true
	}
	if strings.Contains(accountID, "@") {
		canonical := CanonicalEmail(accountID)
		if rt, ok := m.targetByEmail[canonical]; ok {
			return rt, true
		}
		if vk, err := SessionVaultKey(canonical); err == nil {
			if rt, ok := m.targetByVaultKey[vk]; ok {
				return rt, true
			}
		}
	}
	return resolvedTarget{}, false
}

func (m *SessionManager) matchTarget(vaultKey string, rec SessionRecord) (resolvedTarget, bool) {
	if rt, ok := m.targetByVaultKey[vaultKey]; ok {
		return rt, true
	}
	if rec.AccountID != "" {
		if rt, ok := m.targetByAccount[rec.AccountID]; ok {
			return rt, true
		}
	}
	if email := CanonicalEmail(rec.Email); email != "" {
		if rt, ok := m.targetByEmail[email]; ok {
			return rt, true
		}
	}
	return resolvedTarget{}, false
}

func redactFlowError(err error, cookies []StoredCookie) string {
	if err == nil {
		return ""
	}
	msg := vault.Redact(err.Error())
	for _, c := range cookies {
		if len(c.Value) >= minCookieScrubLen {
			msg = strings.ReplaceAll(msg, c.Value, vault.RedactedPlaceholder)
			if esc := url.QueryEscape(c.Value); esc != c.Value && esc != "" {
				msg = strings.ReplaceAll(msg, esc, vault.RedactedPlaceholder)
			}
		}
	}
	return msg
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
