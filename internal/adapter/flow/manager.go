package flow

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
	Logger           *slog.Logger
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
	baseClient       *http.Client
	defaultClient    *http.Client
	interval         time.Duration
	initialBackoff   time.Duration
	maxBackoff       time.Duration
	now              func() time.Time
	logger           *slog.Logger

	mu                sync.RWMutex
	targets           []resolvedTarget
	targetByAccount   map[string]resolvedTarget
	targetByVaultKey  map[string]resolvedTarget
	targetByEmail     map[string]resolvedTarget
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

	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	resolved, byAccount, byVaultKey, byEmail, err := buildResolvedTargets(cfg.Accounts, cfg.HTTPClient, defaultClient, cfg.BypassProxy)
	if err != nil {
		return nil, err
	}

	return &SessionManager{
		vault:             cfg.Vault,
		defaultBaseURL:    defaultBase,
		rotateCookiesURL:  rotateURL,
		bypassProxy:       cfg.BypassProxy,
		baseClient:        cfg.HTTPClient,
		defaultClient:     defaultClient,
		interval:          interval,
		initialBackoff:    initialBackoff,
		maxBackoff:        maxBackoff,
		now:               nowFn,
		logger:            logger,
		targets:           resolved,
		targetByAccount:   byAccount,
		targetByVaultKey:  byVaultKey,
		targetByEmail:     byEmail,
		states:            make(map[string]AccountRotationState),
		inFlight:          make(map[string]bool),
		disabledOverrides: make(map[string]bool),
	}, nil
}

func buildResolvedTargets(
	accounts []AccountTarget,
	baseHTTPClient *http.Client,
	defaultClient *http.Client,
	defaultBypassProxy bool,
) ([]resolvedTarget, map[string]resolvedTarget, map[string]resolvedTarget, map[string]resolvedTarget, error) {
	resolved := make([]resolvedTarget, 0, len(accounts))
	byAccount := make(map[string]resolvedTarget, len(accounts))
	byVaultKey := make(map[string]resolvedTarget, len(accounts))
	byEmail := make(map[string]resolvedTarget, len(accounts))

	for _, raw := range accounts {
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
				return nil, nil, nil, nil, fmt.Errorf("flow: account %q has invalid base URL: %w", t.AccountID, err)
			}
		}
		if t.RotateCookiesURL != "" {
			if _, err := parseEndpointURL(t.RotateCookiesURL); err != nil {
				return nil, nil, nil, nil, fmt.Errorf("flow: account %q has invalid rotate cookies URL: %w", t.AccountID, err)
			}
		}
		if t.ProxyURL != "" {
			if _, err := parseProxyURL(t.ProxyURL); err != nil {
				return nil, nil, nil, nil, fmt.Errorf("flow: account %q has invalid proxy URL: %w", t.AccountID, err)
			}
		}

		client := t.HTTPClient
		if client == nil {
			switch {
			case t.ProxyURL != "":
				var err error
				client, err = NewHTTPClientWithBase(baseHTTPClient, DefaultValidationTimeout, t.ProxyURL, t.BypassProxy)
				if err != nil {
					return nil, nil, nil, nil, fmt.Errorf("flow: account %q proxy client: %s", t.AccountID, vault.Redact(err.Error()))
				}
			case baseHTTPClient != nil:
				client = baseHTTPClient
			case t.BypassProxy != defaultBypassProxy:
				var err error
				client, err = NewHTTPClient(DefaultValidationTimeout, "", t.BypassProxy)
				if err != nil {
					return nil, nil, nil, nil, fmt.Errorf("flow: account %q client: %w", t.AccountID, err)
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
	return resolved, byAccount, byVaultKey, byEmail, nil
}

// UpdateTargets 在不丢失已有轮换状态与 logger 的前提下热更新账号目标配置。
func (m *SessionManager) UpdateTargets(accounts []AccountTarget) error {
	if m == nil {
		return nil
	}
	resolved, byAccount, byVaultKey, byEmail, err := buildResolvedTargets(accounts, m.baseClient, m.defaultClient, m.bypassProxy)
	if err != nil {
		return err
	}
	nextOverrides := make(map[string]bool, len(resolved))
	for _, rt := range resolved {
		if rt.target.AccountID != "" {
			nextOverrides[rt.target.AccountID] = rt.target.Disabled
		}
	}
	m.mu.Lock()
	m.targets = resolved
	m.targetByAccount = byAccount
	m.targetByVaultKey = byVaultKey
	m.targetByEmail = byEmail
	m.disabledOverrides = nextOverrides
	m.mu.Unlock()
	return nil
}

// ClearExpiredIfNewer 在用户重新导入更新版本的会话 Cookie 后立即清除陈旧的 expired 或退避失败状态。
func (m *SessionManager) ClearExpiredIfNewer(vaultKey string, recUpdatedUTC time.Time) {
	if m == nil {
		return
	}
	vk := strings.TrimSpace(vaultKey)
	if vk == "" {
		return
	}
	updatedUTC := recUpdatedUTC.UTC()
	m.mu.Lock()
	m.clearExpiredOnReimportLocked(vk, updatedUTC)
	if st, exists := m.states[vk]; exists && st.Status == RotationStatusBackingOff {
		if st.LastAttemptAt.IsZero() || updatedUTC.After(st.LastAttemptAt.UTC()) {
			st.Status = RotationStatusHealthy
			st.ConsecutiveFailures = 0
			st.LastError = ""
			st.NextAttemptAt = time.Time{}
			m.states[vk] = st
		}
	}
	m.mu.Unlock()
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
	resolvedID := firstNonEmpty(accountID, prev.AccountID)
	resolvedEmail := firstNonEmpty(CanonicalEmail(email), prev.Email)
	if rt, ok := m.matchTargetLocked(vaultKey, SessionRecord{AccountID: resolvedID, Email: resolvedEmail}); ok && rt.target.ProxyURL != "" {
		cleanErr = redactSecrets(cleanErr, appendProxySecrets(nil, rt.target.ProxyURL)...)
	}
	failures := prev.ConsecutiveFailures
	m.states[vaultKey] = AccountRotationState{
		AccountID:           resolvedID,
		Email:               resolvedEmail,
		VaultKey:            vaultKey,
		Status:              RotationStatusExpired,
		ConsecutiveFailures: failures,
		NextAttemptAt:       time.Time{},
		LastAttemptAt:       now,
		LastSuccessAt:       prev.LastSuccessAt,
		LastError:           cleanErr,
		ExpiredRevision:     revision.UTC(),
	}
	m.mu.Unlock()
	m.logRotation(RotationStatusExpired, resolvedID, resolvedEmail, vaultKey, false, cleanErr, time.Time{}, failures)
}

func (m *SessionManager) lookupTargetByAccount(accountID string) (resolvedTarget, bool) {
	if accountID == "" {
		return resolvedTarget{}, false
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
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
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.matchTargetLocked(vaultKey, rec)
}

func (m *SessionManager) matchTargetLocked(vaultKey string, rec SessionRecord) (resolvedTarget, bool) {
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

func (m *SessionManager) logRotation(
	outcome RotationStatus,
	accountID string,
	email string,
	vaultKey string,
	cookiesUpdated bool,
	cleanErr string,
	nextAttemptAt time.Time,
	consecutiveFailures int,
) {
	if m == nil || m.logger == nil {
		return
	}
	id := firstNonEmpty(accountID, email, vaultKey)
	nextStr := ""
	if !nextAttemptAt.IsZero() {
		nextStr = nextAttemptAt.UTC().Format(time.RFC3339)
	}
	attrs := []slog.Attr{
		slog.String("account_id", id),
		slog.String("outcome", string(outcome)),
		slog.String("rotation_status", string(outcome)),
		slog.Bool("cookies_updated", cookiesUpdated),
		slog.Int("consecutive_failures", consecutiveFailures),
	}
	if nextStr != "" {
		attrs = append(attrs, slog.String("next_attempt_at", nextStr))
	}
	if outcome != RotationStatusHealthy && cleanErr != "" {
		safeErr := vault.Redact(cleanErr)
		attrs = append(attrs,
			slog.String("reason", safeErr),
			slog.String("error", safeErr),
		)
	}
	switch outcome {
	case RotationStatusHealthy:
		m.logger.LogAttrs(context.Background(), slog.LevelInfo, "flow cookie rotation completed", attrs...)
	case RotationStatusExpired:
		m.logger.LogAttrs(context.Background(), slog.LevelError, "flow cookie rotation expired", attrs...)
	default:
		m.logger.LogAttrs(context.Background(), slog.LevelWarn, "flow cookie rotation backing off", attrs...)
	}
}

func appendProxySecrets(secrets []string, proxyURL string) []string {
	trimmed := strings.TrimSpace(proxyURL)
	if trimmed == "" {
		return secrets
	}
	secrets = append(secrets, trimmed)
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User == nil {
		return secrets
	}
	if ui := parsed.User.String(); ui != "" {
		secrets = append(secrets, ui)
		encUser, encPass, hasEncPass := strings.Cut(ui, ":")
		if hasEncPass && encPass != "" {
			secrets = append(secrets, encPass)
		}
		if len(encUser) >= 4 {
			secrets = append(secrets, encUser)
		}
	}
	if pass, ok := parsed.User.Password(); ok && pass != "" {
		secrets = append(secrets, pass)
	}
	if user := parsed.User.Username(); len(user) >= 4 {
		secrets = append(secrets, user)
	}
	return secrets
}

func redactFlowError(err error, cookies []StoredCookie) string {
	if err == nil {
		return ""
	}
	return redactSecrets(err.Error(), appendCookieSecrets(nil, cookies)...)
}

func redactFlowErrorWithProxy(err error, cookies []StoredCookie, proxyURL string) string {
	if err == nil {
		return ""
	}
	secrets := appendCookieSecrets(nil, cookies)
	secrets = appendProxySecrets(secrets, proxyURL)
	return redactSecrets(err.Error(), secrets...)
}

func sanitizedRotationError(orig error, cleanMsg string) error {
	if orig == nil {
		return nil
	}
	switch {
	case errors.Is(orig, ErrSessionExpired):
		return fmt.Errorf("%w: %s (%w)", ErrSessionExpired, cleanMsg, ErrSessionInvalid)
	case errors.Is(orig, ErrTransient):
		if errors.Is(orig, ErrSessionInvalid) {
			return fmt.Errorf("%w: %s (%w)", ErrTransient, cleanMsg, ErrSessionInvalid)
		}
		return fmt.Errorf("%w: %s", ErrTransient, cleanMsg)
	default:
		return errors.New(cleanMsg)
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
