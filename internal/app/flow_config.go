package app

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func configuredFlowSessions(
	cfg config.Config,
	accounts []config.AccountConfig,
	v vault.Vault,
	httpClient *http.Client,
) (*flow.SessionManager, *time.Duration, error) {
	if !cfg.ProviderEnabled(flow.ProviderName) {
		return nil, nil, nil
	}
	pc, hasProvider := cfg.Providers[flow.ProviderName]
	var flowAccounts []config.AccountConfig
	for _, acc := range accounts {
		if strings.EqualFold(acc.Provider, flow.ProviderName) {
			flowAccounts = append(flowAccounts, acc)
		}
	}
	if !hasProvider && len(flowAccounts) == 0 && !vaultHasFlowSessions(v) {
		return nil, nil, nil
	}

	var (
		rotateIntervalPtr *time.Duration
		smInterval        time.Duration
	)
	if hasProvider {
		d, hasInterval, err := pc.ParseCookieRotateInterval()
		if err != nil {
			return nil, nil, err
		}
		if hasInterval {
			rotateIntervalPtr = &d
			if d > 0 {
				smInterval = d
			}
		}
	}

	bypassProxy := pc.ShouldBypassProxy(flow.ProviderName)
	targets := make([]flow.AccountTarget, 0, len(flowAccounts))
	for _, acc := range flowAccounts {
		targets = append(targets, flow.AccountTarget{
			AccountID:   acc.ID,
			VaultKey:    acc.VaultKey,
			BaseURL:     acc.BaseURL,
			ProxyURL:    acc.ProxyURL,
			BypassProxy: bypassProxy,
			Disabled:    !acc.Enabled,
		})
	}

	mgr, err := flow.NewSessionManager(flow.SessionManagerConfig{
		Vault:          v,
		Accounts:       targets,
		DefaultBaseURL: strings.TrimSpace(pc.Endpoint),
		BypassProxy:    bypassProxy,
		HTTPClient:     httpClient,
		Interval:       smInterval,
	})
	if err != nil {
		return nil, nil, err
	}
	return mgr, rotateIntervalPtr, nil
}

func vaultHasFlowSessions(v vault.Vault) bool {
	if v == nil {
		return false
	}
	for _, key := range v.List() {
		if strings.HasPrefix(key, flow.SessionPrefix) {
			return true
		}
	}
	return false
}

func configuredFlow(
	ctx context.Context,
	cfg config.Config,
	accounts []config.AccountConfig,
	v vault.Vault,
	assets staging.AssetStore,
	dbPath string,
	sessions *flow.SessionManager,
	httpClient *http.Client,
) (*flow.Adapter, error) {
	if !cfg.ProviderEnabled(flow.ProviderName) {
		return nil, nil
	}
	prov := cfg.Providers[flow.ProviderName]
	selected := make(map[string]flow.AccountConfig)
	for _, acc := range accounts {
		if acc.Provider == flow.ProviderName {
			baseURL := strings.TrimSpace(acc.BaseURL)
			if baseURL == "" {
				baseURL = strings.TrimSpace(prov.Endpoint)
			}
			tier, _ := domain.ParseFlowTier(acc.Tier)
			selected[acc.ID] = flow.AccountConfig{
				BaseURL:  baseURL,
				VaultKey: acc.VaultKey,
				ProxyURL: acc.ProxyURL,
				Tier:     tier,
			}
		}
	}
	if len(selected) == 0 {
		return nil, nil
	}
	if dbPath == "" {
		dbPath = ":memory:"
	}
	var captchaCfg *flow.CaptchaConfig
	if prov.Captcha != nil {
		captchaCfg = &flow.CaptchaConfig{
			Provider: prov.Captcha.Provider,
			BaseURL:  prov.Captcha.BaseURL,
			APIKey:   prov.Captcha.APIKey,
			VaultKey: prov.Captcha.VaultKey,
			Vault:    v,
			TaskType: prov.Captcha.TaskType,
		}
	}
	return flow.New(ctx, flow.Config{
		BaseURL:       prov.Endpoint,
		BypassProxy:   prov.BypassProxy,
		Vault:         v,
		Sessions:      sessions,
		AssetStore:    assets,
		JournalPath:   dbPath,
		Accounts:      selected,
		CaptchaConfig: captchaCfg,
		HTTPClient:    httpClient,
	})
}
