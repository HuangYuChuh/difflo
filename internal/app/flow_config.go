package app

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func configuredFlowSessions(
	cfg config.Config,
	accounts []config.AccountConfig,
	v vault.Vault,
	httpClient *http.Client,
	logger *slog.Logger,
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
		Logger:         logger,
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
	var captchaPool *flow.CaptchaPool
	if len(prov.EffectiveCaptchaPool()) > 0 {
		capClient, err := flow.NewHTTPClient(flow.DefaultValidationTimeout, "", prov.ShouldBypassProxy(flow.ProviderName))
		if err != nil {
			return nil, err
		}
		if httpClient != nil {
			capClient = httpClient
		}
		pool, err := buildFlowCaptchaPool(prov, v, capClient)
		if err != nil {
			return nil, err
		}
		captchaPool = pool
	}
	return flow.New(ctx, flow.Config{
		BaseURL:     prov.Endpoint,
		BypassProxy: prov.BypassProxy,
		Vault:       v,
		Sessions:    sessions,
		AssetStore:  assets,
		JournalPath: dbPath,
		Accounts:    selected,
		CaptchaPool: captchaPool,
		HTTPClient:  httpClient,
	})
}

func buildFlowCaptchaPool(
	prov config.ProviderConfig,
	v vault.Vault,
	httpClient *http.Client,
) (*flow.CaptchaPool, error) {
	entriesCfg := prov.EffectiveCaptchaPool()
	if len(entriesCfg) == 0 {
		return nil, nil
	}
	entries := make([]flow.CaptchaPoolEntry, 0, len(entriesCfg))
	for _, c := range entriesCfg {
		entries = append(entries, flow.CaptchaPoolEntry{
			ID:       c.Name,
			Name:     c.Name,
			Provider: c.Provider,
			Config: flow.CaptchaConfig{
				Provider:   c.Provider,
				BaseURL:    c.BaseURL,
				APIKey:     c.APIKey,
				VaultKey:   c.VaultKey,
				Vault:      v,
				TaskType:   c.TaskType,
				HTTPClient: httpClient,
			},
			Weight:   c.Weight,
			Priority: c.Priority,
			Enabled:  c.Enabled,
		})
	}
	return flow.NewCaptchaPool(flow.CaptchaPoolConfig{
		Strategy:             prov.EffectiveCaptchaStrategy(),
		Entries:              entries,
		Vault:                v,
		HTTPClient:           httpClient,
		SkipCooldownBlocking: len(prov.CaptchaPool) == 0 && prov.Captcha != nil,
	})
}

type flowCaptchaStatusService struct {
	pool     *flow.CaptchaPool
	dynFlow  *dynamicFlowAdapter
	strategy string
}

func newFlowCaptchaStatusService(pool *flow.CaptchaPool, dynFlow *dynamicFlowAdapter, strategy string) gateway.FlowCaptchaStatusService {
	if strategy == "" {
		strategy = flow.CaptchaStrategyBalanced
	}
	return &flowCaptchaStatusService{pool: pool, dynFlow: dynFlow, strategy: strategy}
}

func (s *flowCaptchaStatusService) CaptchaPoolStatus(_ context.Context) gateway.FlowCaptchaPoolStatusView {
	if s == nil {
		return gateway.FlowCaptchaPoolStatusView{
			Strategy:  flow.CaptchaStrategyBalanced,
			Providers: []gateway.FlowCaptchaProviderStatusView{},
		}
	}
	snap := flow.CaptchaPoolStatus{Strategy: s.strategy}
	var fromActive bool
	if s.dynFlow != nil {
		func() {
			cur, release := s.dynFlow.acquire()
			defer release()
			if cur != nil {
				snap = cur.CaptchaStatus()
				if len(snap.Providers) == 0 && s.strategy != "" {
					snap.Strategy = s.strategy
				}
				fromActive = true
			}
		}()
	}
	if !fromActive && s.pool != nil {
		snap = s.pool.Status()
	}
	strategy := snap.Strategy
	if strategy == "" {
		strategy = s.strategy
	}
	providers := make([]gateway.FlowCaptchaProviderStatusView, len(snap.Providers))
	for i, p := range snap.Providers {
		providers[i] = gateway.FlowCaptchaProviderStatusView{
			ID:                  p.ID,
			Name:                p.Name,
			Provider:            p.Provider,
			Enabled:             p.Enabled,
			Priority:            p.Priority,
			Weight:              p.Weight,
			Status:              string(p.Status),
			CooldownUntil:       p.CooldownUntil,
			CooldownRemainingS:  p.CooldownRemainingS,
			CooldownReason:      p.CooldownReason,
			ConsecutiveFailures: p.ConsecutiveFailures,
		}
	}
	return gateway.FlowCaptchaPoolStatusView{Strategy: strategy, Providers: providers}
}
