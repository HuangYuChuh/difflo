package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/dreamina"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/adapter/libtv"
	"github.com/HuangYuChuh/difflo/internal/adapter/payg"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// BuildOptions 允许 CLI 覆盖配置文件中的监听地址、数据目录或数据库路径。
type BuildOptions struct {
	InspectOnly     bool
	Addr            string
	APIToken        string
	PublicBaseURL   string
	Version         string
	DataDir         string
	DBPath          string
	MediaHTTPClient *http.Client
	FlowHTTPClient  *http.Client
	Logger          *slog.Logger
}

// BuildFromConfig 基于 JSON 配置装配完整运行时，注册已配置的官方适配器，
// 并在账本账号同步就绪后自动恢复未终态持久化任务。
func BuildFromConfig(ctx context.Context, cfg config.Config, opts BuildOptions) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	addr := strings.TrimSpace(opts.Addr)
	if addr == "" {
		addr = strings.TrimSpace(cfg.ListenAddr)
	}
	if addr == "" {
		addr = DefaultAddr
	}

	dataDir := strings.TrimSpace(opts.DataDir)
	if dataDir == "" {
		dataDir = strings.TrimSpace(cfg.DataDir)
	}

	dbPath := strings.TrimSpace(opts.DBPath)
	if dbPath == "" && dataDir != "" {
		dbPath = filepath.Join(dataDir, config.LedgerDBFileName)
	}

	var (
		v           vault.Vault
		vaultSource string
	)
	if dataDir != "" {
		key, src, err := config.ResolveVaultKeyWithSource(dataDir)
		if err != nil {
			return nil, fmt.Errorf("resolve vault key: %w", err)
		}
		fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
		clear(key)
		if err != nil {
			return nil, fmt.Errorf("init file vault: %w", err)
		}
		v = fv
		vaultSource = src
	} else {
		memKey := make([]byte, vault.AES256KeySize)
		mv, err := vault.NewMemoryVault(memKey)
		if err != nil {
			return nil, fmt.Errorf("init memory vault: %w", err)
		}
		v = mv
		vaultSource = "memory"
	}

	var assetStore staging.AssetStore
	if dataDir != "" {
		fs, err := staging.NewFileAssetStore(filepath.Join(dataDir, "assets"))
		if err != nil {
			return nil, fmt.Errorf("init asset store: %w", err)
		}
		assetStore = fs
	} else {
		assetStore = staging.NewMemoryAssetStore()
	}

	flowConsole, resolvedAccounts, err := initFlowConsole(cfg, cfg.ResolvedAccounts(), dataDir, dbPath, v, assetStore, opts.FlowHTTPClient, opts.Logger)
	if err != nil {
		return nil, fmt.Errorf("init flow console: %w", err)
	}
	klingConsole, resolvedAccounts, err := initKlingCatalog(cfg, resolvedAccounts, dataDir)
	if err != nil {
		return nil, fmt.Errorf("init kling catalog: %w", err)
	}
	adapters := buildConfiguredAdapters(cfg, resolvedAccounts, v, assetStore)
	klingAdapter, err := configuredKling(ctx, cfg, resolvedAccounts, v, assetStore, dbPath)
	if err != nil {
		return nil, fmt.Errorf("configure kling: %w", err)
	}
	if klingAdapter != nil {
		adapters[kling.ProviderName] = klingAdapter
	}
	flowSessions, flowRotateInterval, err := configuredFlowSessions(cfg, resolvedAccounts, v, opts.FlowHTTPClient, opts.Logger)
	if err != nil {
		if klingAdapter != nil {
			return nil, errors.Join(fmt.Errorf("configure flow sessions: %w", err), klingAdapter.Close())
		}
		return nil, fmt.Errorf("configure flow sessions: %w", err)
	}
	flowAdapter, err := configuredFlow(ctx, cfg, resolvedAccounts, v, assetStore, dbPath, flowSessions, opts.FlowHTTPClient)
	if err != nil {
		if klingAdapter != nil {
			return nil, errors.Join(fmt.Errorf("configure flow: %w", err), klingAdapter.Close())
		}
		return nil, fmt.Errorf("configure flow: %w", err)
	}
	var dynFlow *dynamicFlowAdapter
	_, hasFlowProvider := cfg.Providers[flow.ProviderName]
	if flowAdapter != nil || (hasFlowProvider && cfg.ProviderEnabled(flow.ProviderName)) {
		dynFlow = newDynamicFlowAdapter(flowAdapter)
		adapters[flow.ProviderName] = dynFlow
	}

	publicBaseURL := strings.TrimSpace(opts.PublicBaseURL)
	if publicBaseURL == "" {
		publicBaseURL = strings.TrimSpace(cfg.PublicBaseURL)
	}

	var prunePolicy staging.PrunePolicy
	if cfg.AssetRetentionHours > 0 {
		prunePolicy.MaxAge = time.Duration(cfg.AssetRetentionHours) * time.Hour
	}
	if cfg.AssetMaxTotalMB > 0 {
		prunePolicy.MaxTotalBytes = cfg.AssetMaxTotalMB << 20
	}

	apiToken := strings.TrimSpace(opts.APIToken)
	if apiToken == "" {
		apiToken = config.ResolveAPIToken(cfg)
	}

	flowLogStore, err := newFlowRequestLogStore(ctx, dbPath)
	if err != nil {
		var closeErrs []error
		if klingAdapter != nil {
			closeErrs = append(closeErrs, klingAdapter.Close())
		}
		if dynFlow != nil {
			closeErrs = append(closeErrs, dynFlow.Close())
		}
		if len(closeErrs) > 0 {
			return nil, errors.Join(append([]error{fmt.Errorf("init flow request logs: %w", err)}, closeErrs...)...)
		}
		return nil, fmt.Errorf("init flow request logs: %w", err)
	}
	flowTestPage := newFlowTestPageService(flowConsole, flowLogStore)
	var flowCaptchaStatus gateway.FlowCaptchaStatusService
	flowProvCfg := cfg.Providers[flow.ProviderName]
	if dynFlow != nil || flowAdapter != nil || len(flowProvCfg.EffectiveCaptchaPool()) > 0 {
		var statusPool *flow.CaptchaPool
		if len(flowProvCfg.EffectiveCaptchaPool()) > 0 {
			capClient, poolErr := flow.NewHTTPClient(flow.DefaultValidationTimeout, "", flowProvCfg.ShouldBypassProxy(flow.ProviderName))
			if poolErr == nil {
				if opts.FlowHTTPClient != nil {
					capClient = opts.FlowHTTPClient
				}
				if p, err := buildFlowCaptchaPool(flowProvCfg, v, capClient); err == nil {
					statusPool = p
				}
			}
		}
		flowCaptchaStatus = newFlowCaptchaStatusService(statusPool, dynFlow, flowProvCfg.EffectiveCaptchaStrategy())
	}
	var (
		klingConsoleGW *klingConsoleGatewayAdapter
		klingTestPage  *klingTestPageService
		klingTools     KlingToolsService
	)
	if klingConsole != nil {
		klingConsoleGW = newKlingConsoleGatewayAdapter(klingConsole)
		klingTestPage = newKlingTestPageService(
			klingConsole,
			flowLogStore,
			assetStore,
			opts.MediaHTTPClient,
			cfg.Providers[kling.ProviderName].BypassProxy,
			cfg.Providers[kling.ProviderName].ExtraMediaDomains,
		)
	}
	if klingAdapter != nil || klingConsole != nil {
		klingTools = newKlingToolsService(klingAdapter, klingConsole, nil, flowLogStore)
	}

	rt, err := buildRuntime(ctx, Config{
		InspectOnly:              opts.InspectOnly,
		Addr:                     addr,
		APIToken:                 apiToken,
		PublicBaseURL:            publicBaseURL,
		Version:                  opts.Version,
		DBPath:                   dbPath,
		AssetStore:               assetStore,
		AssetPrunePolicy:         prunePolicy,
		PersistOutputs:           true,
		MediaHTTPClient:          opts.MediaHTTPClient,
		KlingBypassProxy:         cfg.Providers[kling.ProviderName].BypassProxy,
		KlingExtraMediaDomains:   cfg.Providers[kling.ProviderName].ExtraMediaDomains,
		FlowSessions:             flowSessions,
		FlowCookieRotateInterval: flowRotateInterval,
		FlowConsole:              flowConsole,
		FlowTestPage:             flowTestPage,
		FlowRequestLogs:          flowLogStore,
		FlowCaptchaStatus:        flowCaptchaStatus,
		UnifiedRequestLogs:       flowLogStore,
		KlingConsoleGateway:      klingConsoleGW,
		KlingTestPage:            klingTestPage,
		KlingTools:               klingTools,
		Adapters:                 adapters,
	}, false)
	if err != nil {
		var closeErrs []error
		if klingTestPage != nil {
			closeErrs = append(closeErrs, klingTestPage.Close())
		}
		if klingConsoleGW != nil {
			closeErrs = append(closeErrs, klingConsoleGW.Close())
		}
		closeErrs = append(closeErrs, flowTestPage.Close(), flowLogStore.Close())
		if klingAdapter != nil {
			closeErrs = append(closeErrs, klingAdapter.Close())
		}
		if dynFlow != nil {
			closeErrs = append(closeErrs, dynFlow.Close())
		}
		return nil, errors.Join(append([]error{err}, closeErrs...)...)
	}
	rt.flowTestPageCloser = flowTestPage
	rt.flowLogsCloser = flowLogStore
	if klingTestPage != nil {
		rt.klingTestPageCloser = klingTestPage
	}
	if klingConsoleGW != nil {
		rt.klingOAuthCloser = klingConsoleGW
	}
	if klingAdapter != nil {
		rt.klingCloser = klingAdapter
	}
	if dynFlow != nil {
		rt.flowCloser = dynFlow
	}
	rt.DataDir = dataDir
	rt.VaultSource = vaultSource
	rt.Vault = v
	flowConsole.attachRuntime(rt, dynFlow)
	if klingConsole != nil {
		klingConsole.attachRuntime(rt, klingAdapter)
		rt.KlingConsole = klingConsole
	}

	states := configuredStates(resolvedAccounts, adapters)
	if opts.InspectOnly {
		rt.inspection = states
		return rt, nil
	}

	if err := rt.Engine.ClaimExecution(ctx); err != nil {
		return nil, errors.Join(err, rt.Close(ctx))
	}
	if registrar, ok := rt.Ledger.(accountRegistrar); ok {
		existingAccounts, epochs, err := registrar.QuotaSnapshot(ctx)
		if err != nil {
			_ = rt.Close(ctx)
			return nil, fmt.Errorf("snapshot existing ledger accounts: %w", err)
		}
		existingByID := make(map[string]domain.AccountState, len(existingAccounts))
		for _, existing := range existingAccounts {
			existingByID[existing.ID] = existing
		}
		registered := make([]domain.AccountState, 0, len(states))
		for _, state := range selectOwners(states, existingAccounts) {
			if existing, found := existingByID[state.ID]; found {
				delete(existingByID, state.ID)
				if sameAccount(state, existing) {
					state = mergePersistedAccountState(state, existing)
				} else if existing.ActiveSlots > 0 && existing.BindingID != "" {
					return nil, errors.Join(fmt.Errorf("account %q has pending tasks under another identity", state.ID), rt.Close(ctx))
				}
			}
			if err := registerAccount(ctx, registrar, state, epochs[state.ID]); err != nil {
				_ = rt.Close(ctx)
				return nil, fmt.Errorf("register account %q: %w", state.ID, err)
			}
			registered = append(registered, state)
		}
		for _, old := range existingByID {
			if old.Enabled {
				old.Enabled = false
				if err := registerAccount(ctx, registrar, old, epochs[old.ID]); err != nil {
					return nil, errors.Join(err, rt.Close(ctx))
				}
			}
			if rt.FlowSessions != nil && strings.EqualFold(old.Provider, flow.ProviderName) {
				rt.FlowSessions.SetAccountDisabled(old.ID, true)
			}
		}
		rt.syncFlowAccountRuntimeState(registered)
	}

	if err := rt.Engine.Recover(ctx); err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("recover engine jobs: %w", err)
	}

	return rt, nil
}

func configuredKling(ctx context.Context, cfg config.Config, accounts []config.AccountConfig,
	v vault.Vault, assets staging.AssetStore, dbPath string) (*kling.Provider, error) {
	if !cfg.ProviderEnabled(kling.ProviderName) {
		return nil, nil
	}
	selected := make(map[string]kling.AccountConfig)
	for _, acc := range accounts {
		if acc.Provider == kling.ProviderName {
			selected[acc.ID] = kling.AccountConfig{
				Region:              kling.Region(acc.Region),
				PreferWatermarkFree: acc.PreferWatermarkFree,
			}
		}
	}
	_, hasKlingProvider := cfg.Providers[kling.ProviderName]
	if len(selected) == 0 && !hasKlingProvider {
		return nil, nil
	}
	if dbPath == "" {
		dbPath = ":memory:"
	}
	provCfg := cfg.Providers[kling.ProviderName]
	return kling.NewProvider(ctx, kling.Config{
		Accounts:          selected,
		Assets:            assets,
		Vault:             v,
		JournalPath:       dbPath,
		BypassProxy:       provCfg.BypassProxy,
		ExtraMediaDomains: provCfg.ExtraMediaDomains,
	})
}

func buildConfiguredAdapters(
	cfg config.Config,
	accounts []config.AccountConfig,
	v vault.Vault,
	assetStore staging.AssetStore,
) map[string]adapter.ProviderAdapter {
	adapters := make(map[string]adapter.ProviderAdapter)

	dreaminaAccounts := make(map[string]dreamina.AccountConfig)
	libtvAccounts := make(map[string]libtv.AccountConfig)
	paygAccounts := make(map[string]payg.AccountConfig)

	for _, acc := range accounts {
		switch acc.Provider {
		case dreamina.ProviderName:
			dreaminaAccounts[acc.ID] = dreamina.AccountConfig{
				HomeDir:        acc.HomeDir,
				ExpectedUserID: acc.ExpectedUserID,
				ExtraEnv:       acc.ExtraEnv,
			}
		case "libtv":
			libtvAccounts[acc.ID] = libtv.AccountConfig{
				ExpectedMember: acc.ExpectedMember,
				ProjectPrefix:  acc.ProjectPrefix,
			}
		case payg.DefaultProviderName:
			baseURL := acc.BaseURL
			if baseURL == "" {
				if pc, ok := cfg.Providers[payg.DefaultProviderName]; ok {
					baseURL = pc.Endpoint
				}
			}
			paygAccounts[acc.ID] = payg.AccountConfig{
				BaseURL:      baseURL,
				VaultKey:     acc.VaultKey,
				CostPerImage: acc.CostPerImage,
				QuotaURL:     acc.QuotaURL,
			}
		}
	}

	if cfg.ProviderEnabled(dreamina.ProviderName) {
		var binary string
		if pc, ok := cfg.Providers[dreamina.ProviderName]; ok {
			binary = pc.Binary
		}
		adapters[dreamina.ProviderName] = dreamina.New(dreamina.Config{
			Binary:   binary,
			Accounts: dreaminaAccounts,
		})
	}

	if pc, hasLibTV := cfg.Providers["libtv"]; (hasLibTV && pc.IsEnabled()) || len(libtvAccounts) > 0 {
		if cfg.ProviderEnabled("libtv") {
			var refLoader libtv.ReferenceLoader
			if assetStore != nil {
				refLoader = func(ctx context.Context, refID string) (libtv.ReferenceAsset, error) {
					loaded, err := assetStore.Load(ctx, refID)
					if err != nil {
						return libtv.ReferenceAsset{}, err
					}
					return libtv.ReferenceAsset{
						Filename:    loaded.Meta.Filename,
						ContentType: loaded.Meta.MimeType,
						Data:        loaded.Data,
					}, nil
				}
			}
			mcpEndpoint := strings.TrimSpace(pc.Endpoint)
			if mcpEndpoint == "" {
				mcpEndpoint = libtv.DefaultMCPEndpointURL()
			}
			bypassLibTVProxy := pc.ShouldBypassProxy("libtv")
			adapters["libtv"] = libtv.New(libtv.Config{
				MCPEndpoint:     mcpEndpoint,
				Vault:           v,
				BypassProxy:     &bypassLibTVProxy,
				Accounts:        libtvAccounts,
				ReferenceLoader: refLoader,
			})
		}
	}

	if pc, hasPayg := cfg.Providers[payg.DefaultProviderName]; (hasPayg && pc.IsEnabled()) || len(paygAccounts) > 0 {
		if cfg.ProviderEnabled(payg.DefaultProviderName) {
			var caps domain.CapabilitySet
			if pc.Capabilities != nil {
				caps = *pc.Capabilities
			}
			var paygHTTP *http.Client
			if pc.ShouldBypassProxy(payg.DefaultProviderName) {
				paygHTTP = mcpclient.NewHTTPClient(0, true)
			}
			adapters[payg.DefaultProviderName] = payg.New(payg.Config{
				Name:         payg.DefaultProviderName,
				Vault:        v,
				Accounts:     paygAccounts,
				Capabilities: caps,
				HTTPClient:   paygHTTP,
			})
		}
	}

	return adapters
}
