package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"slices"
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
	"github.com/HuangYuChuh/difflo/internal/ledger"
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
}

// QuotaSyncResult 记录单个账号执行上游实时余额同步的结果。
type QuotaSyncResult struct {
	AccountID string `json:"account_id"`
	Provider  string `json:"provider"`
	Status    string `json:"status"`
	Error     string `json:"error,omitempty"`
}

// QuotaReport 是 difflo quota 命令输出的脱敏账本与余额同步报告。
type QuotaReport struct {
	Version       string                `json:"version"`
	LedgerBackend string                `json:"ledger_backend"`
	SyncResults   []QuotaSyncResult     `json:"sync_results,omitempty"`
	Accounts      []domain.AccountState `json:"accounts"`
}

type accountUpserter interface {
	UpsertAccount(ctx context.Context, state domain.AccountState) error
}

type conditionalAccountUpserter interface {
	QuotaSnapshot(ctx context.Context) ([]domain.AccountState, map[string]uint64, error)
	UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error)
}

type accountRegistrar interface {
	conditionalAccountUpserter
	ConfigureAccount(ctx context.Context, state domain.AccountState, epoch uint64) (bool, error)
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

	resolvedAccounts := cfg.ResolvedAccounts()
	adapters := buildConfiguredAdapters(cfg, resolvedAccounts, v, assetStore)
	klingAdapter, err := configuredKling(ctx, cfg, resolvedAccounts, v, assetStore, dbPath)
	if err != nil {
		return nil, fmt.Errorf("configure kling: %w", err)
	}
	if klingAdapter != nil {
		adapters[kling.ProviderName] = klingAdapter
	}
	flowSessions, flowRotateInterval, err := configuredFlowSessions(cfg, resolvedAccounts, v, opts.FlowHTTPClient)
	if err != nil {
		if klingAdapter != nil {
			return nil, errors.Join(fmt.Errorf("configure flow sessions: %w", err), klingAdapter.Close())
		}
		return nil, fmt.Errorf("configure flow sessions: %w", err)
	}
	flowAdapter, err := configuredFlow(ctx, cfg, resolvedAccounts, v, dbPath, flowSessions, opts.FlowHTTPClient)
	if err != nil {
		if klingAdapter != nil {
			return nil, errors.Join(fmt.Errorf("configure flow: %w", err), klingAdapter.Close())
		}
		return nil, fmt.Errorf("configure flow: %w", err)
	}
	if flowAdapter != nil {
		adapters[flow.ProviderName] = flowAdapter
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
		FlowSessions:             flowSessions,
		FlowCookieRotateInterval: flowRotateInterval,
		Adapters:                 adapters,
	}, false)
	if err != nil {
		var closeErrs []error
		if klingAdapter != nil {
			closeErrs = append(closeErrs, klingAdapter.Close())
		}
		if flowAdapter != nil {
			closeErrs = append(closeErrs, flowAdapter.Close())
		}
		if len(closeErrs) > 0 {
			return nil, errors.Join(append([]error{err}, closeErrs...)...)
		}
		return nil, err
	}
	if klingAdapter != nil {
		rt.klingCloser = klingAdapter
	}
	if flowAdapter != nil {
		rt.flowCloser = flowAdapter
	}
	rt.DataDir = dataDir
	rt.VaultSource = vaultSource
	rt.Vault = v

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
		for _, state := range selectOwners(states, existingAccounts) {
			if existing, found := existingByID[state.ID]; found {
				delete(existingByID, state.ID)
				if sameAccount(state, existing) {
					state.Health = existing.Health
				} else if existing.ActiveSlots > 0 && existing.BindingID != "" {
					return nil, errors.Join(fmt.Errorf("account %q has pending tasks under another identity", state.ID), rt.Close(ctx))
				}
			}
			if err := registerAccount(ctx, registrar, state, epochs[state.ID]); err != nil {
				_ = rt.Close(ctx)
				return nil, fmt.Errorf("register account %q: %w", state.ID, err)
			}
		}
		for _, old := range existingByID {
			if old.Enabled {
				old.Enabled = false
				if err := registerAccount(ctx, registrar, old, epochs[old.ID]); err != nil {
					return nil, errors.Join(err, rt.Close(ctx))
				}
			}
		}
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
	if len(selected) == 0 {
		return nil, nil
	}
	if dbPath == "" {
		dbPath = ":memory:"
	}
	return kling.NewProvider(ctx, kling.Config{
		Accounts: selected, Assets: assets, Vault: v, JournalPath: dbPath,
		BypassProxy: cfg.Providers[kling.ProviderName].BypassProxy,
	})
}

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

func configuredFlow(ctx context.Context, cfg config.Config, accounts []config.AccountConfig,
	v vault.Vault, dbPath string, sessions *flow.SessionManager, httpClient *http.Client) (*flow.Adapter, error) {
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
			selected[acc.ID] = flow.AccountConfig{
				BaseURL:  baseURL,
				VaultKey: acc.VaultKey,
				ProxyURL: acc.ProxyURL,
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
		JournalPath:   dbPath,
		Accounts:      selected,
		CaptchaConfig: captchaCfg,
		HTTPClient:    httpClient,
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

func sameAccount(a, b domain.AccountState) bool {
	return a.Provider == b.Provider && a.BindingID == b.BindingID
}

func configuredStates(accounts []config.AccountConfig, adapters map[string]adapter.ProviderAdapter) []domain.AccountState {
	states := make([]domain.AccountState, 0, len(accounts))
	for _, acc := range accounts {
		adp := adapters[acc.Provider]
		state := toAccountState(acc, adp)
		if p, ok := adp.(*kling.Provider); ok {
			state.BindingID = p.BindingID(acc.ID)
			state.Capabilities.QueryOnly = acc.Region != string(kling.RegionCN)
		}
		states = append(states, state)
	}
	return states
}

// 已有在途任务的身份保持原账号。配置顺序变化不能让另一个别名获得第二份额度。
func selectOwners(configured, existing []domain.AccountState) []domain.AccountState {
	out := slices.Clone(configured)
	preferred := make(map[string]string)
	selected := make(map[string]string)
	for _, prev := range existing {
		if prev.BindingID == "" {
			continue
		}
		if prev.ActiveSlots > 0 {
			selected[prev.BindingID] = prev.ID
		} else if prev.Enabled {
			preferred[prev.BindingID] = prev.ID
		}
	}
	for _, a := range out {
		if a.Enabled && a.BindingID != "" && selected[a.BindingID] == "" && preferred[a.BindingID] == a.ID {
			selected[a.BindingID] = a.ID
		}
	}
	for i, a := range out {
		if !a.Enabled || a.BindingID == "" {
			continue
		}
		if owner := selected[a.BindingID]; owner == "" {
			selected[a.BindingID] = a.ID
		} else if owner != a.ID {
			out[i].Enabled = false
		}
	}
	return out
}

func toAccountState(acc config.AccountConfig, adp adapter.ProviderAdapter) domain.AccountState {
	caps := domain.CapabilitySet{}
	if acc.Capabilities != nil {
		caps = *acc.Capabilities
	} else if adp != nil {
		caps = adp.Capabilities()
	}

	buckets := make([]domain.CreditBucket, 0, len(acc.Buckets))
	for _, b := range acc.Buckets {
		buckets = append(buckets, domain.CreditBucket{
			Kind:           b.Kind,
			Remaining:      b.Remaining,
			KnownExact:     b.KnownExact,
			DailySoftLimit: b.DailySoftLimit,
			DailyUsed:      b.DailyUsed,
			ResetsAt:       b.ResetsAt,
		})
	}

	maxConc := acc.MaxConcurrency
	if maxConc <= 0 {
		maxConc = 1
	}

	return domain.AccountState{
		ID:             acc.ID,
		Provider:       acc.Provider,
		Alias:          acc.Alias,
		Channel:        acc.Channel,
		Enabled:        acc.Enabled,
		Priority:       acc.Priority,
		MaxConcurrency: maxConc,
		Capabilities:   caps,
		Buckets:        buckets,
	}
}

func registerAccount(ctx context.Context, registrar accountRegistrar, state domain.AccountState, epoch uint64) error {
	ok, err := registrar.ConfigureAccount(ctx, state, epoch)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("account %q changed during registration", state.ID)
	}
	return nil
}

// 查询命令只在视图中补全新账号，不能通过重新注册账号重算其他进程的预约。
func (r *Runtime) reportAccounts(persisted []domain.AccountState) []domain.AccountState {
	if r.inspection == nil {
		return persisted
	}
	byID := make(map[string]domain.AccountState, len(persisted))
	for _, state := range persisted {
		byID[state.ID] = state
	}
	accounts := make([]domain.AccountState, 0, len(r.inspection))
	for _, state := range selectOwners(r.inspection, persisted) {
		if prev, ok := byID[state.ID]; ok && sameAccount(state, prev) {
			prev.Enabled = state.Enabled
			state = prev
		}
		accounts = append(accounts, state)
	}
	return accounts
}

// SyncQuotas 对所有已启用且支持实时查余额的账号同步积分并写回账本（带在途防双扣与 TOCTOU 变更序号保护）。
func (r *Runtime) SyncQuotas(ctx context.Context) []QuotaSyncResult {
	if r == nil || r.Ledger == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		accounts []domain.AccountState
		epochs   map[string]uint64
		err      error
	)
	condUpserter, canCondUpsert := r.Ledger.(conditionalAccountUpserter)
	if canCondUpsert {
		accounts, epochs, err = condUpserter.QuotaSnapshot(ctx)
	} else {
		accounts, err = r.Ledger.Snapshot(ctx)
	}
	if err != nil {
		return []QuotaSyncResult{{
			Status: "error",
			Error:  gateway.SanitizeMessage(err.Error()),
		}}
	}

	upserter, canUpsert := r.Ledger.(accountUpserter)

	results := make([]QuotaSyncResult, 0, len(accounts))
	for _, acc := range r.reportAccounts(accounts) {
		if !acc.Enabled {
			continue
		}
		adp := r.adaptersByName[acc.Provider]
		if adp == nil {
			continue
		}
		snap, qErr := adp.Quota(ctx, acc.ID)
		if errors.Is(qErr, adapter.ErrQuotaUnsupported) {
			results = append(results, QuotaSyncResult{
				AccountID: acc.ID,
				Provider:  acc.Provider,
				Status:    "unsupported",
			})
			continue
		}
		if qErr != nil {
			results = append(results, QuotaSyncResult{
				AccountID: acc.ID,
				Provider:  acc.Provider,
				Status:    "error",
				Error:     gateway.SanitizeMessage(qErr.Error()),
			})
			continue
		}
		if (canUpsert || canCondUpsert) && len(snap.Buckets) > 0 {
			if canCondUpsert {
				acc.Buckets = snap.Buckets
				applied, uErr := condUpserter.UpsertAccountIfEpoch(ctx, acc, epochs[acc.ID])
				if uErr != nil {
					results = append(results, QuotaSyncResult{
						AccountID: acc.ID,
						Provider:  acc.Provider,
						Status:    "error",
						Error:     gateway.SanitizeMessage(uErr.Error()),
					})
					continue
				}
				if !applied {
					results = append(results, QuotaSyncResult{
						AccountID: acc.ID,
						Provider:  acc.Provider,
						Status:    "skipped_stale",
					})
					continue
				}
			} else {
				if canUpsert {
					acc.Buckets = ledger.MergeQuotaBuckets(acc.Buckets, snap.Buckets, time.Now().UTC())
					if uErr := upserter.UpsertAccount(ctx, acc); uErr != nil {
						results = append(results, QuotaSyncResult{
							AccountID: acc.ID,
							Provider:  acc.Provider,
							Status:    "error",
							Error:     gateway.SanitizeMessage(uErr.Error()),
						})
						continue
					}
				}
			}
		}
		results = append(results, QuotaSyncResult{
			AccountID: acc.ID,
			Provider:  acc.Provider,
			Status:    "synced",
		})
	}
	return results
}

// Quota 生成当前账本账号与积分桶快照（可选先执行实时余额同步）。
func (r *Runtime) Quota(ctx context.Context, syncLive bool) (QuotaReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.Ledger == nil {
		return QuotaReport{}, gateway.ErrServiceUnavailable
	}
	var syncResults []QuotaSyncResult
	if syncLive {
		syncResults = r.SyncQuotas(ctx)
	}
	accounts, err := r.Ledger.Snapshot(ctx)
	if err != nil {
		return QuotaReport{}, err
	}
	if accounts == nil {
		accounts = []domain.AccountState{}
	}
	return QuotaReport{
		Version:       r.Version,
		LedgerBackend: r.LedgerBackend,
		SyncResults:   syncResults,
		Accounts:      r.reportAccounts(accounts),
	}, nil
}

var _ ledger.Ledger = (*ledger.MemoryLedger)(nil)
