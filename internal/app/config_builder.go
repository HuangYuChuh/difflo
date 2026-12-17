package app

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/dreamina"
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
	Addr            string
	APIToken        string
	PublicBaseURL   string
	Version         string
	DataDir         string
	DBPath          string
	MediaHTTPClient *http.Client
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
	UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error)
}

type activeHoldInspector interface {
	ActivePreDeducted(ctx context.Context) (map[string]map[domain.BucketKind]float64, error)
}

// BuildFromConfig 基于 JSON 配置装配完整运行时，注册 dreamina、libtv 与 payg 官方适配器，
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
		Addr:             addr,
		APIToken:         apiToken,
		PublicBaseURL:    publicBaseURL,
		Version:          opts.Version,
		DBPath:           dbPath,
		AssetStore:       assetStore,
		AssetPrunePolicy: prunePolicy,
		PersistOutputs:   true,
		MediaHTTPClient:  opts.MediaHTTPClient,
		Adapters:         adapters,
	}, false)
	if err != nil {
		return nil, err
	}
	rt.DataDir = dataDir
	rt.VaultSource = vaultSource
	rt.Vault = v

	if upserter, ok := rt.Ledger.(accountUpserter); ok {
		existingAccounts, err := rt.Ledger.Snapshot(ctx)
		if err != nil {
			_ = rt.Close(ctx)
			return nil, fmt.Errorf("snapshot existing ledger accounts: %w", err)
		}
		var activeHolds map[string]map[domain.BucketKind]float64
		if inspector, ok := rt.Ledger.(activeHoldInspector); ok {
			activeHolds, err = inspector.ActivePreDeducted(ctx)
			if err != nil {
				_ = rt.Close(ctx)
				return nil, fmt.Errorf("inspect active ledger holds: %w", err)
			}
		}
		existingByID := make(map[string]domain.AccountState, len(existingAccounts))
		for _, existing := range existingAccounts {
			if byBucket := activeHolds[existing.ID]; len(byBucket) > 0 {
				for i := range existing.Buckets {
					existing.Buckets[i].Remaining += byBucket[existing.Buckets[i].Kind]
				}
			}
			existingByID[existing.ID] = existing
		}
		for _, acc := range resolvedAccounts {
			state := toAccountState(acc, adapters[acc.Provider])
			if existing, found := existingByID[acc.ID]; found {
				state = mergePersistedRuntimeState(state, existing)
			}
			if err := upserter.UpsertAccount(ctx, state); err != nil {
				_ = rt.Close(ctx)
				return nil, fmt.Errorf("register account %q: %w", acc.ID, err)
			}
		}
	}

	if err := rt.Engine.Recover(ctx); err != nil {
		_ = rt.Close(ctx)
		return nil, fmt.Errorf("recover engine jobs: %w", err)
	}

	return rt, nil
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

// mergePersistedRuntimeState 保留 SQLite/内存账本中已持久化的健康度与积分运行态，
// 避免重启服务或查询余额时被静态配置文件中的零值健康度与种子余额覆盖。
func mergePersistedRuntimeState(configured, existing domain.AccountState) domain.AccountState {
	merged := configured
	merged.Health = cloneHealthSnapshot(existing.Health)
	merged.Buckets = mergeConfiguredBuckets(configured.Buckets, existing.Buckets)
	return merged
}

func cloneHealthSnapshot(h domain.HealthSnapshot) domain.HealthSnapshot {
	cloned := h
	if h.CooldownUntil != nil {
		t := *h.CooldownUntil
		cloned.CooldownUntil = &t
	}
	return cloned
}

func mergeConfiguredBuckets(configured, existing []domain.CreditBucket) []domain.CreditBucket {
	if len(configured) == 0 {
		out := make([]domain.CreditBucket, len(existing))
		for i, b := range existing {
			out[i] = cloneCreditBucket(b)
		}
		return out
	}
	existingByKind := make(map[domain.BucketKind]domain.CreditBucket, len(existing))
	for _, b := range existing {
		existingByKind[b.Kind] = b
	}
	out := make([]domain.CreditBucket, 0, len(configured))
	for _, cfgBucket := range configured {
		if prev, ok := existingByKind[cfgBucket.Kind]; ok {
			kept := cloneCreditBucket(prev)
			kept.DailySoftLimit = cfgBucket.DailySoftLimit
			out = append(out, kept)
			continue
		}
		out = append(out, cloneCreditBucket(cfgBucket))
	}
	return out
}

func cloneCreditBucket(b domain.CreditBucket) domain.CreditBucket {
	cloned := b
	if b.ResetsAt != nil {
		t := *b.ResetsAt
		cloned.ResetsAt = &t
	}
	return cloned
}

// SyncQuotas 对所有已启用且支持实时查余额的账号同步积分并写回账本（带在途防双扣与 TOCTOU 变更序号保护）。
func (r *Runtime) SyncQuotas(ctx context.Context) []QuotaSyncResult {
	if r == nil || r.Ledger == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	accounts, err := r.Ledger.Snapshot(ctx)
	if err != nil {
		return []QuotaSyncResult{{
			Status: "error",
			Error:  gateway.SanitizeMessage(err.Error()),
		}}
	}

	upserter, canUpsert := r.Ledger.(accountUpserter)
	condUpserter, canCondUpsert := r.Ledger.(conditionalAccountUpserter)
	marker, hasMarker := r.Ledger.(ledger.SubmittedHoldMarker)

	results := make([]QuotaSyncResult, 0, len(accounts))
	for _, acc := range accounts {
		if !acc.Enabled {
			continue
		}
		adp := r.adaptersByName[acc.Provider]
		if adp == nil {
			continue
		}
		var (
			epochBefore uint64
			hasEpoch    bool
		)
		if hasMarker {
			ep, epErr := marker.AccountMutationEpoch(ctx, acc.ID)
			if epErr != nil {
				results = append(results, QuotaSyncResult{
					AccountID: acc.ID,
					Provider:  acc.Provider,
					Status:    "error",
					Error:     gateway.SanitizeMessage(epErr.Error()),
				})
				continue
			}
			epochBefore = ep
			hasEpoch = true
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
			acc.Buckets = mergeQuotaSyncBuckets(acc.Buckets, snap.Buckets, time.Now().UTC())
			if hasEpoch && canCondUpsert {
				applied, uErr := condUpserter.UpsertAccountIfEpoch(ctx, acc, epochBefore)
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
				if hasEpoch {
					epochNow, epErr := marker.AccountMutationEpoch(ctx, acc.ID)
					if epErr != nil {
						results = append(results, QuotaSyncResult{
							AccountID: acc.ID,
							Provider:  acc.Provider,
							Status:    "error",
							Error:     gateway.SanitizeMessage(epErr.Error()),
						})
						continue
					}
					if epochNow != epochBefore {
						results = append(results, QuotaSyncResult{
							AccountID: acc.ID,
							Provider:  acc.Provider,
							Status:    "skipped_stale",
						})
						continue
					}
				}
				if canUpsert {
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

func isSyncBucketWindowRolledOver(prev, incoming domain.CreditBucket, now time.Time) bool {
	if prev.ResetsAt == nil || prev.ResetsAt.IsZero() {
		return false
	}
	if !now.Before(*prev.ResetsAt) {
		return true
	}
	return incoming.ResetsAt != nil && !incoming.ResetsAt.IsZero() && incoming.ResetsAt.After(*prev.ResetsAt)
}

func mergeQuotaSyncBuckets(existing, live []domain.CreditBucket, now time.Time) []domain.CreditBucket {
	if len(live) == 0 {
		return existing
	}
	existingByKind := make(map[domain.BucketKind]domain.CreditBucket, len(existing))
	for _, b := range existing {
		existingByKind[b.Kind] = b
	}
	seen := make(map[domain.BucketKind]bool, len(live))
	out := make([]domain.CreditBucket, 0, max(len(live), len(existing)))
	for _, lb := range live {
		merged := cloneCreditBucket(lb)
		if prev, ok := existingByKind[lb.Kind]; ok {
			if merged.DailySoftLimit == 0 && prev.DailySoftLimit > 0 {
				merged.DailySoftLimit = prev.DailySoftLimit
			}
			if merged.DailyUsed == 0 && prev.DailyUsed > 0 && !isSyncBucketWindowRolledOver(prev, merged, now) {
				merged.DailyUsed = prev.DailyUsed
			}
			if (merged.ResetsAt == nil || merged.ResetsAt.IsZero()) && prev.ResetsAt != nil {
				merged.ResetsAt = cloneCreditBucket(prev).ResetsAt
			}
		}
		seen[lb.Kind] = true
		out = append(out, merged)
	}
	for _, prev := range existing {
		if !seen[prev.Kind] {
			out = append(out, cloneCreditBucket(prev))
		}
	}
	return out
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
		Accounts:      accounts,
	}, nil
}

var _ ledger.Ledger = (*ledger.MemoryLedger)(nil)
