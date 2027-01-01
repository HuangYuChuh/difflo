package app

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/dreamina"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	DefaultAddr              = "127.0.0.1:3426"
	DefaultVersion           = "0.1.0-dev"
	defaultReadHeaderTimeout = 10 * time.Second
	fallbackEngineDrainLimit = 5 * time.Second

	LedgerBackendMemory = "memory"
	LedgerBackendSQLite = "sqlite"
	LedgerBackendCustom = "custom"
)

var ErrNonLoopbackRequiresAPIToken = errors.New("non-loopback listen address requires api_token or DIFFLO_API_TOKEN")

type Config struct {
	InspectOnly              bool
	Addr                     string
	APIToken                 string
	PublicBaseURL            string
	Version                  string
	DBPath                   string
	Ledger                   ledger.Ledger
	AssetStore               staging.AssetStore
	AssetPrunePolicy         staging.PrunePolicy
	PersistOutputs           bool
	MediaHTTPClient          *http.Client
	KlingBypassProxy         *bool
	KlingExtraMediaDomains   []string
	FlowSessions             *flow.SessionManager
	FlowCookieRotateInterval *time.Duration
	FlowConsole              gateway.FlowConsoleService
	FlowTestPage             gateway.FlowTestPageService
	FlowRequestLogs          gateway.FlowRequestLogService
	FlowCaptchaStatus        gateway.FlowCaptchaStatusService
	KlingConsoleGateway      gateway.KlingConsoleService
	KlingTestPage            gateway.KlingTestPageService
	KlingTools               KlingToolsService
	UnifiedRequestLogs       gateway.UnifiedRequestLogService
	Adapters                 map[string]adapter.ProviderAdapter
	EngineConfig             engine.Config
	GatewayOptions           []gateway.Option
	MCPOptions               []mcp.Option
	ReadHeaderTimeout        time.Duration
}

type DoctorReport struct {
	Status        string            `json:"status"`
	Ready         bool              `json:"ready"`
	Version       string            `json:"version"`
	DataDir       string            `json:"data_dir,omitempty"`
	VaultSource   string            `json:"vault_source,omitempty"`
	LedgerBackend string            `json:"ledger_backend"`
	DBPath        string            `json:"db_path,omitempty"`
	AccountCount  int               `json:"account_count"`
	AdapterCount  int               `json:"adapter_count"`
	Adapters      []string          `json:"adapters"`
	FlowAccounts  []FlowDoctorCheck `json:"flow_accounts,omitempty"`
	Error         string            `json:"error,omitempty"`
}

type Runtime struct {
	Addr          string
	PublicBaseURL string
	Version       string
	DataDir       string
	VaultSource   string
	DBPath        string
	LedgerBackend string
	Adapters      []string

	addrMu           sync.RWMutex
	serving          bool
	inspection       []domain.AccountState
	adaptersByName   map[string]adapter.ProviderAdapter
	Vault            vault.Vault
	KlingConsole     KlingConsoleService
	KlingTools       KlingToolsService
	FlowSessions     *flow.SessionManager
	AssetStore       staging.AssetStore
	AssetPrunePolicy staging.PrunePolicy
	Ledger           ledger.Ledger
	Engine           *engine.Engine
	JobService       *EngineJobService
	MCP              *mcp.Server
	Gateway          *gateway.Server
	HTTPServer       *http.Server

	flowRotateInterval    time.Duration
	flowRotateIntervalSet bool
	cancelHTTPBase        context.CancelFunc
	jobStoreCloser        io.Closer
	klingCloser           io.Closer
	flowCloser            io.Closer
	flowLogsCloser        io.Closer
	flowTestPageCloser    io.Closer
	klingOAuthCloser      io.Closer
	klingTestPageCloser   io.Closer
	ledgerCloser          io.Closer
	bg                    backgroundState
	closeOnce             sync.Once
	closeErr              error
}

func DefaultAdapters() map[string]adapter.ProviderAdapter {
	return map[string]adapter.ProviderAdapter{
		dreamina.ProviderName: dreamina.New(dreamina.Config{}),
	}
}

func Build(cfg Config) (*Runtime, error) {
	return buildRuntime(context.Background(), cfg, !cfg.InspectOnly)
}

func buildRuntime(ctx context.Context, cfg Config, autoRecover bool) (*Runtime, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	addr := strings.TrimSpace(cfg.Addr)
	if addr == "" {
		addr = DefaultAddr
	}
	version := strings.TrimSpace(cfg.Version)
	if version == "" {
		version = DefaultVersion
	}
	readHeaderTimeout := cfg.ReadHeaderTimeout
	if readHeaderTimeout <= 0 {
		readHeaderTimeout = defaultReadHeaderTimeout
	}

	var (
		activeLedger   ledger.Ledger
		closer         io.Closer
		ownLedger      bool
		backend        string
		cleanDBPath    = strings.TrimSpace(cfg.DBPath)
		reportedDBPath string
	)

	if cfg.Ledger != nil {
		activeLedger = cfg.Ledger
		if c, ok := cfg.Ledger.(io.Closer); ok {
			closer = c
		}
		switch cfg.Ledger.(type) {
		case *ledger.MemoryLedger:
			backend = LedgerBackendMemory
		case *ledger.SQLiteLedger:
			backend = LedgerBackendSQLite
			reportedDBPath = gateway.SanitizeMessage(cleanDBPath)
		default:
			backend = LedgerBackendCustom
		}
	} else if cleanDBPath != "" {
		sqlLedger, err := ledger.NewSQLiteLedger(cleanDBPath, ledger.WithPendingChargeReview(kling.ProviderName))
		if err != nil {
			return nil, fmt.Errorf("init sqlite ledger: %w", err)
		}
		activeLedger = sqlLedger
		closer = sqlLedger
		ownLedger = true
		backend = LedgerBackendSQLite
		reportedDBPath = gateway.SanitizeMessage(cleanDBPath)
	} else {
		memLedger := ledger.NewMemoryLedger(ledger.WithPendingChargeReview(kling.ProviderName))
		activeLedger = memLedger
		closer = memLedger
		ownLedger = true
		backend = LedgerBackendMemory
	}

	engineCfg := cfg.EngineConfig
	engineCfg.JournalProviders = maps.Clone(engineCfg.JournalProviders)
	if engineCfg.JournalProviders == nil {
		engineCfg.JournalProviders = make(map[string]bool)
	}
	engineCfg.JournalProviders[kling.ProviderName] = true
	engineCfg.JournalProviders[flow.ProviderName] = true
	if engineCfg.OnAccountDisabled == nil && (cfg.FlowSessions != nil || cfg.FlowConsole != nil) {
		flowSessions := cfg.FlowSessions
		consoleHook, _ := cfg.FlowConsole.(interface{ OnAccountDisabled(string) })
		if flowSessions != nil || consoleHook != nil {
			engineCfg.OnAccountDisabled = func(accountID string, _ string) {
				if flowSessions != nil {
					flowSessions.SetAccountDisabled(accountID, true)
				}
				if consoleHook != nil {
					consoleHook.OnAccountDisabled(accountID)
				}
			}
		}
	}
	var jobStoreCloser io.Closer
	if !cfg.InspectOnly && cleanDBPath != "" && engineCfg.Store == nil {
		sqlJobStore, err := engine.NewSQLiteJobStore(cleanDBPath)
		if err != nil {
			if ownLedger && closer != nil {
				_ = closer.Close()
			}
			return nil, fmt.Errorf("init sqlite job store: %w", err)
		}
		engineCfg.Store = sqlJobStore
		jobStoreCloser = sqlJobStore
	}

	rawAdapters := cfg.Adapters
	if rawAdapters == nil {
		rawAdapters = DefaultAdapters()
	}

	cleanAdapters := make(map[string]adapter.ProviderAdapter, len(rawAdapters))
	adapterNames := make([]string, 0, len(rawAdapters))
	for key, adp := range rawAdapters {
		if adp == nil {
			continue
		}
		name := strings.TrimSpace(key)
		if name == "" {
			name = strings.TrimSpace(adp.Name())
		}
		if name == "" {
			continue
		}
		if _, exists := cleanAdapters[name]; !exists {
			adapterNames = append(adapterNames, name)
		}
		cleanAdapters[name] = adp
	}
	slices.Sort(adapterNames)

	assetStore := cfg.AssetStore
	if assetStore == nil {
		assetStore = staging.NewMemoryAssetStore()
	}

	rt := &Runtime{
		Addr:             addr,
		PublicBaseURL:    strings.TrimRight(strings.TrimSpace(cfg.PublicBaseURL), "/"),
		Version:          version,
		DBPath:           reportedDBPath,
		LedgerBackend:    backend,
		Adapters:         adapterNames,
		adaptersByName:   cleanAdapters,
		FlowSessions:     cfg.FlowSessions,
		AssetStore:       assetStore,
		AssetPrunePolicy: cfg.AssetPrunePolicy,
		Ledger:           activeLedger,
		jobStoreCloser:   jobStoreCloser,
		ledgerCloser:     closer,
	}
	if cfg.FlowCookieRotateInterval != nil {
		rt.flowRotateInterval = *cfg.FlowCookieRotateInterval
		rt.flowRotateIntervalSet = true
	}

	if cfg.PersistOutputs && engineCfg.MediaPersister == nil {
		// 任务只保存素材路径。响应时再使用当前网关地址，避免把端口或代理前缀永久写入新任务。
		engineCfg.MediaPersister = NewStagingPersisterWithOptions(assetStore, nil,
			cfg.MediaHTTPClient, MediaPersistOptions{
				KlingBypassProxy:       cfg.KlingBypassProxy,
				KlingExtraMediaDomains: cfg.KlingExtraMediaDomains,
			})
	}

	mcpOpts := slices.Clone(cfg.MCPOptions)
	gwUserOpts := slices.Clone(cfg.GatewayOptions)
	if cleanAdapters[flow.ProviderName] != nil {
		if engineCfg.SubmitTimeout <= 0 {
			engineCfg.SubmitTimeout = flow.DefaultEngineSubmitTimeout
		}
		mcpOpts = append([]mcp.Option{mcp.WithImageTimeout(flow.DefaultImageSubmitTimeout)}, mcpOpts...)
		gwUserOpts = append([]gateway.Option{gateway.WithSyncImageTimeout(flow.DefaultImageSubmitTimeout)}, gwUserOpts...)
	}

	if engineCfg.CostEstimator == nil {
		defaultEst := engineCfg.DefaultEstimatedCost
		if defaultEst <= 0 {
			defaultEst = engine.DefaultConfig().DefaultEstimatedCost
		}
		flowAdp := cleanAdapters[flow.ProviderName]
		engineCfg.CostEstimator = func(spec domain.JobSpec, decision domain.RouteDecision) float64 {
			if strings.EqualFold(strings.TrimSpace(decision.Provider), flow.ProviderName) && spec.Kind == domain.MediaImage {
				var tier domain.FlowTier
				if tierAcc, ok := flowAdp.(flowTierAccessor); ok && tierAcc != nil {
					tier = tierAcc.AccountTier(decision.AccountID)
				}
				if tier == domain.FlowTierUnknown && activeLedger != nil {
					snapCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
					accounts, err := activeLedger.Snapshot(snapCtx)
					cancel()
					if err == nil {
						for _, acc := range accounts {
							if acc.ID == decision.AccountID && strings.EqualFold(strings.TrimSpace(acc.Provider), decision.Provider) {
								tier = acc.Tier
								break
							}
						}
					}
				}
				if domain.IsFlowZeroCreditJob(decision.Provider, tier, spec.Kind) {
					return 0
				}
			}
			return defaultEst
		}
	}

	eng := engine.New(activeLedger, cleanAdapters, engineCfg)
	jobSvc := NewEngineJobService(eng)
	jobSvc.baseURLFn = rt.effectivePublicBaseURL
	logStore, _ := cfg.UnifiedRequestLogs.(*flowRequestLogStore)
	if logStore != nil {
		jobSvc.requestLogs = logStore
	}
	klingTools := cfg.KlingTools
	if klingTools == nil {
		if kp, ok := cleanAdapters[kling.ProviderName].(*kling.Provider); ok && kp != nil {
			klingTools = newKlingToolsService(kp, nil, activeLedger, logStore)
		}
	}
	if klingTools != nil {
		mcpOpts = append([]mcp.Option{mcp.WithKlingToolsService(klingTools)}, mcpOpts...)
	}
	mcpSrv := mcp.NewServer(version, jobSvc, mcpOpts...)

	gwOpts := make([]gateway.Option, 0, len(gwUserOpts)+13)
	gwOpts = append(gwOpts,
		gateway.WithJobService(jobSvc),
		gateway.WithAssetStore(assetStore),
		gateway.WithQuoteService(gateway.QuoteServiceFunc(activeLedger.Snapshot)),
		gateway.WithMCPHandler(mcpSrv.StreamableHTTPHandler()),
	)
	if cfg.FlowConsole != nil {
		gwOpts = append(gwOpts, gateway.WithFlowConsoleService(cfg.FlowConsole))
	}
	if cfg.FlowTestPage != nil {
		gwOpts = append(gwOpts, gateway.WithFlowTestPageService(cfg.FlowTestPage))
	}
	if cfg.FlowRequestLogs != nil {
		gwOpts = append(gwOpts, gateway.WithFlowRequestLogService(cfg.FlowRequestLogs))
	}
	if cfg.FlowCaptchaStatus != nil {
		gwOpts = append(gwOpts, gateway.WithFlowCaptchaStatusService(cfg.FlowCaptchaStatus))
	}
	if cfg.UnifiedRequestLogs != nil {
		gwOpts = append(gwOpts, gateway.WithUnifiedRequestLogService(cfg.UnifiedRequestLogs))
	}
	if cfg.KlingConsoleGateway != nil {
		gwOpts = append(gwOpts, gateway.WithKlingConsoleService(cfg.KlingConsoleGateway))
	}
	if cfg.KlingTestPage != nil {
		gwOpts = append(gwOpts, gateway.WithKlingTestPageService(cfg.KlingTestPage))
	}
	if klingTools != nil {
		gwOpts = append(gwOpts, gateway.WithKlingToolsService(klingTools))
	}
	if apiToken := strings.TrimSpace(cfg.APIToken); apiToken != "" {
		gwOpts = append(gwOpts, gateway.WithAPIToken(apiToken))
	}
	gwOpts = append(gwOpts, gwUserOpts...)
	gwSrv := gateway.NewServer(addr, version, gwOpts...)

	httpBaseCtx, cancelHTTPBase := context.WithCancel(context.Background())
	httpSrv := &http.Server{
		Addr:              addr,
		Handler:           gwSrv.Handler(),
		ReadHeaderTimeout: readHeaderTimeout,
		BaseContext: func(net.Listener) context.Context {
			return httpBaseCtx
		},
	}

	rt.Engine = eng
	rt.JobService = jobSvc
	rt.KlingTools = klingTools
	rt.MCP = mcpSrv
	rt.Gateway = gwSrv
	rt.HTTPServer = httpSrv
	rt.cancelHTTPBase = cancelHTTPBase

	if autoRecover {
		if err := eng.Recover(ctx); err != nil {
			_ = rt.Close(ctx)
			return nil, fmt.Errorf("recover engine jobs: %w", err)
		}
	}

	return rt, nil
}

func (r *Runtime) HasAPIToken() bool {
	return r != nil && r.Gateway != nil && r.Gateway.HasAPIToken()
}

func (r *Runtime) ValidateServeAddr(addr string) error {
	if r == nil || r.Gateway == nil {
		return gateway.ErrServiceUnavailable
	}
	target := strings.TrimSpace(addr)
	if target == "" {
		r.addrMu.RLock()
		target = r.Addr
		r.addrMu.RUnlock()
	}
	if !config.IsLoopbackAddr(target) && !r.HasAPIToken() {
		return fmt.Errorf("%w: %s", ErrNonLoopbackRequiresAPIToken, gateway.SanitizeMessage(target))
	}
	return nil
}

func (r *Runtime) ListenAndServe() error {
	if r == nil || r.HTTPServer == nil {
		return gateway.ErrServiceUnavailable
	}
	addr := r.HTTPServer.Addr
	if err := r.ValidateServeAddr(addr); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return r.Serve(ln)
}

func (r *Runtime) effectivePublicBaseURL() string {
	if r == nil {
		return ""
	}
	r.addrMu.RLock()
	pub := r.PublicBaseURL
	addr := r.Addr
	serving := r.serving
	r.addrMu.RUnlock()
	if pub != "" {
		return pub
	}
	if !serving || addr == "" {
		return ""
	}
	if _, port, err := net.SplitHostPort(addr); err != nil || port == "0" {
		return ""
	}
	return "http://" + addr
}

func (r *Runtime) Serve(ln net.Listener) error {
	if r == nil || r.HTTPServer == nil {
		return gateway.ErrServiceUnavailable
	}
	if ln != nil && ln.Addr() != nil {
		bound := ln.Addr().String()
		r.addrMu.Lock()
		r.Addr = bound
		r.serving = true
		r.addrMu.Unlock()
		defer func() {
			r.addrMu.Lock()
			r.serving = false
			r.addrMu.Unlock()
		}()
		r.HTTPServer.Addr = bound
		if r.Gateway != nil {
			r.Gateway.Addr = bound
		}
	}
	return r.HTTPServer.Serve(ln)
}

func (r *Runtime) Doctor(ctx context.Context) (DoctorReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.Ledger == nil || r.Engine == nil || r.JobService == nil || r.Gateway == nil || r.MCP == nil {
		return DoctorReport{
			Status:   "unavailable",
			Ready:    false,
			Adapters: []string{},
		}, gateway.ErrServiceUnavailable
	}

	adapters := slices.Clone(r.Adapters)
	if adapters == nil {
		adapters = []string{}
	}

	accounts, err := r.Ledger.Snapshot(ctx)
	if err != nil {
		return DoctorReport{
			Status:        "degraded",
			Ready:         false,
			Version:       r.Version,
			LedgerBackend: r.LedgerBackend,
			DBPath:        r.DBPath,
			AdapterCount:  len(adapters),
			Adapters:      adapters,
			Error:         r.sanitizeInspectText(err.Error()),
		}, err
	}

	reported := r.enrichAndSanitizeAccounts(r.reportAccounts(accounts), nil)
	flowChecks, flowErr := r.checkFlowAccountsDoctor(ctx, reported)

	report := DoctorReport{
		Status:        "ok",
		Ready:         true,
		Version:       r.Version,
		DataDir:       r.DataDir,
		VaultSource:   r.VaultSource,
		LedgerBackend: r.LedgerBackend,
		DBPath:        r.DBPath,
		AccountCount:  len(reported),
		AdapterCount:  len(adapters),
		Adapters:      adapters,
		FlowAccounts:  flowChecks,
	}
	if flowErr != nil {
		report.Status = "degraded"
		report.Ready = false
		report.Error = r.sanitizeInspectText(flowErr.Error())
		return report, flowErr
	}
	return report, nil
}

func (r *Runtime) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}

	r.closeOnce.Do(func() {
		var errs []error
		bgDone, bgStarted := r.cancelBackground()
		if r.cancelHTTPBase != nil {
			r.cancelHTTPBase()
		}
		if r.HTTPServer != nil {
			httpCtx := ctx
			var httpCancel context.CancelFunc
			if dl, ok := ctx.Deadline(); ok {
				if half := time.Until(dl) / 2; half > 0 {
					httpCtx, httpCancel = context.WithTimeout(ctx, half)
				}
			}
			err := r.HTTPServer.Shutdown(httpCtx)
			if httpCancel != nil {
				httpCancel()
			}
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				_ = r.HTTPServer.Close()
				errs = append(errs, fmt.Errorf("shutdown http server: %w", err))
			}
		}
		if r.Engine != nil {
			engineCtx := ctx
			var engineCancel context.CancelFunc
			if engineCtx.Err() != nil {
				engineCtx, engineCancel = context.WithTimeout(context.Background(), fallbackEngineDrainLimit)
			}
			err := r.Engine.Close(engineCtx)
			if engineCancel != nil {
				engineCancel()
			}
			if err != nil {
				errs = append(errs, fmt.Errorf("close engine: %w", err))
			}
		}
		var bgDrainErr error
		if bgStarted {
			if bgDrainErr = r.waitBackground(ctx, bgDone); bgDrainErr != nil {
				errs = append(errs, bgDrainErr)
			}
		}
		if r.flowTestPageCloser != nil {
			if err := r.flowTestPageCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close flow test page: %w", err))
			}
		}
		if r.klingTestPageCloser != nil {
			if err := r.klingTestPageCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close kling test page: %w", err))
			}
		}
		if r.klingOAuthCloser != nil {
			if err := r.klingOAuthCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close kling oauth listeners: %w", err))
			}
		}
		if r.klingCloser != nil {
			if err := r.klingCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close kling submit journal: %w", err))
			}
		}
		if r.flowCloser != nil {
			if err := r.flowCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close flow submit journal: %w", err))
			}
		}
		if r.flowLogsCloser != nil {
			if err := r.flowLogsCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close flow request logs: %w", err))
			}
		}
		if r.jobStoreCloser != nil {
			if err := r.jobStoreCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close job store: %w", err))
			}
		}
		if r.ledgerCloser != nil && bgDrainErr == nil {
			if err := r.ledgerCloser.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close ledger: %w", err))
			}
		}
		r.closeErr = errors.Join(errs...)
	})

	return r.closeErr
}
