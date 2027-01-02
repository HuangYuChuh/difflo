package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

var version = app.DefaultVersion

type serveHooks struct {
	listen           func(network, address string) (net.Listener, error)
	onListening      func(addr string)
	oauthHTTPClient  *http.Client
	flowHTTPClient   *http.Client
	statusHTTPClient *http.Client
	logMaxBytes      int64
	logMaxBackups    int
}

func main() {
	log.SetOutput(os.Stderr)
	sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(sigCtx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, serveHooks{})
	stop()
	os.Exit(code)
}

func run(
	ctx context.Context,
	args []string,
	stdin io.Reader,
	stdout io.Writer,
	stderr io.Writer,
	hooks serveHooks,
) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}

	switch args[0] {
	case "version":
		if len(args) > 1 {
			_, _ = fmt.Fprintf(stderr, "unexpected arguments for version: %s\n", gateway.SanitizeMessage(strings.Join(args[1:], " ")))
			return 2
		}
		_, _ = fmt.Fprintf(stdout, "difflo %s\n", version)
		return 0
	case "init":
		return runInit(args[1:], stdout, stderr)
	case "serve":
		return runServe(ctx, args[1:], stdout, stderr, hooks)
	case "mcp":
		return runMCP(ctx, args[1:], stdin, stdout, stderr)
	case "status":
		return runStatusWithHooks(ctx, args[1:], stdout, stderr, hooks)
	case "doctor":
		return runDoctorWithHooks(ctx, args[1:], stdout, stderr, hooks)
	case "quota":
		return runQuotaWithHooks(ctx, args[1:], stdout, stderr, hooks)
	case "auth":
		return runAuth(ctx, args[1:], stdin, stdout, stderr, hooks)
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	default:
		_, _ = fmt.Fprintf(stderr, "unknown command: %s\n", gateway.SanitizeMessage(args[0]))
		printUsage(stderr)
		return 2
	}
}

func runServe(
	ctx context.Context,
	args []string,
	stdout io.Writer,
	stderr io.Writer,
	hooks serveHooks,
) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	addr := fs.String("addr", "", "HTTP listen address")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	dbPath := fs.String("db", "", "Optional SQLite ledger database path")
	logFile := fs.String("log-file", "", "Optional size-bounded redacted server log file path")
	reclaimInterval := fs.Duration("reclaim-interval", app.DefaultReclaimInterval, "Background expired slot lease reclaim interval (<=0 to disable)")
	quotaSyncInterval := fs.Duration("quota-sync-interval", app.DefaultQuotaSyncInterval, "Background live account quota sync interval (<=0 to disable)")
	flowRotateInterval := fs.Duration("flow-cookie-rotate-interval", app.DefaultFlowCookieRotateInterval, "Background Flow session cookie rotation interval (<=0 to disable)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for serve: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}

	flowRotateExplicit := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "flow-cookie-rotate-interval" {
			flowRotateExplicit = true
		}
	})

	logSess, logErr := setupServeLogging(*cfgPath, *dataDir, *logFile, stderr, hooks)
	if logErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo serve log file error: %s\n", gateway.SanitizeMessage(logErr.Error()))
		return 1
	}
	defer func() { _ = logSess.Close() }()
	stderr = logSess.stderr

	rt, secrets, err := buildRuntimeWithSecretsWithLogger(ctx, *cfgPath, *addr, *dataDir, *dbPath, false, hooks.flowHTTPClient, logSess.logger)
	logSess.UpdateSecrets(secrets...)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	if err := rt.ValidateServeAddr(rt.Addr); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo serve security error: %s\n", scrubSecrets(err.Error(), secrets...))
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rt.Close(closeCtx)
		cancel()
		return 1
	}

	listenFn := hooks.listen
	if listenFn == nil {
		listenFn = net.Listen
	}

	ln, err := listenFn("tcp", rt.Addr)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo listen error: %s\n", scrubSecrets(err.Error(), secrets...))
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rt.Close(closeCtx)
		cancel()
		return 1
	}
	if ln.Addr() != nil {
		if err := rt.ValidateServeAddr(ln.Addr().String()); err != nil {
			_ = ln.Close()
			_, _ = fmt.Fprintf(stderr, "difflo serve security error: %s\n", scrubSecrets(err.Error(), secrets...))
			closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = rt.Close(closeCtx)
			cancel()
			return 1
		}
	}

	bgCfg := rt.DefaultBackgroundConfig()
	bgCfg.ReclaimInterval = *reclaimInterval
	bgCfg.QuotaSyncInterval = *quotaSyncInterval
	if flowRotateExplicit {
		bgCfg.FlowCookieRotateInterval = *flowRotateInterval
	}
	rt.StartBackground(ctx, bgCfg)

	actualAddr := ln.Addr().String()
	errCh := make(chan error, 1)
	go func() {
		errCh <- rt.Serve(ln)
	}()

	logSess.logger.Info("difflo server listening", "version", version, "addr", actualAddr)
	_, _ = fmt.Fprintf(stdout, "difflo %s listening on %s (REST + SSE + OpenAI + /mcp)\n", version, actualAddr)
	if hooks.onListening != nil {
		hooks.onListening(actualAddr)
	}

	select {
	case serveErr := <-errCh:
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		closeErr := rt.Close(closeCtx)
		cancel()
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "difflo serve error: %s\n", scrubSecrets(serveErr.Error(), secrets...))
			return 1
		}
		if closeErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo shutdown error: %s\n", scrubSecrets(closeErr.Error(), secrets...))
			return 1
		}
		if logCloseErr := logSess.Close(); logCloseErr != nil {
			return 1
		}
		return 0

	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		closeErr := rt.Close(shutdownCtx)
		cancel()

		serveErr := <-errCh
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "difflo serve error: %s\n", scrubSecrets(serveErr.Error(), secrets...))
			return 1
		}
		if closeErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo shutdown error: %s\n", scrubSecrets(closeErr.Error(), secrets...))
			return 1
		}
		if logCloseErr := logSess.Close(); logCloseErr != nil {
			return 1
		}
		return 0
	}
}

func runMCP(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer, stderr io.Writer) int {
	fs := flag.NewFlagSet("mcp", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	dbPath := fs.String("db", "", "Optional SQLite ledger database path")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for mcp: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}

	rt, err := buildRuntimeFromFlags(ctx, *cfgPath, "", *dataDir, *dbPath, false, nil)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo mcp init error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	serveErr := rt.MCP.ServeStdio(ctx, stdin, stdout)

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := rt.Close(closeCtx)
	cancel()

	if serveErr != nil && !errors.Is(serveErr, context.Canceled) {
		_, _ = fmt.Fprintf(stderr, "difflo mcp stdio error: %s\n", gateway.SanitizeMessage(serveErr.Error()))
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo mcp close error: %s\n", gateway.SanitizeMessage(closeErr.Error()))
		return 1
	}
	return 0
}

func runDoctor(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer) int {
	return runDoctorWithHooks(ctx, args, stdout, stderr, serveHooks{})
}

func runDoctorWithHooks(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer, hooks serveHooks) int {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	dbPath := fs.String("db", "", "Optional SQLite ledger database path")
	fmtFlags := bindInspectFormatFlags(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printDoctorUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "difflo doctor flag error: %s\n", sanitizeFlagError(err))
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for doctor: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}
	mode, ok := fmtFlags.resolve(fs, "doctor", stderr)
	if !ok {
		return 2
	}

	trimmedDB := strings.TrimSpace(*dbPath)
	rt, secrets, err := buildRuntimeWithSecrets(ctx, *cfgPath, "", *dataDir, trimmedDB, true, hooks.flowHTTPClient)
	if err != nil {
		backend := app.LedgerBackendMemory
		if trimmedDB != "" {
			backend = app.LedgerBackendSQLite
		}
		cleanErr := scrubSecrets(err.Error(), secrets...)
		report := app.DoctorReport{
			Status:        "error",
			Ready:         false,
			Version:       version,
			LedgerBackend: backend,
			DBPath:        scrubSecrets(trimmedDB, secrets...),
			Adapters:      []string{},
			Error:         cleanErr,
		}
		_ = writeDoctorOutput(stdout, stderr, mode, report, secrets...)
		_, _ = fmt.Fprintf(stderr, "difflo doctor error: %s\n", cleanErr)
		return 1
	}

	report, docErr := rt.Doctor(ctx)

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := rt.Close(closeCtx)
	cancel()

	if closeErr != nil && report.Error == "" {
		report.Ready = false
		report.Status = "degraded"
		report.Error = scrubSecrets(closeErr.Error(), secrets...)
	}

	encodedOK := writeDoctorOutput(stdout, stderr, mode, report, secrets...)
	if docErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor check failed: %s\n", scrubSecrets(docErr.Error(), secrets...))
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor close error: %s\n", scrubSecrets(closeErr.Error(), secrets...))
		return 1
	}
	if !encodedOK || !report.Ready {
		return 1
	}
	return 0
}

func runQuota(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer) int {
	return runQuotaWithHooks(ctx, args, stdout, stderr, serveHooks{})
}

func runQuotaWithHooks(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer, hooks serveHooks) int {
	fs := flag.NewFlagSet("quota", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	dbPath := fs.String("db", "", "Optional SQLite ledger database path")
	syncLive := fs.Bool("sync", true, "Sync live quota from supported providers before reporting")
	fmtFlags := bindInspectFormatFlags(fs)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printQuotaUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "difflo quota flag error: %s\n", sanitizeFlagError(err))
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for quota: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}
	mode, ok := fmtFlags.resolve(fs, "quota", stderr)
	if !ok {
		return 2
	}

	rt, secrets, err := buildRuntimeWithSecrets(ctx, *cfgPath, "", *dataDir, *dbPath, true, hooks.flowHTTPClient)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota init error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	report, qErr := rt.Quota(ctx, *syncLive)

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := rt.Close(closeCtx)
	cancel()

	if qErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota error: %s\n", scrubSecrets(qErr.Error(), secrets...))
		return 1
	}
	if !writeQuotaOutput(stdout, stderr, mode, report, secrets...) {
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota close error: %s\n", scrubSecrets(closeErr.Error(), secrets...))
		return 1
	}
	var syncFailures []string
	for _, sr := range report.SyncResults {
		if sr.Status == "error" {
			if sr.AccountID != "" && sr.Error != "" {
				syncFailures = append(syncFailures, fmt.Sprintf("%s: %s", sr.AccountID, sr.Error))
			} else if sr.Error != "" {
				syncFailures = append(syncFailures, sr.Error)
			} else {
				syncFailures = append(syncFailures, sr.AccountID)
			}
		}
	}
	if len(syncFailures) > 0 {
		_, _ = fmt.Fprintf(stderr, "difflo quota sync error: %s\n", scrubSecrets(strings.Join(syncFailures, "; "), secrets...))
		return 1
	}
	return 0
}

func buildRuntimeFromFlags(ctx context.Context, cfgPath, addr, dataDir, dbPath string, inspectOnly bool, flowHTTPClient *http.Client) (*app.Runtime, error) {
	rt, _, err := buildRuntimeWithSecrets(ctx, cfgPath, addr, dataDir, dbPath, inspectOnly, flowHTTPClient)
	return rt, err
}

func buildRuntimeWithSecrets(ctx context.Context, cfgPath, addr, dataDir, dbPath string, inspectOnly bool, flowHTTPClient *http.Client) (*app.Runtime, []string, error) {
	return buildRuntimeWithSecretsWithLogger(ctx, cfgPath, addr, dataDir, dbPath, inspectOnly, flowHTTPClient, nil)
}

func buildRuntimeWithSecretsWithLogger(ctx context.Context, cfgPath, addr, dataDir, dbPath string, inspectOnly bool, flowHTTPClient *http.Client, logger *slog.Logger) (*app.Runtime, []string, error) {
	resolvedCfg, autoDiscovered := discoverConfigPath(cfgPath, dataDir)
	trimmedDataDir := strings.TrimSpace(dataDir)
	if resolvedCfg == "" && trimmedDataDir == "" {
		apiToken := config.ResolveAPIToken(config.Config{})
		var secrets []string
		if apiToken != "" {
			secrets = append(secrets, apiToken)
		}
		rt, err := app.Build(app.Config{
			InspectOnly: inspectOnly,
			Addr:        addr,
			APIToken:    apiToken,
			Version:     version,
			DBPath:      dbPath,
		})
		return rt, secrets, err
	}

	var cfg config.Config
	if resolvedCfg != "" {
		loaded, err := config.Load(resolvedCfg)
		if err != nil {
			return nil, collectConfigSecrets(config.Config{}), err
		}
		cfg = loaded
	}
	secrets := collectConfigSecrets(cfg)
	effectiveDataDir := trimmedDataDir
	if effectiveDataDir == "" && autoDiscovered && strings.TrimSpace(cfg.DataDir) == "" {
		effectiveDataDir = filepath.Dir(resolvedCfg)
	}
	rt, err := app.BuildFromConfig(ctx, cfg, app.BuildOptions{
		InspectOnly:    inspectOnly,
		Addr:           addr,
		Version:        version,
		DataDir:        effectiveDataDir,
		DBPath:         dbPath,
		FlowHTTPClient: flowHTTPClient,
		Logger:         logger,
	})
	if err != nil {
		return nil, secrets, err
	}
	secrets = collectRuntimeSecrets(rt, cfg, secrets)
	secrets = collectReadOnlyDataDirSecrets(effectiveDataDir, cfg, secrets)
	return rt, secrets, nil
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Difflo - Unified gateway for AI image and video generation models.")
	_, _ = fmt.Fprintln(w, "")
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo init [--data-dir dir] [--force]                                      Initialize difflo.json and master.key")
	_, _ = fmt.Fprintf(w, "  difflo serve [--addr %s] [--config path] [--data-dir dir] [--db path] [--log-file path] [--reclaim-interval 30s] [--quota-sync-interval 5m] [--flow-cookie-rotate-interval 30m]\n", app.DefaultAddr)
	_, _ = fmt.Fprintln(w, "  difflo status [--addr url] [--config path] [--data-dir dir] [--json|--text]  Inspect live gateway status")
	_, _ = fmt.Fprintln(w, "  difflo mcp [--config path] [--data-dir dir] [--db path]                     Start MCP server over stdio")
	_, _ = fmt.Fprintln(w, "  difflo doctor [--config path] [--data-dir dir] [--db path] [--json|--text]  Inspect runtime readiness")
	_, _ = fmt.Fprintln(w, "  difflo quota [--config path] [--data-dir dir] [--db path] [--sync=true] [--json|--text]  Show account quota snapshot")
	_, _ = fmt.Fprintln(w, "  difflo auth <set-key|list|delete|libtv-login|kling-login|flow-login> [flags]  Manage encrypted credentials & sessions")
	_, _ = fmt.Fprintln(w, "  difflo version                                                              Print Difflo version")
}
