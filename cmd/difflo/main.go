package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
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
	listen          func(network, address string) (net.Listener, error)
	onListening     func(addr string)
	oauthHTTPClient *http.Client
	flowHTTPClient  *http.Client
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
	case "doctor":
		return runDoctor(ctx, args[1:], stdout, stderr)
	case "quota":
		return runQuota(ctx, args[1:], stdout, stderr)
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

	rt, err := buildRuntimeFromFlags(ctx, *cfgPath, *addr, *dataDir, *dbPath, false, hooks.flowHTTPClient)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	if err := rt.ValidateServeAddr(rt.Addr); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo serve security error: %s\n", gateway.SanitizeMessage(err.Error()))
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
		_, _ = fmt.Fprintf(stderr, "difflo listen error: %s\n", gateway.SanitizeMessage(err.Error()))
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = rt.Close(closeCtx)
		cancel()
		return 1
	}
	if ln.Addr() != nil {
		if err := rt.ValidateServeAddr(ln.Addr().String()); err != nil {
			_ = ln.Close()
			_, _ = fmt.Fprintf(stderr, "difflo serve security error: %s\n", gateway.SanitizeMessage(err.Error()))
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
			_, _ = fmt.Fprintf(stderr, "difflo serve error: %s\n", gateway.SanitizeMessage(serveErr.Error()))
			return 1
		}
		if closeErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo shutdown error: %s\n", gateway.SanitizeMessage(closeErr.Error()))
			return 1
		}
		return 0

	case <-ctx.Done():
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		closeErr := rt.Close(shutdownCtx)
		cancel()

		serveErr := <-errCh
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			_, _ = fmt.Fprintf(stderr, "difflo serve error: %s\n", gateway.SanitizeMessage(serveErr.Error()))
			return 1
		}
		if closeErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo shutdown error: %s\n", gateway.SanitizeMessage(closeErr.Error()))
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
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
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
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for doctor: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}

	trimmedDB := strings.TrimSpace(*dbPath)
	rt, err := buildRuntimeFromFlags(ctx, *cfgPath, "", *dataDir, trimmedDB, true, nil)
	if err != nil {
		backend := app.LedgerBackendMemory
		if trimmedDB != "" {
			backend = app.LedgerBackendSQLite
		}
		cleanErr := gateway.SanitizeMessage(err.Error())
		report := app.DoctorReport{
			Status:        "error",
			Ready:         false,
			Version:       version,
			LedgerBackend: backend,
			DBPath:        gateway.SanitizeMessage(trimmedDB),
			Adapters:      []string{},
			Error:         cleanErr,
		}
		writeDoctorJSON(stdout, stderr, report)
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
		report.Error = gateway.SanitizeMessage(closeErr.Error())
	}

	writeDoctorJSON(stdout, stderr, report)
	if docErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor check failed: %s\n", gateway.SanitizeMessage(docErr.Error()))
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor close error: %s\n", gateway.SanitizeMessage(closeErr.Error()))
		return 1
	}
	if !report.Ready {
		return 1
	}
	return 0
}

func writeDoctorJSON(stdout io.Writer, stderr io.Writer, report app.DoctorReport) {
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor encode error: %s\n", gateway.SanitizeMessage(err.Error()))
	}
}

func runQuota(ctx context.Context, args []string, stdout io.Writer, stderr io.Writer) int {
	fs := flag.NewFlagSet("quota", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	dbPath := fs.String("db", "", "Optional SQLite ledger database path")
	syncLive := fs.Bool("sync", true, "Sync live quota from supported providers before reporting")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for quota: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}

	rt, err := buildRuntimeFromFlags(ctx, *cfgPath, "", *dataDir, *dbPath, true, nil)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota init error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	report, qErr := rt.Quota(ctx, *syncLive)

	closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	closeErr := rt.Close(closeCtx)
	cancel()

	if qErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota error: %s\n", gateway.SanitizeMessage(qErr.Error()))
		return 1
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(report); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota encode error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}
	if closeErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota close error: %s\n", gateway.SanitizeMessage(closeErr.Error()))
		return 1
	}
	return 0
}

func buildRuntimeFromFlags(ctx context.Context, cfgPath, addr, dataDir, dbPath string, inspectOnly bool, flowHTTPClient *http.Client) (*app.Runtime, error) {
	resolvedCfg, autoDiscovered := discoverConfigPath(cfgPath, dataDir)
	trimmedDataDir := strings.TrimSpace(dataDir)
	if resolvedCfg == "" && trimmedDataDir == "" {
		return app.Build(app.Config{
			InspectOnly: inspectOnly,
			Addr:        addr,
			APIToken:    config.ResolveAPIToken(config.Config{}),
			Version:     version,
			DBPath:      dbPath,
		})
	}

	var cfg config.Config
	if resolvedCfg != "" {
		loaded, err := config.Load(resolvedCfg)
		if err != nil {
			return nil, err
		}
		cfg = loaded
	}
	effectiveDataDir := trimmedDataDir
	if effectiveDataDir == "" && autoDiscovered && strings.TrimSpace(cfg.DataDir) == "" {
		effectiveDataDir = filepath.Dir(resolvedCfg)
	}
	return app.BuildFromConfig(ctx, cfg, app.BuildOptions{
		InspectOnly:    inspectOnly,
		Addr:           addr,
		Version:        version,
		DataDir:        effectiveDataDir,
		DBPath:         dbPath,
		FlowHTTPClient: flowHTTPClient,
	})
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Difflo - Unified gateway for AI image and video generation models.")
	_, _ = fmt.Fprintln(w, "")
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo init [--data-dir dir] [--force]                                      Initialize difflo.json and master.key")
	_, _ = fmt.Fprintf(w, "  difflo serve [--addr %s] [--config path] [--data-dir dir] [--db path] [--reclaim-interval 30s] [--quota-sync-interval 5m] [--flow-cookie-rotate-interval 30m]\n", app.DefaultAddr)
	_, _ = fmt.Fprintln(w, "  difflo mcp [--config path] [--data-dir dir] [--db path]                     Start MCP server over stdio")
	_, _ = fmt.Fprintln(w, "  difflo doctor [--config path] [--data-dir dir] [--db path]                  Inspect runtime readiness")
	_, _ = fmt.Fprintln(w, "  difflo quota [--config path] [--data-dir dir] [--db path] [--sync=true]     Show account quota snapshot")
	_, _ = fmt.Fprintln(w, "  difflo auth <set-key|list|delete|libtv-login|kling-login|flow-login> [flags]  Manage encrypted credentials & sessions")
	_, _ = fmt.Fprintln(w, "  difflo version                                                              Print Difflo version")
}
