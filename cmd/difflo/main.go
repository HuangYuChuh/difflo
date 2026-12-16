package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
)

const version = "0.1.0-dev"

type runtimeComponents struct {
	ledgerCloser io.Closer
	engine       *engine.Engine
	jobService   gateway.JobService
	mcpServer    *mcp.Server
}

func buildRuntime(dbPath string) (*runtimeComponents, error) {
	var (
		l      ledger.Ledger
		closer io.Closer
	)
	if trimmed := strings.TrimSpace(dbPath); trimmed != "" {
		sqlLedger, err := ledger.NewSQLiteLedger(trimmed)
		if err != nil {
			return nil, fmt.Errorf("init sqlite ledger: %w", err)
		}
		l = sqlLedger
		closer = sqlLedger
	} else {
		memLedger := ledger.NewMemoryLedger()
		l = memLedger
		closer = memLedger
	}

	eng := engine.New(l, map[string]adapter.ProviderAdapter{}, engine.DefaultConfig())
	jobSvc := gateway.NewEngineJobService(eng)
	mcpSrv := mcp.NewServer(version, jobSvc)

	return &runtimeComponents{
		ledgerCloser: closer,
		engine:       eng,
		jobService:   jobSvc,
		mcpServer:    mcpSrv,
	}, nil
}

func (rc *runtimeComponents) Close(ctx context.Context) error {
	var errs []error
	if rc.engine != nil {
		if err := rc.engine.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if rc.ledgerCloser != nil {
		if err := rc.ledgerCloser.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(2)
	}

	switch os.Args[1] {
	case "version":
		fmt.Printf("difflo %s\n", version)
	case "serve":
		fs := flag.NewFlagSet("serve", flag.ExitOnError)
		addr := fs.String("addr", "127.0.0.1:3426", "HTTP listen address")
		dbPath := fs.String("db", "", "Optional SQLite ledger database path (defaults to in-memory ledger)")
		_ = fs.Parse(os.Args[2:])

		rt, err := buildRuntime(*dbPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "difflo init error: %v\n", err)
			os.Exit(1)
		}

		srv := gateway.NewServer(
			*addr,
			version,
			gateway.WithJobService(rt.jobService),
			gateway.WithMCPHandler(rt.mcpServer.StreamableHTTPHandler()),
		)
		httpSrv := &http.Server{
			Addr:              *addr,
			Handler:           srv.Handler(),
			ReadHeaderTimeout: 10 * time.Second,
		}

		sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		errCh := make(chan error, 1)
		go func() {
			errCh <- httpSrv.ListenAndServe()
		}()

		fmt.Printf("difflo %s listening on http://%s (REST + SSE + OpenAI + /mcp)\n", version, *addr)

		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, http.ErrServerClosed) {
				fmt.Fprintf(os.Stderr, "difflo serve error: %v\n", err)
				_ = rt.Close(context.Background())
				os.Exit(1)
			}
		case <-sigCtx.Done():
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := httpSrv.Shutdown(shutdownCtx); err != nil {
				fmt.Fprintf(os.Stderr, "difflo http shutdown error: %v\n", err)
			}
			if err := rt.Close(shutdownCtx); err != nil {
				fmt.Fprintf(os.Stderr, "difflo runtime close error: %v\n", err)
				os.Exit(1)
			}
		}
	case "mcp":
		fs := flag.NewFlagSet("mcp", flag.ExitOnError)
		dbPath := fs.String("db", "", "Optional SQLite ledger database path (defaults to in-memory ledger)")
		_ = fs.Parse(os.Args[2:])

		rt, err := buildRuntime(*dbPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "difflo init error: %v\n", err)
			os.Exit(1)
		}

		sigCtx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()

		serveErr := rt.mcpServer.ServeStdio(sigCtx, os.Stdin, os.Stdout)
		closeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = rt.Close(closeCtx)

		if serveErr != nil && !errors.Is(serveErr, context.Canceled) {
			fmt.Fprintf(os.Stderr, "difflo mcp stdio error: %v\n", serveErr)
			os.Exit(1)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n", os.Args[1])
		printUsage()
		os.Exit(2)
	}
}

func printUsage() {
	fmt.Println("Difflo — One flow for every image and video model.")
	fmt.Println("")
	fmt.Println("Usage:")
	fmt.Println("  difflo serve [--addr 127.0.0.1:3426] [--db path]   Start HTTP REST/SSE/OpenAI/MCP gateway")
	fmt.Println("  difflo mcp [--db path]                             Start MCP server over stdio")
	fmt.Println("  difflo version                                     Print Difflo version")
}
