package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type memPipeListener struct {
	addr   pipeAddr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemPipeListener(addr string) *memPipeListener {
	return &memPipeListener{
		addr:   pipeAddr(addr),
		conns:  make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *memPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memPipeListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *memPipeListener) Addr() net.Addr { return l.addr }

func (l *memPipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

func TestCLIVersionAndDoctor(t *testing.T) {
	setIsolatedHome(t)
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"version"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("version exit code=%d stderr=%s", code, stderr.String())
	}
	if got := strings.TrimSpace(stdout.String()); got != "difflo "+app.DefaultVersion {
		t.Fatalf("unexpected version output: %q", got)
	}

	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"doctor"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("doctor memory exit code=%d stderr=%s", code, stderr.String())
	}
	var memReport app.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &memReport); err != nil {
		t.Fatalf("decode doctor memory JSON: %v\nraw=%s", err, stdout.String())
	}
	if !memReport.Ready || memReport.Status != "ok" || memReport.LedgerBackend != app.LedgerBackendMemory || memReport.Version != app.DefaultVersion || memReport.AdapterCount != 1 || len(memReport.Adapters) != 1 || memReport.Adapters[0] != "dreamina" {
		t.Fatalf("unexpected memory doctor report: %+v", memReport)
	}

	stdout.Reset()
	stderr.Reset()
	dbPath := filepath.Join(t.TempDir(), "cli-doctor.db")
	code = run(context.Background(), []string{"doctor", "--db", dbPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("doctor sqlite exit code=%d stderr=%s", code, stderr.String())
	}
	var sqlReport app.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &sqlReport); err != nil {
		t.Fatalf("decode doctor sqlite JSON: %v", err)
	}
	if !sqlReport.Ready || sqlReport.LedgerBackend != app.LedgerBackendSQLite || sqlReport.DBPath != dbPath || sqlReport.AdapterCount != 1 {
		t.Fatalf("unexpected sqlite doctor report: %+v", sqlReport)
	}
}

func TestCLIMCPStdioStdoutPurityAndArgValidation(t *testing.T) {
	setIsolatedHome(t)
	t.Run("jsonrpc_only_on_stdout", func(t *testing.T) {
		input := strings.Join([]string{
			`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"cli-test","version":"1.0"}}}`,
			`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		}, "\n") + "\n"

		var stdout, stderr bytes.Buffer
		dbPath := filepath.Join(t.TempDir(), "cli-mcp.db")
		code := run(context.Background(), []string{"mcp", "--db", dbPath}, strings.NewReader(input), &stdout, &stderr, serveHooks{})
		if code != 0 {
			t.Fatalf("mcp exit code=%d stderr=%s", code, stderr.String())
		}

		lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
		if len(lines) != 2 {
			t.Fatalf("expected exactly 2 JSON-RPC lines on stdout, got %d:\n%s", len(lines), stdout.String())
		}
		for i, line := range lines {
			var obj map[string]any
			if err := json.Unmarshal([]byte(line), &obj); err != nil {
				t.Fatalf("stdout line %d is not valid JSON-RPC: %v (%q)", i, err, line)
			}
			if obj["jsonrpc"] != "2.0" {
				t.Fatalf("stdout line %d missing jsonrpc=2.0: %+v", i, obj)
			}
		}
	})

	t.Run("flag_positional_and_init_errors_never_pollute_stdout", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"mcp", "--unknown-flag"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("expected exit code 2 with empty stdout, got code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
		}

		stdout.Reset()
		stderr.Reset()
		badDB := t.TempDir()
		code = run(context.Background(), []string{"mcp", "--db", badDB}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 1 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("expected exit code 1 with empty stdout when --db points to directory, got code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
		}

		for _, badArgs := range [][]string{
			{"mcp", "unexpected.db"},
			{"doctor", "unexpected.db"},
			{"serve", "127.0.0.1:9999"},
			{"version", "extra"},
		} {
			stdout.Reset()
			stderr.Reset()
			code = run(context.Background(), badArgs, strings.NewReader(""), &stdout, &stderr, serveHooks{})
			if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
				t.Fatalf("args %v: expected code=2 empty stdout and non-empty stderr, got code=%d stdout=%q stderr=%q",
					badArgs, code, stdout.String(), stderr.String())
			}
		}
	})
}

func TestCLIServeHealthAndGracefulShutdown(t *testing.T) {
	setIsolatedHome(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stdout, stderr bytes.Buffer
	pipeLn := newMemPipeListener("127.0.0.1:3426")
	readyCh := make(chan string, 1)
	doneCh := make(chan int, 1)

	dbPath := filepath.Join(t.TempDir(), "cli-serve.db")
	go func() {
		doneCh <- run(ctx, []string{"serve", "--addr", "127.0.0.1:3426", "--db", dbPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{
			listen: func(_, _ string) (net.Listener, error) {
				return pipeLn, nil
			},
			onListening: func(addr string) {
				readyCh <- addr
			},
		})
	}()

	select {
	case <-readyCh:
	case code := <-doneCh:
		t.Fatalf("serve exited early with code=%d stderr=%s", code, stderr.String())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for serve listener")
	}

	transport := &http.Transport{
		DialContext: pipeLn.DialContext,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}

	resp, err := client.Get("http://difflo.local/healthz")
	if err != nil {
		t.Fatalf("GET /healthz: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /healthz, got %d", resp.StatusCode)
	}

	mcpReq, err := http.NewRequest(http.MethodPost, "http://difflo.local/mcp",
		strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
	if err != nil {
		t.Fatalf("new /mcp request: %v", err)
	}
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpResp, err := client.Do(mcpReq)
	if err != nil {
		t.Fatalf("POST /mcp: %v", err)
	}
	_ = mcpResp.Body.Close()
	if mcpResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /mcp on serve, got %d", mcpResp.StatusCode)
	}

	cancel()

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("expected clean exit code 0 on graceful shutdown, got %d (stderr=%s)", code, stderr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not shut down promptly after signal cancellation")
	}
}

func TestCLIDoctorDefaultOfflineAndExplicitProbe(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "cli-gemini-probe")
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		t.Fatalf("mkdir dataDir: %v", err)
	}

	const apiKey = "AIzaCLIDoctorSecret1234567890ABCD"
	var hits atomic.Int32
	var statusCode atomic.Int32
	statusCode.Store(http.StatusOK)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v1beta/models" {
			http.Error(w, "bad path", http.StatusNotFound)
			return
		}
		code := int(statusCode.Load())
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		if code == http.StatusOK {
			_, _ = w.Write([]byte(`{"models":[{"name":"models/gemini-3.1-flash-image-preview"}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"error":{"code":401,"status":"UNAUTHENTICATED","message":"bad key ` + apiKey + `"}}`))
	}))
	defer srv.Close()

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:3426",
		Providers: map[string]config.ProviderConfig{
			"gemini": {
				Channel:  domain.ChannelOfficialAPI,
				Endpoint: srv.URL,
				Accounts: []config.AccountConfig{
					{
						ID:       "gem-cli",
						Enabled:  true,
						VaultKey: "gemini/cli",
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, DailySoftLimit: 10},
						},
					},
				},
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal cfg: %v", err)
	}
	cfgPath := filepath.Join(dataDir, "difflo.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("write cfg: %v", err)
	}

	// Store API key via `difflo auth set-key` CLI.
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"auth", "set-key", "--data-dir", dataDir, "--key", "gemini/cli", "--stdin"}, strings.NewReader(apiKey+"\n"), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("auth set-key failed: code=%d stderr=%s", code, stderr.String())
	}

	// 1. Default `difflo doctor` must remain strictly offline.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"doctor", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("offline doctor exit=%d stderr=%s", code, stderr.String())
	}
	if hits.Load() != 0 {
		t.Fatalf("default difflo doctor made %d external HTTP requests (must be 0)", hits.Load())
	}
	var offlineRep app.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &offlineRep); err != nil {
		t.Fatalf("decode offline doctor: %v", err)
	}
	if !offlineRep.Ready || !slices.Contains(offlineRep.Adapters, "gemini") || len(offlineRep.Probes) != 0 {
		t.Fatalf("unexpected offline doctor report: %+v", offlineRep)
	}

	// 2. `--account` without `--probe` must fail argument validation with code 2.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"doctor", "--config", cfgPath, "--account", "gem-cli"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
		t.Fatalf("expected code=2 on --account without --probe, got code=%d stdout=%q stderr=%q", code, stdout.String(), stderr.String())
	}

	// 3. Explicit `difflo doctor --probe` calls GET /v1beta/models and reports available models.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"doctor", "--config", cfgPath, "--probe"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("doctor --probe exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 GET /v1beta/models hit on --probe, got %d", hits.Load())
	}
	var probeRep app.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &probeRep); err != nil {
		t.Fatalf("decode probe doctor: %v", err)
	}
	if !probeRep.Ready || len(probeRep.Probes) != 1 || probeRep.Probes[0].Status != "ok" ||
		!slices.Equal(probeRep.Probes[0].Models, []string{"gemini-3.1-flash-image-preview"}) {
		t.Fatalf("unexpected probe report: %+v", probeRep)
	}

	// 4. Upstream 401 failure returns exit code 1 and never leaks raw API key.
	statusCode.Store(http.StatusUnauthorized)
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"doctor", "--config", cfgPath, "--probe", "--account", "gem-cli"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 1 {
		t.Fatalf("expected exit code 1 on failed 401 probe, got %d", code)
	}
	if strings.Contains(stdout.String(), apiKey) || strings.Contains(stderr.String(), apiKey) {
		t.Fatalf("raw API key leaked in CLI output: stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}
