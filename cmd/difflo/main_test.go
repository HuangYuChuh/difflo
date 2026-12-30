package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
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

func TestCLIServeFlowCookieRotationFlagAndConfigPrecedence(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	rotatedCh := make(chan struct{}, 4)
	srv, httpClient := newOfflineOAuthTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			http.NotFound(w, r)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name:     "__Secure-OSID",
			Value:    "cli_serve_rotated_osid_9999",
			Path:     "/",
			Secure:   true,
			HttpOnly: true,
			MaxAge:   3600,
		})
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(fakeFlowProjectsHTML("serve-flow@example.com")))
		select {
		case rotatedCh <- struct{}{}:
		default:
		}
	}))

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	cfgPath := filepath.Join(dir, "difflo.json")
	cfgBytes, err := json.Marshal(map[string]any{
		"data_dir": dataDir,
		"providers": map[string]any{
			"flow": map[string]any{
				"endpoint":               srv.URL,
				"cookie_rotate_interval": "1h",
				"accounts": []map[string]any{
					{"id": "flow-serve", "enabled": true},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	fv := openDataDirVault(t, dataDir)
	if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
		Email:     "serve-flow@example.com",
		AccountID: "flow-serve",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: "cli_serve_old_osid_1111", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
			{Name: "SID", Value: "cli_serve_sid_1111", Domain: ".google.com", Path: "/", Secure: true},
		},
	}, time.Now().UTC()); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var stdout, stderr bytes.Buffer
	pipeLn := newMemPipeListener("127.0.0.1:3426")
	readyCh := make(chan string, 1)
	doneCh := make(chan int, 1)

	go func() {
		doneCh <- run(ctx, []string{
			"serve",
			"--addr", "127.0.0.1:3426",
			"--config", cfgPath,
			"--reclaim-interval", "0",
			"--quota-sync-interval", "0",
			"--flow-cookie-rotate-interval", "15ms",
		}, strings.NewReader(""), &stdout, &stderr, serveHooks{
			listen:         func(_, _ string) (net.Listener, error) { return pipeLn, nil },
			onListening:    func(addr string) { readyCh <- addr },
			flowHTTPClient: httpClient,
		})
	}()

	select {
	case <-readyCh:
	case code := <-doneCh:
		t.Fatalf("serve exited early with code=%d stderr=%s", code, stderr.String())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for serve listener")
	}

	select {
	case <-rotatedCh:
	case <-time.After(3 * time.Second):
		cancel()
		<-doneCh
		t.Fatal("timed out waiting for --flow-cookie-rotate-interval to rotate cookies")
	}

	persistDeadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(persistDeadline) {
		fvCheck := openDataDirVault(t, dataDir)
		rec, loadErr := flow.LoadSessionByEmail(fvCheck, "serve-flow@example.com")
		if loadErr == nil && strings.Contains(flow.CookieHeaderForURL(rec.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "cli_serve_rotated_osid_9999") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("expected clean exit code 0, got %d (stderr=%s)", code, stderr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not shut down cleanly")
	}

	fvAfter := openDataDirVault(t, dataDir)
	rec, err := flow.LoadSessionByEmail(fvAfter, "serve-flow@example.com")
	if err != nil {
		t.Fatalf("LoadSessionByEmail: %v", err)
	}
	if !strings.Contains(flow.CookieHeaderForURL(rec.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "cli_serve_rotated_osid_9999") {
		t.Fatalf("expected rotated Flow cookie persisted by serve, got %+v", rec.Cookies)
	}

	t.Run("config_interval_used_when_flag_omitted", func(t *testing.T) {
		cfgDir := t.TempDir()
		cfgDataDir := filepath.Join(cfgDir, "data")
		cfgFile := filepath.Join(cfgDir, "difflo.json")
		rawCfg, err := json.Marshal(map[string]any{
			"data_dir": cfgDataDir,
			"providers": map[string]any{
				"flow": map[string]any{
					"endpoint":               srv.URL,
					"cookie_rotate_interval": "15ms",
					"accounts": []map[string]any{
						{"id": "flow-serve-cfg", "enabled": true},
					},
				},
			},
		})
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		if err := os.WriteFile(cfgFile, rawCfg, 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}

		fvInit := openDataDirVault(t, cfgDataDir)
		if _, _, err := flow.SaveSession(fvInit, flow.SessionRecord{
			Email:     "serve-flow@example.com",
			AccountID: "flow-serve-cfg",
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "cfg_only_old_osid_1111", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
				{Name: "SID", Value: "cfg_only_sid_1111", Domain: ".google.com", Path: "/", Secure: true},
			},
		}, time.Now().UTC()); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		c2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		var out2, err2 bytes.Buffer
		ln2 := newMemPipeListener("127.0.0.1:3426")
		ready2 := make(chan string, 1)
		done2 := make(chan int, 1)

		go func() {
			done2 <- run(c2, []string{
				"serve",
				"--addr", "127.0.0.1:3426",
				"--config", cfgFile,
				"--reclaim-interval", "0",
				"--quota-sync-interval", "0",
			}, strings.NewReader(""), &out2, &err2, serveHooks{
				listen:         func(_, _ string) (net.Listener, error) { return ln2, nil },
				onListening:    func(addr string) { ready2 <- addr },
				flowHTTPClient: httpClient,
			})
		}()

		select {
		case <-ready2:
		case code := <-done2:
			t.Fatalf("serve exited early with code=%d stderr=%s", code, err2.String())
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serve listener")
		}

		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			fvCheck := openDataDirVault(t, cfgDataDir)
			rec2, loadErr := flow.LoadSessionByEmail(fvCheck, "serve-flow@example.com")
			if loadErr == nil && strings.Contains(flow.CookieHeaderForURL(rec2.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "cli_serve_rotated_osid_9999") {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		cancel2()
		select {
		case code := <-done2:
			if code != 0 {
				t.Fatalf("expected clean exit code 0, got %d (stderr=%s)", code, err2.String())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("serve did not shut down cleanly")
		}

		fvFinal := openDataDirVault(t, cfgDataDir)
		recFinal, err := flow.LoadSessionByEmail(fvFinal, "serve-flow@example.com")
		if err != nil || !strings.Contains(flow.CookieHeaderForURL(recFinal.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "cli_serve_rotated_osid_9999") {
			t.Fatalf("expected difflo.json cookie_rotate_interval to rotate cookies when flag omitted, rec=%+v err=%v", recFinal, err)
		}
	})
}
