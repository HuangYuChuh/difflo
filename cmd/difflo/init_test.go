package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
)

func setIsolatedHome(t *testing.T) string {
	t.Helper()
	fakeHome := t.TempDir()
	t.Setenv("HOME", fakeHome)
	t.Setenv("USERPROFILE", fakeHome)
	return fakeHome
}

func TestDiffloInitGeneratesConfigAndMasterKeyWithOverwriteProtection(t *testing.T) {
	fakeHome := setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"init"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("difflo init failed: code=%d stderr=%s", code, stderr.String())
	}

	defaultDir := filepath.Join(fakeHome, ".difflo")
	wantCfgPath := filepath.Join(defaultDir, config.DefaultConfigFileName)
	wantKeyPath := filepath.Join(defaultDir, config.MasterKeyFileName)

	var out initOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode init JSON: %v\nraw=%s", err, stdout.String())
	}
	if out.ConfigPath != wantCfgPath || out.DataDir != defaultDir || out.VaultSource != "file:"+wantKeyPath {
		t.Fatalf("unexpected init output: %+v", out)
	}

	rawKeyBytes, err := os.ReadFile(wantKeyPath)
	if err != nil {
		t.Fatalf("read master.key: %v", err)
	}
	rawKeyHex := strings.TrimSpace(string(rawKeyBytes))
	if rawKeyHex == "" {
		t.Fatal("expected non-empty master.key")
	}
	if strings.Contains(stdout.String(), rawKeyHex) || strings.Contains(stderr.String(), rawKeyHex) {
		t.Fatal("difflo init leaked raw master key")
	}
	if runtime.GOOS != "windows" {
		info, statErr := os.Stat(wantKeyPath)
		if statErr != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 on master.key, got err=%v perm=%#o", statErr, info.Mode().Perm())
		}
	}

	rawCfgBytes, err := os.ReadFile(wantCfgPath)
	if err != nil {
		t.Fatalf("read difflo.json: %v", err)
	}
	var rawMap map[string]any
	if err := json.Unmarshal(rawCfgBytes, &rawMap); err != nil {
		t.Fatalf("unmarshal raw difflo.json: %v", err)
	}
	for _, requiredField := range []string{"data_dir", "listen_addr", "asset_retention_hours", "asset_max_total_mb", "providers"} {
		if _, ok := rawMap[requiredField]; !ok {
			t.Fatalf("expected difflo.json to explicitly include %q", requiredField)
		}
	}

	loaded, err := config.Load(wantCfgPath)
	if err != nil {
		t.Fatalf("config.Load(difflo.json): %v", err)
	}
	if loaded.ListenAddr != "127.0.0.1:3426" || loaded.DataDir != defaultDir || loaded.AssetRetentionHours != 0 || loaded.AssetMaxTotalMB != 0 {
		t.Fatalf("unexpected loaded defaults: %+v", loaded)
	}
	for _, prov := range []string{"dreamina", "libtv", "payg"} {
		if _, ok := loaded.Providers[prov]; !ok {
			t.Fatalf("expected provider %q in generated difflo.json", prov)
		}
	}
	if len(loaded.ResolvedAccounts()) != 3 {
		t.Fatalf("expected 3 example accounts, got %d", len(loaded.ResolvedAccounts()))
	}

	// Mutate difflo.json slightly and verify second `difflo init` without --force fails without overwriting.
	sentinelCfg := append(bytes.Clone(rawCfgBytes), []byte("\n")...)
	if err := os.WriteFile(wantCfgPath, sentinelCfg, 0o600); err != nil {
		t.Fatalf("write sentinel difflo.json: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"init"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code == 0 {
		t.Fatal("expected difflo init without --force to fail when difflo.json exists")
	}
	if stdout.Len() != 0 {
		t.Fatalf("expected empty stdout on overwrite refusal, got %q", stdout.String())
	}
	afterRefusal, err := os.ReadFile(wantCfgPath)
	if err != nil {
		t.Fatalf("read difflo.json after refusal: %v", err)
	}
	if !bytes.Equal(afterRefusal, sentinelCfg) {
		t.Fatal("difflo.json was modified despite missing --force")
	}

	// Verify `--force` overwrites difflo.json while preserving existing master.key.
	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"init", "--force"}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("difflo init --force failed: code=%d stderr=%s", code, stderr.String())
	}
	afterForce, err := os.ReadFile(wantCfgPath)
	if err != nil {
		t.Fatalf("read difflo.json after --force: %v", err)
	}
	if !bytes.Equal(afterForce, rawCfgBytes) {
		t.Fatal("expected --force to rewrite clean template difflo.json")
	}
	preservedKeyBytes, err := os.ReadFile(wantKeyPath)
	if err != nil {
		t.Fatalf("read master.key after --force: %v", err)
	}
	if !bytes.Equal(preservedKeyBytes, rawKeyBytes) {
		t.Fatal("expected --force not to clobber existing master.key")
	}
}

func TestAutoDiscoverDefaultConfigForDoctorQuotaAndAuth(t *testing.T) {
	fakeHome := setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "secret_api_token_must_never_appear_in_doctor_9988")

	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"init"}, strings.NewReader(""), &stdout, &stderr, serveHooks{}); code != 0 {
		t.Fatalf("difflo init failed: code=%d stderr=%s", code, stderr.String())
	}

	defaultDir := filepath.Join(fakeHome, ".difflo")

	// `difflo doctor` without --config or --data-dir auto-discovers ~/.difflo/difflo.json (sqlite + 3 adapters + 3 accounts) and never leaks api_token.
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"doctor"}, strings.NewReader(""), &stdout, &stderr, serveHooks{}); code != 0 {
		t.Fatalf("difflo doctor failed: code=%d stderr=%s", code, stderr.String())
	}
	if strings.Contains(stdout.String(), "secret_api_token_must_never_appear_in_doctor_9988") ||
		strings.Contains(stderr.String(), "secret_api_token_must_never_appear_in_doctor_9988") {
		t.Fatal("doctor output leaked DIFFLO_API_TOKEN")
	}
	var doc app.DoctorReport
	if err := json.Unmarshal(stdout.Bytes(), &doc); err != nil {
		t.Fatalf("decode doctor JSON: %v\nraw=%s", err, stdout.String())
	}
	if !doc.Ready || doc.LedgerBackend != app.LedgerBackendSQLite || doc.DataDir != defaultDir || doc.AccountCount != 3 || doc.AdapterCount != 3 {
		t.Fatalf("expected auto-discovered sqlite doctor report with 3 adapters & 3 accounts, got %+v", doc)
	}
	if !slices.Equal(doc.Adapters, []string{"dreamina", "libtv", "payg"}) {
		t.Fatalf("unexpected adapters in doctor report: %v", doc.Adapters)
	}

	// `difflo quota` without --config or --data-dir auto-discovers ~/.difflo/difflo.json.
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"quota"}, strings.NewReader(""), &stdout, &stderr, serveHooks{}); code != 0 {
		t.Fatalf("difflo quota failed: code=%d stderr=%s", code, stderr.String())
	}
	var quota app.QuotaReport
	if err := json.Unmarshal(stdout.Bytes(), &quota); err != nil {
		t.Fatalf("decode quota JSON: %v\nraw=%s", err, stdout.String())
	}
	if quota.LedgerBackend != app.LedgerBackendSQLite || len(quota.Accounts) != 3 {
		t.Fatalf("expected sqlite quota report with 3 accounts, got %+v", quota)
	}

	// `difflo auth list` without --config or --data-dir also resolves via auto-discovered difflo.json.
	stdout.Reset()
	stderr.Reset()
	if code := run(context.Background(), []string{"auth", "list"}, strings.NewReader(""), &stdout, &stderr, serveHooks{}); code != 0 {
		t.Fatalf("difflo auth list failed: code=%d stderr=%s", code, stderr.String())
	}
}

func TestServeNonLoopbackRequiresAPITokenAndEnforcesBearerAuth(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	t.Run("rejects_non_loopback_without_api_token_before_listening", func(t *testing.T) {
		t.Setenv(config.APITokenEnvVar, "")
		listenCalled := false
		var stdout, stderr bytes.Buffer
		code := run(
			context.Background(),
			[]string{"serve", "--addr", "0.0.0.0:0"},
			strings.NewReader(""),
			&stdout,
			&stderr,
			serveHooks{
				listen: func(_, _ string) (net.Listener, error) {
					listenCalled = true
					return nil, errors.New("listen should not have been called")
				},
			},
		)
		if code == 0 {
			t.Fatal("expected non-zero exit code when serving on 0.0.0.0:0 without api_token")
		}
		if listenCalled {
			t.Fatal("expected serve to refuse before invoking net.Listen")
		}
		if !strings.Contains(stderr.String(), "api_token") && !strings.Contains(stderr.String(), config.APITokenEnvVar) {
			t.Fatalf("expected clear non-loopback auth error on stderr, got %q", stderr.String())
		}
	})

	t.Run("allows_non_loopback_with_DIFFLO_API_TOKEN_and_protects_endpoints", func(t *testing.T) {
		const envToken = "lan_gateway_bearer_token_secret_445566"
		t.Setenv(config.APITokenEnvVar, envToken)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		pipeLn := newMemPipeListener("0.0.0.0:3426")
		readyCh := make(chan string, 1)
		doneCh := make(chan int, 1)
		var stdout, stderr bytes.Buffer

		go func() {
			doneCh <- run(
				ctx,
				[]string{"serve", "--addr", "0.0.0.0:0", "--reclaim-interval", "0", "--quota-sync-interval", "0"},
				strings.NewReader(""),
				&stdout,
				&stderr,
				serveHooks{
					listen: func(_, _ string) (net.Listener, error) {
						return pipeLn, nil
					},
					onListening: func(addr string) {
						readyCh <- addr
					},
				},
			)
		}()

		select {
		case <-readyCh:
		case code := <-doneCh:
			t.Fatalf("serve exited early with code=%d stderr=%s", code, stderr.String())
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serve to start")
		}

		transport := &http.Transport{DialContext: pipeLn.DialContext}
		defer transport.CloseIdleConnections()
		client := &http.Client{Transport: transport, Timeout: 5 * time.Second}

		// GET /healthz remains accessible without token.
		healthResp, err := client.Get("http://difflo.local/healthz")
		if err != nil {
			t.Fatalf("GET /healthz: %v", err)
		}
		_ = healthResp.Body.Close()
		if healthResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK on /healthz, got %d", healthResp.StatusCode)
		}

		// POST /mcp without token returns 401 + WWW-Authenticate: Bearer.
		unauthReq, err := http.NewRequest(http.MethodPost, "http://difflo.local/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		if err != nil {
			t.Fatalf("new /mcp request: %v", err)
		}
		unauthReq.Header.Set("Content-Type", "application/json")
		unauthResp, err := client.Do(unauthReq)
		if err != nil {
			t.Fatalf("POST /mcp unauthenticated: %v", err)
		}
		_ = unauthResp.Body.Close()
		if unauthResp.StatusCode != http.StatusUnauthorized || unauthResp.Header.Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("expected 401 with WWW-Authenticate: Bearer, got status=%d header=%q",
				unauthResp.StatusCode, unauthResp.Header.Get("WWW-Authenticate"))
		}

		// POST /mcp with valid Bearer token succeeds with 200 OK.
		authReq, err := http.NewRequest(http.MethodPost, "http://difflo.local/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
		if err != nil {
			t.Fatalf("new authorized /mcp request: %v", err)
		}
		authReq.Header.Set("Content-Type", "application/json")
		authReq.Header.Set("Authorization", "Bearer "+envToken)
		authResp, err := client.Do(authReq)
		if err != nil {
			t.Fatalf("POST /mcp authenticated: %v", err)
		}
		_ = authResp.Body.Close()
		if authResp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK with valid DIFFLO_API_TOKEN, got %d", authResp.StatusCode)
		}

		cancel()
		select {
		case code := <-doneCh:
			if code != 0 {
				t.Fatalf("expected exit code 0 on shutdown, got %d stderr=%s", code, stderr.String())
			}
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for serve shutdown")
		}

		if strings.Contains(stdout.String(), envToken) || strings.Contains(stderr.String(), envToken) {
			t.Fatal("serve stdout/stderr leaked DIFFLO_API_TOKEN")
		}
	})
}

func TestConcurrentDiffloInitRaceExclusiveCreate(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	targetDir := filepath.Join(t.TempDir(), "concurrent-init")

	const workers = 8
	var wg sync.WaitGroup
	results := make([]int, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			var out, errBuf bytes.Buffer
			results[idx] = run(context.Background(), []string{"init", "--data-dir", targetDir}, strings.NewReader(""), &out, &errBuf, serveHooks{})
		}(i)
	}
	wg.Wait()

	successCount := 0
	for _, code := range results {
		if code == 0 {
			successCount++
		}
	}
	if successCount != 1 {
		t.Fatalf("expected exactly 1 concurrent init without --force to succeed, got %d (codes=%v)", successCount, results)
	}
	if _, err := config.Load(filepath.Join(targetDir, config.DefaultConfigFileName)); err != nil {
		t.Fatalf("expected valid difflo.json after concurrent race: %v", err)
	}
}
