package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func joinServeTestEmail(user string) string {
	return user + "@" + strings.Join([]string{"difflo", "local"}, ".")
}

func buildServeProxyURL(user, pass, hostPort string) string {
	return (&url.URL{
		Scheme: "http",
		User:   url.UserPassword(user, pass),
		Host:   hostPort,
	}).String()
}

func TestCLIServeRollingLogFileTeeRedactionPrecedenceAndCleanClose(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	const (
		apiToken     = "ServeGatewayAPITokenSecret1001"
		singleCapKey = "ServeSingleCaptchaSecret2002"
		poolCapKey   = "ServePooledCaptchaSecret3003"
		vaultCapKey  = "ServeVaultCaptchaSecret4004"
		klingAccess  = "ServeKlingOAuthAccessSecret5005"
		klingRefresh = "ServeKlingOAuthRefreshSecret6006"
		osidOld      = "ServeFlowOSIDCookieSecret7007"
		sidOld       = "ServeFlowSIDCookieSecret8008"
		osidNew      = "ServeFlowOSIDRotatedSecret7999"
		proxyUser    = "ServeProxyUser9009"
		proxyPass    = "ServeProxyPass9119"
		inlineBearer = "ServeInlineBearerSecret9229"
	)

	canaries := []string{
		apiToken,
		singleCapKey,
		poolCapKey,
		vaultCapKey,
		klingAccess,
		klingRefresh,
		osidOld,
		sidOld,
		proxyUser,
		proxyPass,
		inlineBearer,
	}

	flowEmail := joinServeTestEmail("serve-log-flow")
	var hits atomic.Int32
	rotatedDone := make(chan struct{}, 2)

	srv, httpClient := newOfflineOAuthTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			http.NotFound(w, r)
			return
		}
		n := hits.Add(1)
		if n == 1 {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = fmt.Fprintf(
				w,
				"upstream failure api=%s cap1=%s cap2=%s capv=%s ka=%s kr=%s cookie=%s;%s proxy=%s:%s Authorization: Bearer %s",
				apiToken, singleCapKey, poolCapKey, vaultCapKey, klingAccess, klingRefresh,
				osidOld, sidOld, proxyUser, proxyPass, inlineBearer,
			)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name:     "__Secure-OSID",
			Value:    osidNew,
			Path:     "/",
			Secure:   true,
			HttpOnly: true,
			MaxAge:   3600,
		})
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(fakeFlowProjectsHTML(flowEmail)))
		select {
		case rotatedDone <- struct{}{}:
		default:
		}
	}))

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	cfgLogPath := filepath.Join(dir, "cfg-unused", "from-config.log")
	cliLogDir := filepath.Join(dir, "cli-logs", "nested")
	cliLogPath := filepath.Join(cliLogDir, "difflo-serve.log")

	fv := openDataDirVault(t, dataDir)
	if err := fv.Set("captcha/pool-vault", vault.NewSecretString(vaultCapKey)); err != nil {
		t.Fatalf("seed vault captcha key: %v", err)
	}
	klingBundle, err := json.Marshal(map[string]any{
		"access_token":  klingAccess,
		"refresh_token": klingRefresh,
		"token_type":    "Bearer",
	})
	if err != nil {
		t.Fatalf("marshal kling bundle: %v", err)
	}
	if err := fv.Set(kling.TokenPrefix+"cn/kling-main", vault.NewSecretString(string(klingBundle))); err != nil {
		t.Fatalf("seed kling token: %v", err)
	}
	if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
		Email:     flowEmail,
		AccountID: "flow-log-acc",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: osidOld, Domain: strings.Join([]string{"flow", "google", "com"}, "."), HostOnly: true, Path: "/", Secure: true},
			{Name: "SID", Value: sidOld, Domain: "." + strings.Join([]string{"google", "com"}, "."), Path: "/", Secure: true},
		},
	}, time.Now().UTC()); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	cfgPath := filepath.Join(dir, "difflo.json")
	cfgBytes, err := json.Marshal(map[string]any{
		"data_dir":          dataDir,
		"api_token":         apiToken,
		"log_file":          cfgLogPath,
		"log_max_size_mb":   10,
		"log_max_backups":   3,
		"providers": map[string]any{
			"flow": map[string]any{
				"endpoint":               srv.URL,
				"bypass_proxy":           true,
				"cookie_rotate_interval": "15ms",
				"captcha": map[string]any{
					"provider": "yescaptcha",
					"api_key":  singleCapKey,
				},
				"captcha_pool": []map[string]any{
					{"name": "pool-inline", "provider": "capsolver", "api_key": poolCapKey},
					{"name": "pool-vault", "provider": "2captcha", "vault_key": "captcha/pool-vault"},
				},
				"accounts": []map[string]any{
					{
						"id":        "flow-log-acc",
						"enabled":   true,
						"proxy_url": buildServeProxyURL(proxyUser, proxyPass, "127.0.0.1:19080"),
					},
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

	origLogWriter := log.Writer()
	origSlog := slog.Default()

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
			"--log-file", cliLogPath,
			"--reclaim-interval", "0",
			"--quota-sync-interval", "0",
			"--flow-cookie-rotate-interval", "12ms",
		}, strings.NewReader(""), &stdout, &stderr, serveHooks{
			listen:         func(_, _ string) (net.Listener, error) { return pipeLn, nil },
			onListening:    func(addr string) { readyCh <- addr },
			flowHTTPClient: httpClient,
			logMaxBytes:    750,
			logMaxBackups:  3,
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
	case <-rotatedDone:
	case <-time.After(4 * time.Second):
		cancel()
		<-doneCh
		t.Fatal("timed out waiting for background Flow cookie rotation")
	}

	var preBurstBuilder strings.Builder
	for _, suffix := range []string{"", ".1", ".2", ".3"} {
		if raw, rErr := os.ReadFile(cliLogPath + suffix); rErr == nil {
			preBurstBuilder.Write(raw)
		}
	}
	preBurstLog := preBurstBuilder.String()
	if !strings.Contains(preBurstLog, "difflo server listening") {
		cancel()
		<-doneCh
		t.Fatalf("expected startup log mirrored to log files before rotation burst, got:\n%s", preBurstLog)
	}

	for i := 0; i < 12; i++ {
		log.Printf("stdlog audit idx=%d api=%s pool=%s vault=%s kling=%s proxy=%s",
			i, apiToken, poolCapKey, vaultCapKey, klingAccess, buildServeProxyURL(proxyUser, proxyPass, "127.0.0.1:19080"))
		slog.Info("slog audit line", "idx", i, "cookie", "__Secure-OSID="+osidOld, "bearer", "Bearer "+inlineBearer)
	}

	cancel()
	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("expected clean exit code 0, got %d stderr=%s", code, stderr.String())
		}
	case <-time.After(4 * time.Second):
		t.Fatal("serve did not shut down cleanly")
	}

	if log.Writer() != origLogWriter {
		t.Fatalf("expected global log.Writer() restored after serve shutdown")
	}
	if slog.Default() != origSlog {
		t.Fatalf("expected global slog.Default() restored after serve shutdown")
	}

	wantStdout := fmt.Sprintf("difflo %s listening on 127.0.0.1:3426 (REST + SSE + OpenAI + /mcp)", app.DefaultVersion)
	if strings.TrimSpace(stdout.String()) != wantStdout {
		t.Fatalf("unexpected stdout: %q, want %q", strings.TrimSpace(stdout.String()), wantStdout)
	}

	if _, err := os.Stat(cfgLogPath); !os.IsNotExist(err) {
		t.Fatalf("expected CLI --log-file to override config log_file (%s should not exist), err=%v", cfgLogPath, err)
	}

	var diskCombined strings.Builder
	for _, path := range []string{cliLogPath, cliLogPath + ".1", cliLogPath + ".2", cliLogPath + ".3"} {
		info, statErr := os.Stat(path)
		if statErr != nil {
			t.Fatalf("expected rotated log file %s to exist: %v", path, statErr)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 permissions on %s, got %#o", path, info.Mode().Perm())
		}
		raw, rErr := os.ReadFile(path)
		if rErr != nil {
			t.Fatalf("read %s: %v", path, rErr)
		}
		diskCombined.Write(raw)
	}
	if _, err := os.Stat(cliLogPath + ".4"); !os.IsNotExist(err) {
		t.Fatalf("expected %s.4 to be pruned by backup limit 3, stat err=%v", cliLogPath, err)
	}

	stderrText := stderr.String()
	diskText := diskCombined.String()
	for _, needle := range []string{
		"difflo server listening",
		"flow cookie rotation",
		vault.RedactedPlaceholder,
	} {
		if !strings.Contains(stderrText, needle) {
			t.Fatalf("expected stderr to contain %q, got:\n%s", needle, stderrText)
		}
	}
	for _, needle := range []string{
		"stdlog audit",
		"slog audit line",
		vault.RedactedPlaceholder,
	} {
		if !strings.Contains(diskText, needle) {
			t.Fatalf("expected rotated on-disk logs to contain %q, got:\n%s", needle, diskText)
		}
	}
	if !strings.Contains(preBurstLog+diskText, "flow cookie rotation") {
		t.Fatalf("expected on-disk logs to contain flow cookie rotation audit entry")
	}

	assertNoSecretLeak(t, "serve stdout+stderr+disk logs", stdout.String()+stderrText+preBurstLog+diskText, canaries...)

	if err := os.RemoveAll(cliLogDir); err != nil {
		t.Fatalf("expected all log file handles closed on shutdown; RemoveAll failed: %v", err)
	}

	t.Run("config_log_file_used_when_cli_flag_omitted", func(t *testing.T) {
		subDir := t.TempDir()
		subDataDir := filepath.Join(subDir, "data")
		subLogPath := filepath.Join(subDir, "auto-logs", "from-json.log")
		subCfgPath := filepath.Join(subDir, "difflo.json")
		subRaw, err := json.Marshal(map[string]any{
			"data_dir":  subDataDir,
			"api_token": apiToken,
			"log_file":  subLogPath,
		})
		if err != nil {
			t.Fatalf("marshal sub config: %v", err)
		}
		if err := os.WriteFile(subCfgPath, subRaw, 0o600); err != nil {
			t.Fatalf("write sub config: %v", err)
		}

		subCtx, subCancel := context.WithCancel(context.Background())
		defer subCancel()
		var subOut, subErr bytes.Buffer
		subLn := newMemPipeListener("127.0.0.1:3427")
		subReady := make(chan string, 1)
		subDone := make(chan int, 1)

		go func() {
			subDone <- run(subCtx, []string{
				"serve",
				"--addr", "127.0.0.1:3427",
				"--config", subCfgPath,
				"--reclaim-interval", "0",
				"--quota-sync-interval", "0",
			}, strings.NewReader(""), &subOut, &subErr, serveHooks{
				listen:      func(_, _ string) (net.Listener, error) { return subLn, nil },
				onListening: func(addr string) { subReady <- addr },
			})
		}()

		select {
		case <-subReady:
		case code := <-subDone:
			t.Fatalf("sub serve exited early code=%d stderr=%s", code, subErr.String())
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for sub serve")
		}
		subCancel()
		if code := <-subDone; code != 0 {
			t.Fatalf("sub serve exit=%d stderr=%s", code, subErr.String())
		}

		rawDisk, err := os.ReadFile(subLogPath)
		if err != nil {
			t.Fatalf("expected config log_file %s created: %v", subLogPath, err)
		}
		if !strings.Contains(string(rawDisk), "difflo server listening") {
			t.Fatalf("expected startup log in config log_file, got %q", string(rawDisk))
		}
		assertNoSecretLeak(t, "sub serve disk log", string(rawDisk)+subErr.String(), apiToken)
		if err := os.RemoveAll(filepath.Dir(subLogPath)); err != nil {
			t.Fatalf("RemoveAll config log dir failed: %v", err)
		}
	})
}
