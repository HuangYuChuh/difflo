package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/libtv"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func newOfflineOAuthTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	ln := newMemPipeListener("127.0.0.1:18427")
	srv := &httptest.Server{
		Listener: ln,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	t.Cleanup(srv.Close)

	transport := &http.Transport{
		DialContext: ln.DialContext,
	}
	t.Cleanup(transport.CloseIdleConnections)

	client := &http.Client{
		Timeout:   10 * time.Second,
		Transport: transport,
	}
	return srv, client
}

func assertNoSecretLeak(t *testing.T, label, text string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if secret == "" {
			continue
		}
		if strings.Contains(text, secret) {
			t.Fatalf("%s leaked raw secret %q", label, "[SECRET-MATCHED]")
		}
	}
}

func openDataDirVault(t *testing.T, dataDir string) *vault.FileVault {
	t.Helper()
	key, err := config.ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	defer clear(key)
	fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	return fv
}

func TestAuthSetKeyListDeleteAndSecretHygiene(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-auth-data")
	envSecret := "sk-live-super-secret-env-key-99887766"
	stdinSecret := "custom_unformatted_api_secret_55443322"

	t.Setenv("DIFFLO_TEST_PAYG_KEY", envSecret)

	var stdout, stderr bytes.Buffer
	code := run(
		context.Background(),
		[]string{"auth", "set-key", "--key", "payg/openai", "--value-env", "DIFFLO_TEST_PAYG_KEY", "--data-dir", dataDir},
		strings.NewReader(""),
		&stdout,
		&stderr,
		serveHooks{},
	)
	if code != 0 {
		t.Fatalf("auth set-key --value-env failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "set-key env stdout", stdout.String(), envSecret)
	assertNoSecretLeak(t, "set-key env stderr", stderr.String(), envSecret)

	stdout.Reset()
	stderr.Reset()
	cfgPath := filepath.Join(t.TempDir(), "difflo-cfg.json")
	cfgJSON, err := json.Marshal(map[string]any{
		"data_dir": dataDir,
	})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgJSON, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	code = run(
		context.Background(),
		[]string{"auth", "set-key", "--key", "payg/custom", "--stdin", "--config", cfgPath},
		strings.NewReader("  "+stdinSecret+"\r\n"),
		&stdout,
		&stderr,
		serveHooks{},
	)
	if code != 0 {
		t.Fatalf("auth set-key --stdin failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "set-key stdin stdout", stdout.String(), stdinSecret, envSecret)
	assertNoSecretLeak(t, "set-key stdin stderr", stderr.String(), stdinSecret, envSecret)

	vaultPath := filepath.Join(dataDir, config.VaultFileName)
	rawDisk, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault.enc: %v", err)
	}
	assertNoSecretLeak(t, "vault.enc disk ciphertext", string(rawDisk), envSecret, stdinSecret)
	if runtime.GOOS != "windows" {
		info, statErr := os.Stat(vaultPath)
		if statErr != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 on vault.enc, got err=%v perm=%#o", statErr, info.Mode().Perm())
		}
	}

	fv := openDataDirVault(t, dataDir)
	gotEnv, err := fv.Get("payg/openai")
	if err != nil || gotEnv.Expose() != envSecret {
		t.Fatalf("expected decrypted payg/openai secret, err=%v", err)
	}
	gotStdin, err := fv.Get("payg/custom")
	if err != nil || gotStdin.Expose() != stdinSecret {
		t.Fatalf("expected decrypted payg/custom secret, err=%v", err)
	}

	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"auth", "list", "--data-dir", dataDir}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("auth list failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "auth list stdout", stdout.String(), envSecret, stdinSecret)
	assertNoSecretLeak(t, "auth list stderr", stderr.String(), envSecret, stdinSecret)

	var listOut authListOutput
	if err := json.Unmarshal(stdout.Bytes(), &listOut); err != nil {
		t.Fatalf("decode auth list JSON: %v\nraw=%s", err, stdout.String())
	}
	if !slices.Equal(listOut.Keys, []string{"payg/custom", "payg/openai"}) {
		t.Fatalf("unexpected listed keys: %+v", listOut.Keys)
	}

	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"auth", "delete", "--key", "payg/openai", "--data-dir", dataDir}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("auth delete failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "auth delete stdout", stdout.String(), envSecret, stdinSecret)

	stdout.Reset()
	stderr.Reset()
	code = run(context.Background(), []string{"auth", "list", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("auth list after delete failed: code=%d stderr=%s", code, stderr.String())
	}
	if err := json.Unmarshal(stdout.Bytes(), &listOut); err != nil {
		t.Fatalf("decode auth list JSON: %v", err)
	}
	if !slices.Equal(listOut.Keys, []string{"payg/custom"}) {
		t.Fatalf("expected only payg/custom after delete, got %+v", listOut.Keys)
	}

	leakAttemptPositional := "raw_cli_arg_secret_never_echo_12345"
	leakAttemptFlag := "raw_unknown_flag_secret_never_echo_67890"
	leakAttemptBool := "raw_bool_flag_secret_never_echo_24680"
	leakAttemptBareDash := "bare_dash_flag_secret_never_echo_13579"
	leakAttemptEnvValue := "raw-secret-mistaken-for-env-name-97531"
	for _, badArgs := range [][]string{
		{"auth", "set-key", "--key", "payg/bad", leakAttemptPositional},
		{"auth", "set-key", "--key", "payg/bad", "--secret=" + leakAttemptFlag},
		{"auth", "set-key", "--key", "payg/bad", "-" + leakAttemptBareDash},
		{"auth", "set-key", "--key", "payg/bad", "--stdin=" + leakAttemptBool},
		{"auth", "set-key", "--key", "payg/bad", "--value-env", leakAttemptEnvValue},
		{"auth", "set-key", "--key", "payg/bad", "--value-env", "DIFFLO_UNSET_SECRET_VAR_XYZ"},
		{"auth", "set-key", "--key", "payg/bad"},
		{"auth", "set-key", "--key", "libtv/oauth_pending/reserved", "--stdin"},
		{"auth", "set-key", "--key", "payg/bad", "--value-env", "DIFFLO_TEST_PAYG_KEY", "--stdin"},
	} {
		stdout.Reset()
		stderr.Reset()
		code = run(context.Background(), badArgs, strings.NewReader("ignored"), &stdout, &stderr, serveHooks{})
		if code == 0 {
			t.Fatalf("expected non-zero exit code for %v", badArgs[:3])
		}
		assertNoSecretLeak(t, "rejected CLI stdout", stdout.String(), leakAttemptPositional, leakAttemptFlag, leakAttemptBool, leakAttemptBareDash, leakAttemptEnvValue, envSecret)
		assertNoSecretLeak(t, "rejected CLI stderr", stderr.String(), leakAttemptPositional, leakAttemptFlag, leakAttemptBool, leakAttemptBareDash, leakAttemptEnvValue, envSecret)
	}
}

func TestAuthLibTVLoginOAuth21DCRPKCEAndEncryptedPersistence(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	dcrClientSecret := "dcr_client_secret_confidential_9012"
	issuedAccessToken := "libtv_access_tok_ultra_secret_3456"
	issuedRefreshToken := "libtv_refresh_tok_ultra_secret_7890"
	issuedAuthCode := "oauth_auth_code_single_use_5566"

	var (
		mu                 sync.Mutex
		lastChallengeByCID = make(map[string]string)
		dcrCalls           atomic.Int32
		tokenCalls         atomic.Int32
		srvURL             string
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(libtv.AuthServerMetadata{
			Issuer:                        srvURL,
			AuthorizationEndpoint:         srvURL + "/oauth/authorize",
			TokenEndpoint:                 srvURL + "/oauth/token",
			RegistrationEndpoint:          srvURL + "/oauth/register",
			CodeChallengeMethodsSupported: []string{"S256"},
		})
	})
	mux.HandleFunc("/oauth/register", func(w http.ResponseWriter, r *http.Request) {
		n := dcrCalls.Add(1)
		var req libtv.DCRRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		cid := fmt.Sprintf("dcr-client-%d", n)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"client_id":     cid,
			"client_secret": dcrClientSecret,
			"client_name":   req.ClientName,
			"redirect_uris": req.RedirectURIs,
		})
	})
	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		tokenCalls.Add(1)
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		if vals.Get("grant_type") != "authorization_code" {
			http.Error(w, `{"error":"unsupported_grant_type"}`, http.StatusBadRequest)
			return
		}
		if vals.Get("code") != issuedAuthCode {
			http.Error(w, `{"error":"invalid_grant","error_description":"Bearer leaked_upstream_token_111"}`, http.StatusBadRequest)
			return
		}
		verifier := vals.Get("code_verifier")
		if verifier == "" {
			http.Error(w, `{"error":"invalid_request","error_description":"missing code_verifier"}`, http.StatusBadRequest)
			return
		}
		cid := vals.Get("client_id")
		mu.Lock()
		expectedChallenge := lastChallengeByCID[cid]
		mu.Unlock()
		if expectedChallenge != "" {
			sum := sha256.Sum256([]byte(verifier))
			gotChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
			if gotChallenge != expectedChallenge {
				http.Error(w, `{"error":"invalid_grant","error_description":"pkce S256 mismatch"}`, http.StatusBadRequest)
				return
			}
		}
		if strings.HasPrefix(cid, "dcr-client-") && vals.Get("client_secret") != dcrClientSecret {
			http.Error(w, `{"error":"invalid_client"}`, http.StatusUnauthorized)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  issuedAccessToken,
			"refresh_token": issuedRefreshToken,
			"token_type":    "Bearer",
			"scope":         libtv.DefaultScopes,
			"expires_in":    3600,
		})
	})

	srv, httpClient := newOfflineOAuthTestServer(t, mux)
	srvURL = srv.URL
	hooks := serveHooks{oauthHTTPClient: httpClient}

	t.Run("two_step_dcr_pkce_initiate_and_callback_exchange", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "libtv-two-step")
		var stdout, stderr bytes.Buffer

		code := run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-acc-1", "--endpoint", srv.URL, "--data-dir", dataDir},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		)
		if code != 0 {
			t.Fatalf("libtv-login step 1 failed: code=%d stderr=%s", code, stderr.String())
		}
		assertNoSecretLeak(t, "step 1 stdout", stdout.String(), dcrClientSecret, issuedAccessToken, issuedRefreshToken)
		assertNoSecretLeak(t, "step 1 stderr", stderr.String(), dcrClientSecret, issuedAccessToken, issuedRefreshToken)

		var initOut libtvLoginInitOutput
		if err := json.Unmarshal(stdout.Bytes(), &initOut); err != nil {
			t.Fatalf("decode step 1 JSON: %v\nraw=%s", err, stdout.String())
		}
		if initOut.ClientID == "" || initOut.State == "" || initOut.CodeChallenge == "" || initOut.CodeChallengeMethod != "S256" {
			t.Fatalf("incomplete step 1 output: %+v", initOut)
		}
		parsedAuthURL, err := url.Parse(initOut.AuthorizeURL)
		if err != nil || parsedAuthURL.Query().Get("code_challenge") != initOut.CodeChallenge || parsedAuthURL.Query().Get("state") != initOut.State {
			t.Fatalf("invalid authorize_url: %s", initOut.AuthorizeURL)
		}

		mu.Lock()
		lastChallengeByCID[initOut.ClientID] = initOut.CodeChallenge
		mu.Unlock()

		stdout.Reset()
		stderr.Reset()
		if listCode := run(context.Background(), []string{"auth", "list", "--data-dir", dataDir}, strings.NewReader(""), &stdout, &stderr, hooks); listCode != 0 {
			t.Fatalf("auth list before exchange failed: %s", stderr.String())
		}
		var preList authListOutput
		_ = json.Unmarshal(stdout.Bytes(), &preList)
		if len(preList.Keys) != 0 {
			t.Fatalf("pending session key must not leak as finalized credential in auth list, got %v", preList.Keys)
		}

		stdout.Reset()
		stderr.Reset()
		badCB := initOut.RedirectURI + "?code=" + issuedAuthCode + "&state=wrong-csrf-state"
		badCode := run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-acc-1", "--callback-url", badCB, "--data-dir", dataDir},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		)
		if badCode == 0 {
			t.Fatal("expected CSRF state mismatch to fail")
		}
		assertNoSecretLeak(t, "csrf error stderr", stderr.String(), issuedAuthCode, dcrClientSecret)

		stdout.Reset()
		stderr.Reset()
		goodCB := initOut.RedirectURI + "?code=" + url.QueryEscape(issuedAuthCode) + "&state=" + url.QueryEscape(initOut.State)
		code = run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-acc-1", "--callback-url", goodCB, "--data-dir", dataDir},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		)
		if code != 0 {
			t.Fatalf("libtv-login step 2 failed: code=%d stderr=%s", code, stderr.String())
		}
		assertNoSecretLeak(t, "step 2 stdout", stdout.String(), dcrClientSecret, issuedAccessToken, issuedRefreshToken, issuedAuthCode)
		assertNoSecretLeak(t, "step 2 stderr", stderr.String(), dcrClientSecret, issuedAccessToken, issuedRefreshToken, issuedAuthCode)

		var doneOut libtvLoginCompleteOutput
		if err := json.Unmarshal(stdout.Bytes(), &doneOut); err != nil {
			t.Fatalf("decode step 2 JSON: %v", err)
		}
		if doneOut.Status != "authenticated" || doneOut.AccountID != "libtv-acc-1" || doneOut.VaultKey != "libtv/oauth/libtv-acc-1" {
			t.Fatalf("unexpected step 2 output: %+v", doneOut)
		}

		rawVaultBytes, err := os.ReadFile(filepath.Join(dataDir, config.VaultFileName))
		if err != nil {
			t.Fatalf("read vault.enc: %v", err)
		}
		assertNoSecretLeak(t, "vault.enc raw bytes", string(rawVaultBytes), dcrClientSecret, issuedAccessToken, issuedRefreshToken)

		fv := openDataDirVault(t, dataDir)
		oauthVerifier := libtv.NewOAuthClient(fv, httpClient, nil)
		bundle, err := oauthVerifier.LoadTokenBundle("libtv-acc-1")
		if err != nil {
			t.Fatalf("LoadTokenBundle: %v", err)
		}
		if bundle.AccessToken.Expose() != issuedAccessToken || bundle.RefreshToken.Expose() != issuedRefreshToken || bundle.ClientSecret.Expose() != dcrClientSecret {
			t.Fatalf("decrypted token bundle mismatch")
		}
	})

	t.Run("explicit_stateless_flags_and_config_mcp_endpoint_fallback", func(t *testing.T) {
		dir := t.TempDir()
		dataDir := filepath.Join(dir, "data")
		cfgPath := filepath.Join(dir, "difflo.json")
		cfgRaw, _ := json.Marshal(map[string]any{
			"data_dir": dataDir,
			"providers": map[string]any{
				"libtv": map[string]any{
					"endpoint": srv.URL + "/mcp",
				},
			},
		})
		if err := os.WriteFile(cfgPath, cfgRaw, 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}

		var stdout, stderr bytes.Buffer
		shortVerifier := "too_short_verifier_secret_123"
		if badV := run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-stateless", "--config", cfgPath, "--verifier", shortVerifier},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		); badV != 2 {
			t.Fatalf("expected exit code 2 for invalid RFC 7636 --verifier, got %d", badV)
		}
		assertNoSecretLeak(t, "invalid verifier stderr", stderr.String(), shortVerifier)

		stdout.Reset()
		stderr.Reset()
		if step1Code := run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-stateless", "--config", cfgPath, "--state", "abandoned-old-state"},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		); step1Code != 0 {
			t.Fatalf("abandoned step 1 failed: %s", stderr.String())
		}

		explicitVerifier := "explicit_pkce_verifier_secret_value_00998877665544332211"
		explicitState := "explicit-state-42"
		explicitClientID := "static-client-42"
		sum := sha256.Sum256([]byte(explicitVerifier))
		mu.Lock()
		lastChallengeByCID[explicitClientID] = base64.RawURLEncoding.EncodeToString(sum[:])
		mu.Unlock()

		redirectBase := defaultLibTVRedirectURL()
		stdout.Reset()
		stderr.Reset()
		badCB := redirectBase + "?code=wrong_code+secret/999&state=" + explicitState
		failCode := run(
			context.Background(),
			[]string{
				"auth", "libtv-login",
				"--account", "libtv-stateless",
				"--config", cfgPath,
				"--callback-url", badCB,
				"--state", explicitState,
				"--verifier", explicitVerifier,
				"--client-id", explicitClientID,
			},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		)
		if failCode == 0 {
			t.Fatal("expected invalid authorization code exchange to fail")
		}
		assertNoSecretLeak(t, "failed exchange stderr", stderr.String(), explicitVerifier, "wrong_code+secret/999", "wrong_code%2Bsecret%2F999", "leaked_upstream_token_111")

		stdout.Reset()
		stderr.Reset()
		goodCB := redirectBase + "?code=" + issuedAuthCode + "&state=" + explicitState
		okCode := run(
			context.Background(),
			[]string{
				"auth", "libtv-login",
				"--account", "libtv-stateless",
				"--config", cfgPath,
				"--callback-url", goodCB,
				"--state", explicitState,
				"--verifier", explicitVerifier,
				"--client-id", explicitClientID,
			},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		)
		if okCode != 0 {
			t.Fatalf("stateless libtv-login exchange failed (should supersede stale pending session): code=%d stderr=%s", okCode, stderr.String())
		}
		assertNoSecretLeak(t, "stateless stdout", stdout.String(), explicitVerifier, issuedAuthCode, issuedAccessToken, issuedRefreshToken)

		fv := openDataDirVault(t, dataDir)
		expiredRaw, _ := json.Marshal(libtvPendingSession{
			AccountID:   "libtv-expired",
			RedirectURI: redirectBase,
			ClientID:    "dcr-client-1",
			State:       "expired-state",
			Verifier:    explicitVerifier,
			CreatedAt:   time.Now().UTC().Add(-30 * time.Minute),
		})
		_ = fv.Set(libtvPendingKeyPrefix+"libtv-expired", vault.NewSecretString(string(expiredRaw)))
		stdout.Reset()
		stderr.Reset()
		if expCode := run(
			context.Background(),
			[]string{"auth", "libtv-login", "--account", "libtv-expired", "--data-dir", dataDir, "--callback-url", redirectBase + "?code=" + issuedAuthCode + "&state=expired-state"},
			strings.NewReader(""),
			&stdout,
			&stderr,
			hooks,
		); expCode == 0 {
			t.Fatal("expected expired pending session to be rejected")
		}
		bundle, err := libtv.NewOAuthClient(fv, httpClient, nil).LoadTokenBundle("libtv-stateless")
		if err != nil || bundle.AccessToken.Expose() != issuedAccessToken {
			t.Fatalf("expected stored bundle for libtv-stateless, err=%v", err)
		}
	})
}

func TestConcurrentAuthCommandsAndServeUsage(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	var helpOut, helpErr bytes.Buffer
	if code := run(context.Background(), []string{"--help"}, strings.NewReader(""), &helpOut, &helpErr, serveHooks{}); code != 0 {
		t.Fatalf("help failed: %d", code)
	}
	if !strings.Contains(helpOut.String(), "difflo auth") {
		t.Fatalf("expected printUsage to document difflo auth, got:\n%s", helpOut.String())
	}

	const workers = 6
	var wg sync.WaitGroup
	baseDir := t.TempDir()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			workerDir := filepath.Join(baseDir, fmt.Sprintf("w-%d", idx))
			secret := fmt.Sprintf("worker_secret_val_%d_98765", idx)
			keyName := fmt.Sprintf("payg/worker-%d", idx)

			var out, errBuf bytes.Buffer
			if code := run(
				context.Background(),
				[]string{"auth", "set-key", "--key", keyName, "--stdin", "--data-dir", workerDir},
				strings.NewReader(secret+"\n"),
				&out,
				&errBuf,
				serveHooks{},
			); code != 0 {
				t.Errorf("worker %d set-key failed: %s", idx, errBuf.String())
				return
			}
			assertNoSecretLeak(t, "concurrent set-key", out.String()+errBuf.String(), secret)

			out.Reset()
			errBuf.Reset()
			if code := run(
				context.Background(),
				[]string{"auth", "list", "--data-dir", workerDir},
				strings.NewReader(""),
				&out,
				&errBuf,
				serveHooks{},
			); code != 0 {
				t.Errorf("worker %d list failed: %s", idx, errBuf.String())
				return
			}
			assertNoSecretLeak(t, "concurrent list", out.String()+errBuf.String(), secret)
		}(i)
	}
	wg.Wait()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pipeLn := newMemPipeListener("127.0.0.1:3429")
	readyCh := make(chan string, 1)
	doneCh := make(chan int, 1)
	var serveOut, serveErr bytes.Buffer
	dbPath := filepath.Join(t.TempDir(), "serve-bg.db")

	go func() {
		doneCh <- run(
			ctx,
			[]string{
				"serve",
				"--addr", "127.0.0.1:3429",
				"--db", dbPath,
				"--reclaim-interval", "8ms",
				"--quota-sync-interval", "8ms",
			},
			strings.NewReader(""),
			&serveOut,
			&serveErr,
			serveHooks{
				listen: func(_, _ string) (net.Listener, error) { return pipeLn, nil },
				onListening: func(addr string) {
					readyCh <- addr
				},
			},
		)
	}()

	select {
	case <-readyCh:
	case code := <-doneCh:
		t.Fatalf("serve exited early: code=%d stderr=%s", code, serveErr.String())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for serve")
	}

	time.Sleep(25 * time.Millisecond)
	cancel()

	select {
	case code := <-doneCh:
		if code != 0 {
			t.Fatalf("serve exit code=%d stderr=%s", code, serveErr.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("serve did not shut down cleanly with active background loops")
	}
}

func TestDefaultLibTVEndpointAndRFC9728ResourceBinding(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")

	wantDefault := (&url.URL{Scheme: "https", Host: "mcp.liblib.tv", Path: "/mcp"}).String()
	if got := defaultLibTVEndpointURL(); got != wantDefault {
		t.Fatalf("defaultLibTVEndpointURL() = %q, want %q", got, wantDefault)
	}

	var (
		srvURL           string
		seenExchangeRes  string
		subpath404Hits   atomic.Int32
		issuedAuthCode   = "code_rfc9728_7788"
		issuedAccessTok  = "at_rfc9728_secret_1122"
		issuedRefreshTok = "rt_rfc9728_secret_3344"
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"resource":              srvURL + "/mcp",
			"authorization_servers": []string{srvURL + "/"},
		})
	})
	mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":                 srvURL + "/",
			"authorization_endpoint": srvURL + "/authorize",
			"token_endpoint":         srvURL + "/token",
			"registration_endpoint":  srvURL + "/register",
		})
	})
	mux.HandleFunc("/mcp/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
		subpath404Hits.Add(1)
		http.NotFound(w, nil)
	})
	mux.HandleFunc("/register", func(w http.ResponseWriter, r *http.Request) {
		var req libtv.DCRRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"client_id":     "dcr_public_client_9728",
			"client_name":   req.ClientName,
			"redirect_uris": req.RedirectURIs,
		})
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(raw))
		seenExchangeRes = vals.Get("resource")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  issuedAccessTok,
			"refresh_token": issuedRefreshTok,
			"token_type":    "Bearer",
			"scope":         libtv.DefaultScopes,
			"expires_in":    3600,
		})
	})

	srv, httpClient := newOfflineOAuthTestServer(t, mux)
	srvURL = srv.URL
	hooks := serveHooks{oauthHTTPClient: httpClient}
	dataDir := filepath.Join(t.TempDir(), "libtv-9728")

	var stdout, stderr bytes.Buffer
	code := run(
		context.Background(),
		[]string{"auth", "libtv-login", "--account", "libtv-main", "--endpoint", srv.URL + "/mcp", "--data-dir", dataDir},
		strings.NewReader(""),
		&stdout,
		&stderr,
		hooks,
	)
	if code != 0 {
		t.Fatalf("libtv-login initiate failed: code=%d stderr=%s", code, stderr.String())
	}
	if subpath404Hits.Load() != 0 {
		t.Fatalf("expected 0 hits on /mcp/.well-known/oauth-authorization-server, got %d", subpath404Hits.Load())
	}
	var initOut libtvLoginInitOutput
	if err := json.Unmarshal(stdout.Bytes(), &initOut); err != nil {
		t.Fatalf("decode init JSON: %v", err)
	}
	parsedAuth, err := url.Parse(initOut.AuthorizeURL)
	if err != nil {
		t.Fatalf("parse authorize_url: %v", err)
	}
	if gotRes := parsedAuth.Query().Get("resource"); gotRes != srv.URL+"/mcp" {
		t.Fatalf("expected authorize_url resource=%q, got %q", srv.URL+"/mcp", gotRes)
	}

	stdout.Reset()
	stderr.Reset()
	cb := initOut.RedirectURI + "?code=" + url.QueryEscape(issuedAuthCode) + "&state=" + url.QueryEscape(initOut.State)
	code = run(
		context.Background(),
		[]string{"auth", "libtv-login", "--account", "libtv-main", "--callback-url", cb, "--data-dir", dataDir},
		strings.NewReader(""),
		&stdout,
		&stderr,
		hooks,
	)
	if code != 0 {
		t.Fatalf("libtv-login exchange failed: code=%d stderr=%s", code, stderr.String())
	}
	if seenExchangeRes != srv.URL+"/mcp" {
		t.Fatalf("expected token exchange resource=%q, got %q", srv.URL+"/mcp", seenExchangeRes)
	}
}
