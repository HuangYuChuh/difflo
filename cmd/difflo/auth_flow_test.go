package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
)

func fakeFlowProjectsHTML(email string) string {
	return `<!doctype html><html><body><script>window.WIZ_global_data = {"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","oPEP7c":"` + email + `"};</script></body></html>`
}

func TestAuthFlowLoginImportAndUpdateByEmail(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	osid1 := "flow_osid_secret_first_112233"
	sid1 := "google_sid_secret_first_445566"
	osid2 := "flow_osid_secret_second_778899"
	sid2 := "google_sid_secret_second_001122"

	srv, httpClient := newOfflineOAuthTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			http.NotFound(w, r)
			return
		}
		cookieHdr := r.Header.Get("Cookie")
		if !strings.Contains(cookieHdr, "__Secure-OSID=") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(fakeFlowProjectsHTML("Artist@Example.COM")))
	}))
	hooks := serveHooks{flowHTTPClient: httpClient}
	dataDir := filepath.Join(t.TempDir(), "flow-auth-data")

	// 1. Import browser-exported JSON via --stdin (including short flag cookies like "1"/"a" to ensure scrubbing never corrupts JSON output).
	jsonCookies := `[
		{"name":"__Secure-OSID","value":"` + osid1 + `","domain":"flow.google.com","hostOnly":true,"path":"/","secure":true,"httpOnly":true},
		{"name":"SID","value":"` + sid1 + `","domain":".google.com","path":"/","secure":true},
		{"name":"PREF","value":"1","domain":".google.com","path":"/"},
		{"name":"LANG","value":"a","domain":".google.com","path":"/"}
	]`

	var stdout, stderr bytes.Buffer
	code := run(
		context.Background(),
		[]string{"auth", "flow-login", "--stdin", "--account", "flow-studio", "--endpoint", srv.URL, "--data-dir", dataDir},
		strings.NewReader(jsonCookies),
		&stdout,
		&stderr,
		hooks,
	)
	if code != 0 {
		t.Fatalf("flow-login --stdin failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "flow-login stdin stdout", stdout.String(), osid1, sid1)
	assertNoSecretLeak(t, "flow-login stdin stderr", stderr.String(), osid1, sid1)

	var out1 flowLoginOutput
	if err := json.Unmarshal(stdout.Bytes(), &out1); err != nil {
		t.Fatalf("decode stdout JSON: %v\nraw=%s", err, stdout.String())
	}
	if out1.Status != "authenticated" || out1.Email != "artist@example.com" || out1.AccountID != "flow-studio" ||
		out1.VaultKey != "flow/session/artist@example.com" || out1.Updated || out1.VaultSource == "" {
		t.Fatalf("unexpected first flow-login output: %+v", out1)
	}

	vaultPath := filepath.Join(dataDir, config.VaultFileName)
	rawDisk, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault.enc: %v", err)
	}
	assertNoSecretLeak(t, "vault.enc disk ciphertext", string(rawDisk), osid1, sid1)

	fv := openDataDirVault(t, dataDir)
	rec1, err := flow.LoadSessionByEmail(fv, "artist@example.com")
	if err != nil {
		t.Fatalf("LoadSessionByEmail: %v", err)
	}
	if rec1.AccountID != "flow-studio" || len(rec1.Cookies) != 4 {
		t.Fatalf("unexpected stored record: %+v", rec1)
	}

	// 2. Import Cookie header string via --file for the same email -> updates in place.
	cookieFile := filepath.Join(t.TempDir(), "cookies.txt")
	cookieStr := "Cookie: __Secure-OSID=" + osid2 + "; SID=" + sid2
	if err := os.WriteFile(cookieFile, []byte(cookieStr), 0o600); err != nil {
		t.Fatalf("write cookie file: %v", err)
	}

	stdout.Reset()
	stderr.Reset()
	code = run(
		context.Background(),
		[]string{"auth", "flow-login", "--file", cookieFile, "--endpoint", srv.URL, "--data-dir", dataDir},
		strings.NewReader(""),
		&stdout,
		&stderr,
		hooks,
	)
	if code != 0 {
		t.Fatalf("flow-login --file update failed: code=%d stderr=%s", code, stderr.String())
	}
	assertNoSecretLeak(t, "flow-login file stdout", stdout.String(), osid1, sid1, osid2, sid2)
	assertNoSecretLeak(t, "flow-login file stderr", stderr.String(), osid1, sid1, osid2, sid2)

	var out2 flowLoginOutput
	if err := json.Unmarshal(stdout.Bytes(), &out2); err != nil {
		t.Fatalf("decode update stdout JSON: %v", err)
	}
	if out2.Status != "authenticated" || out2.Email != "artist@example.com" || out2.VaultKey != out1.VaultKey || !out2.Updated {
		t.Fatalf("expected updated=true on same vault_key, got %+v", out2)
	}

	rawDisk2, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read updated vault.enc: %v", err)
	}
	assertNoSecretLeak(t, "updated vault.enc", string(rawDisk2), osid1, sid1, osid2, sid2)

	fv2 := openDataDirVault(t, dataDir)
	rec2, err := flow.LoadSessionByEmail(fv2, "artist@example.com")
	if err != nil {
		t.Fatalf("LoadSessionByEmail after update: %v", err)
	}
	if rec2.AccountID != "flow-studio" {
		t.Fatalf("expected preserved account_id=flow-studio, got %q", rec2.AccountID)
	}
	var gotOSID2 bool
	for _, c := range rec2.Cookies {
		if c.Name == "__Secure-OSID" && c.Value == osid2 {
			gotOSID2 = true
		}
	}
	if !gotOSID2 {
		t.Fatalf("expected updated __Secure-OSID value in vault, got %+v", rec2.Cookies)
	}

	// Verify only 1 key exists in `auth list`.
	stdout.Reset()
	stderr.Reset()
	if listCode := run(context.Background(), []string{"auth", "list", "--data-dir", dataDir}, strings.NewReader(""), &stdout, &stderr, hooks); listCode != 0 {
		t.Fatalf("auth list failed: code=%d stderr=%s", listCode, stderr.String())
	}
	var listOut authListOutput
	if err := json.Unmarshal(stdout.Bytes(), &listOut); err != nil {
		t.Fatalf("decode auth list: %v", err)
	}
	if !slices.Equal(listOut.Keys, []string{"flow/session/artist@example.com"}) {
		t.Fatalf("expected single flow session key in auth list, got %+v", listOut.Keys)
	}
}

func TestAuthFlowLoginRejectsInvalidCookiesAndSessionsWithoutTouchingVault(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	t.Run("missing_osid_does_not_create_vault", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "no-vault-osid")
		sidSecret := "secret_sid_value_missing_osid_999"
		var stdout, stderr bytes.Buffer
		code := run(
			context.Background(),
			[]string{"auth", "flow-login", "--stdin", "--data-dir", dataDir},
			strings.NewReader("SID="+sidSecret),
			&stdout,
			&stderr,
			serveHooks{},
		)
		if code == 0 {
			t.Fatal("expected non-zero exit for missing __Secure-OSID")
		}
		if !strings.Contains(stderr.String(), "__Secure-OSID") {
			t.Fatalf("expected error mentioning __Secure-OSID, got: %s", stderr.String())
		}
		assertNoSecretLeak(t, "missing osid output", stdout.String()+stderr.String(), sidSecret)
		if _, err := os.Stat(filepath.Join(dataDir, config.VaultFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("vault file must not be created on failed validation, stat err=%v", err)
		}
	})

	sessionCases := []struct {
		name    string
		handler http.HandlerFunc
	}{
		{
			name: "redirect_to_accounts_google_com",
			handler: func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, "https://accounts.google.com/ServiceLogin?continue=https://flow.google.com/projects", http.StatusFound)
			},
		},
		{
			name: "http_401",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusUnauthorized)
				_, _ = w.Write([]byte("unauthorized"))
			},
		},
		{
			name: "missing_email",
			handler: func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`<html>boq_labs-ai-sandbox-frontend_20260401</html>`))
			},
		},
	}

	for _, tc := range sessionCases {
		t.Run(tc.name, func(t *testing.T) {
			srv, httpClient := newOfflineOAuthTestServer(t, tc.handler)
			dataDir := filepath.Join(t.TempDir(), "no-vault-"+tc.name)
			osidSecret := "secret_osid_" + tc.name + "_12345"
			sidSecret := "secret_sid_" + tc.name + "_67890"
			rawCookie := "__Secure-OSID=" + osidSecret + "; SID=" + sidSecret

			var stdout, stderr bytes.Buffer
			code := run(
				context.Background(),
				[]string{"auth", "flow-login", "--stdin", "--endpoint", srv.URL, "--data-dir", dataDir},
				strings.NewReader(rawCookie),
				&stdout,
				&stderr,
				serveHooks{flowHTTPClient: httpClient},
			)
			if code == 0 {
				t.Fatalf("expected non-zero exit for %s", tc.name)
			}
			if strings.TrimSpace(stderr.String()) == "" {
				t.Fatalf("expected error message on stderr for %s", tc.name)
			}
			assertNoSecretLeak(t, tc.name+" output", stdout.String()+stderr.String(), osidSecret, sidSecret)
			if _, err := os.Stat(filepath.Join(dataDir, config.VaultFileName)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("vault file must not be created for %s, stat err=%v", tc.name, err)
			}
		})
	}
}

func TestAuthFlowLoginFlagErrorsAndReservedPrefix(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	proxySecret := "SecretProxyPass54321"
	dataDir := filepath.Join(t.TempDir(), "flag-errors")
	cookieFile := filepath.Join(t.TempDir(), "dummy.txt")
	_ = os.WriteFile(cookieFile, []byte("__Secure-OSID=a; SID=b"), 0o600)

	badFlagCases := [][]string{
		{"auth", "flow-login", "--data-dir", dataDir},
		{"auth", "flow-login", "--stdin", "--file", cookieFile, "--data-dir", dataDir},
		{"auth", "flow-login", "--stdin", "--unknown-flag=" + proxySecret, "--data-dir", dataDir},
	}
	for _, args := range badFlagCases {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 2 {
			t.Fatalf("expected exit 2 for %v, got %d (stderr=%s)", args, code, stderr.String())
		}
		assertNoSecretLeak(t, "bad flag output", stdout.String()+stderr.String(), proxySecret)
		if _, err := os.Stat(filepath.Join(dataDir, config.VaultFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("vault must not be created on flag error, stat err=%v", err)
		}
	}

	// Invalid --proxy fails with exit 1, does not leak proxy password, does not touch vault.
	{
		var stdout, stderr bytes.Buffer
		code := run(
			context.Background(),
			[]string{"auth", "flow-login", "--stdin", "--proxy", "ftp://user:" + proxySecret + "@proxy.example.com:8080", "--data-dir", dataDir},
			strings.NewReader("__Secure-OSID=abc; SID=def"),
			&stdout,
			&stderr,
			serveHooks{},
		)
		if code != 1 {
			t.Fatalf("expected exit 1 for invalid proxy, got %d (stderr=%s)", code, stderr.String())
		}
		assertNoSecretLeak(t, "invalid proxy output", stdout.String()+stderr.String(), proxySecret)
		if _, err := os.Stat(filepath.Join(dataDir, config.VaultFileName)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("vault must not be created on proxy error, stat err=%v", err)
		}
	}

	// Reserved prefix rejection in `auth set-key`.
	{
		secretVal := "should_not_leak_reserved_flow_999"
		var stdout, stderr bytes.Buffer
		code := run(
			context.Background(),
			[]string{"auth", "set-key", "--key", "flow/session/test@example.com", "--stdin", "--data-dir", dataDir},
			strings.NewReader(secretVal),
			&stdout,
			&stderr,
			serveHooks{},
		)
		if code != 2 {
			t.Fatalf("expected exit 2 for reserved flow/session/ prefix, got %d (stderr=%s)", code, stderr.String())
		}
		if !strings.Contains(stderr.String(), "reserved") {
			t.Fatalf("expected reserved error message, got: %s", stderr.String())
		}
		assertNoSecretLeak(t, "reserved prefix output", stdout.String()+stderr.String(), secretVal)
	}
}

func TestAuthFlowLoginResolvesConfigEndpointAndAccountBaseURL(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	srv, httpClient := newOfflineOAuthTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(fakeFlowProjectsHTML("config-user@example.com")))
	}))

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	cfgPath := filepath.Join(dir, "difflo.json")
	cfgRaw, err := json.Marshal(map[string]any{
		"data_dir": dataDir,
		"providers": map[string]any{
			"flow": map[string]any{
				"endpoint": "https://unused.example.com",
				"accounts": []map[string]any{
					{
						"id":       "flow-cfg-1",
						"enabled":  true,
						"base_url": srv.URL,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgRaw, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	var stdout, stderr bytes.Buffer
	code := run(
		context.Background(),
		[]string{"auth", "flow-login", "--stdin", "--account", "flow-cfg-1", "--config", cfgPath},
		strings.NewReader("__Secure-OSID=cfg-osid-1; SID=cfg-sid-1"),
		&stdout,
		&stderr,
		serveHooks{flowHTTPClient: httpClient},
	)
	if code != 0 {
		t.Fatalf("flow-login with config failed: code=%d stderr=%s", code, stderr.String())
	}
	var out flowLoginOutput
	if err := json.Unmarshal(stdout.Bytes(), &out); err != nil {
		t.Fatalf("decode output: %v", err)
	}
	if out.Email != "config-user@example.com" || out.AccountID != "flow-cfg-1" || out.VaultKey != "flow/session/config-user@example.com" {
		t.Fatalf("unexpected output: %+v", out)
	}
}
