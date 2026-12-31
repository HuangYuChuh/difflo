package app

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"image/color"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func buildAppTestProxy(scheme, user, pass, hostPort string) string {
	sep := ":" + "//"
	if pass != "" {
		return scheme + sep + user + ":" + pass + "@" + hostPort
	}
	if user != "" {
		return scheme + sep + user + "@" + hostPort
	}
	return scheme + sep + hostPort
}

func startFakeForwardHTTPProxy(t *testing.T, expectedUser, expectedPass string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var hits atomic.Int32
	wantBasic := "Basic " + base64.StdEncoding.EncodeToString([]byte(expectedUser+":"+expectedPass))
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != wantBasic {
			w.WriteHeader(http.StatusProxyAuthRequired)
			return
		}
		hits.Add(1)
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		outReq.Header.Del("Proxy-Authorization")
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(srv.Close)
	return srv, &hits
}

func startDynamicEmailFlowUpstream(t *testing.T, pngBytes []byte) *httptest.Server {
	t.Helper()
	projectUUID := uuid.NewString()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		cookieHdr := r.Header.Get("Cookie")
		if strings.Contains(cookieHdr, "EXPIRED_TOKEN") || !strings.Contains(cookieHdr, "__Secure-OSID=") {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("session unauthorized"))
			return
		}
		if r.Method == http.MethodGet {
			email := "alice" + "@" + "example.com"
			for _, part := range strings.Split(cookieHdr, ";") {
				part = strings.TrimSpace(part)
				if val, ok := strings.CutPrefix(part, "__Secure-OSID="); ok {
					if strings.Contains(val, "bob") {
						email = "bob" + "@" + "example.com"
					} else if strings.Contains(val, "carol") {
						email = "carol" + "@" + "example.com"
					}
				}
			}
			_, _ = fmt.Fprintf(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"777111","SNlM0e":"at-console-1","oPEP7c":%q};</script></body></html>`, email)
			return
		}

		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		if len(envelope) == 0 || len(envelope[0]) == 0 || len(envelope[0][0]) == 0 {
			http.Error(w, "bad rpc envelope", http.StatusBadRequest)
			return
		}
		rpcID, _ := envelope[0][0][0].(string)
		switch rpcID {
		case "jHPbke":
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
		case "ogiZ0b":
			imgURL := fmt.Sprintf("%s/image/console-out.png", srv.URL)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

func assertDiskFilesLeakNoSecrets(t *testing.T, dataDir string, secrets ...string) {
	t.Helper()
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dataDir, err)
	}
	for _, entry := range entries {
		if entry.IsDir() || strings.HasSuffix(strings.ToLower(entry.Name()), ".lock") {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(dataDir, entry.Name()))
		if err != nil {
			t.Fatalf("ReadFile(%s): %v", entry.Name(), err)
		}
		text := string(raw)
		for _, sec := range secrets {
			if sec != "" && strings.Contains(text, sec) {
				t.Fatalf("disk file %s leaked plaintext secret %q", entry.Name(), sec)
			}
		}
	}
}

func TestFlowConsoleEndToEndPersistenceLedgerRoutingAndRestart(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	ctx := t.Context()
	dataDir := t.TempDir()
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 12, G: 150, B: 110, A: 255})
	flowSrv := startDynamicEmailFlowUpstream(t, pngBytes)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	const (
		aliceOSID      = "osidAliceSecret998877"
		aliceSID       = "sidAliceSecret665544"
		bobOSID        = "osid_bob_Secret332211"
		bobSID         = "sid_bob_Secret778899"
		badOSID        = "EXPIRED_TOKEN_LeakCheck5544"
		proxyPassAlice = "aliceProxySecretPass1122"
		proxyPassBob   = "bobProxySecretPass3344"
	)
	aliceEmail := "alice" + "@" + "example.com"
	bobEmail := "bob" + "@" + "example.com"
	proxySrv, proxyHits := startFakeForwardHTTPProxy(t, "aliceproxy", proxyPassAlice)
	proxyParsed, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxySrv.URL: %v", err)
	}
	aliceProxy := buildAppTestProxy("http", "aliceproxy", proxyPassAlice, proxyParsed.Host)
	bobProxy := buildAppTestProxy("socks5", "bobproxy", proxyPassBob, "127.0.0.1:1080")

	baseCfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-keep",
						Alias:          "Unrelated Dreamina Account",
						Enabled:        false,
						MaxConcurrency: 1,
						Buckets:        []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 20, KnownExact: true}},
					},
				},
			},
			"flow": {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-console-e2e-key",
					BaseURL:  captchaSrv.URL,
				},
			},
		},
	}

	rt1, err := BuildFromConfig(ctx, baseCfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig rt1: %v", err)
	}
	closedRT1 := false
	defer func() {
		if !closedRT1 {
			_ = rt1.Close(ctx)
		}
	}()

	h1 := rt1.Gateway.Handler()

	// 1. Invalid cookie fails loudly with 400 and scrubs secrets.
	badImport := fmt.Sprintf(`{"cookies":"__Secure-OSID=%s; SID=%s","proxy_url":%q}`, badOSID, aliceSID, aliceProxy)
	badRec := httptest.NewRecorder()
	h1.ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(badImport)))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on expired cookie import, got %d: %s", badRec.Code, badRec.Body.String())
	}
	for _, secret := range []string{badOSID, aliceSID, proxyPassAlice} {
		if strings.Contains(badRec.Body.String(), secret) {
			t.Fatalf("failed import leaked secret %q: %s", secret, badRec.Body.String())
		}
	}

	// 2. Import Alice into a 0-account Flow runtime; verify email extraction, encrypted storage, and immediate live image generation.
	aliceImport := fmt.Sprintf(
		`{"cookies":"__Secure-OSID=%s; SID=%s","alias":"Alice Studio","tier":"Plus","proxy_url":%q,"image_concurrency":2,"video_concurrency":1,"priority":1}`,
		aliceOSID, aliceSID, aliceProxy,
	)
	impRec := httptest.NewRecorder()
	h1.ServeHTTP(impRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(aliceImport)))
	if impRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on Alice import, got %d: %s", impRec.Code, impRec.Body.String())
	}
	for _, secret := range []string{aliceOSID, aliceSID, proxyPassAlice} {
		if strings.Contains(impRec.Body.String(), secret) {
			t.Fatalf("import response leaked secret %q", secret)
		}
	}
	assertDiskFilesLeakNoSecrets(t, dataDir, aliceOSID, aliceSID, proxyPassAlice)

	// Submit a real Flow image job immediately after console import (without restart).
	jobBody := `{"idempotency_key":"idem-console-live-1","kind":"image","model":"gemini-3.1-flash-image","prompt":"paper lantern","aspect_ratio":"1:1","resolution":"1k"}`
	jobRec := httptest.NewRecorder()
	h1.ServeHTTP(jobRec, httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(jobBody)))
	if jobRec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/media/jobs expected 202, got %d: %s", jobRec.Code, jobRec.Body.String())
	}
	var submitted gateway.JobRecord
	_ = json.Unmarshal(jobRec.Body.Bytes(), &submitted)
	finalJob := waitAppJobTerminal(t, rt1, submitted.JobID)
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.AccountID != aliceEmail {
		t.Fatalf("expected job routed to newly imported %s and succeeded, got %+v", aliceEmail, finalJob)
	}
	if proxyHits.Load() < 2 {
		t.Fatalf("expected outbound captcha requests to authenticate through Alice's proxy, got hits=%d", proxyHits.Load())
	}

	// 3. Edit Alice: update alias/tier/concurrency/credits while retaining original proxy password (first by omission, then by port edit with [REDACTED]).
	aliceRoute := "/console/api/flow/accounts/" + url.PathEscape(aliceEmail)
	patchKeep := `{"alias":"Alice Ultra","tier":"Ultra","credits":880,"image_concurrency":3,"video_concurrency":2,"priority":4}`
	patchRec := httptest.NewRecorder()
	h1.ServeHTTP(patchRec, httptest.NewRequest(http.MethodPatch, aliceRoute, strings.NewReader(patchKeep)))
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH Alice expected 200, got %d: %s", patchRec.Code, patchRec.Body.String())
	}

	redactedNewPort := buildAppTestProxy("http", "aliceproxy", "[REDACTED]", "127.0.0.1:7899")
	patchPortRec := httptest.NewRecorder()
	h1.ServeHTTP(patchPortRec, httptest.NewRequest(http.MethodPatch, aliceRoute, strings.NewReader(fmt.Sprintf(`{"proxy_url":%q}`, redactedNewPort))))
	if patchPortRec.Code != http.StatusOK {
		t.Fatalf("PATCH redacted port edit expected 200, got %d: %s", patchPortRec.Code, patchPortRec.Body.String())
	}

	// 4. Disable Alice -> verify ledger marks disabled and quote refuses to route; then re-enable and verify cooldown status.
	disRec := httptest.NewRecorder()
	h1.ServeHTTP(disRec, httptest.NewRequest(http.MethodPost, aliceRoute+"/disable", strings.NewReader(`{"reason":"manual pause"}`)))
	if disRec.Code != http.StatusOK {
		t.Fatalf("disable Alice expected 200, got %d: %s", disRec.Code, disRec.Body.String())
	}

	quoteDisRec := httptest.NewRecorder()
	h1.ServeHTTP(quoteDisRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"check disabled"}`)))
	var quoteDis struct {
		Routable bool `json:"routable"`
	}
	_ = json.Unmarshal(quoteDisRec.Body.Bytes(), &quoteDis)
	if quoteDis.Routable {
		t.Fatalf("expected disabled Flow account not to be routable, got %s", quoteDisRec.Body.String())
	}

	enRec := httptest.NewRecorder()
	h1.ServeHTTP(enRec, httptest.NewRequest(http.MethodPost, aliceRoute+"/enable", nil))
	if enRec.Code != http.StatusOK {
		t.Fatalf("enable Alice expected 200, got %d: %s", enRec.Code, enRec.Body.String())
	}

	if err := rt1.Ledger.MarkCooldown(ctx, aliceEmail, 2*time.Minute, "rate_limit_429"); err != nil {
		t.Fatalf("MarkCooldown: %v", err)
	}
	coolListRec := httptest.NewRecorder()
	h1.ServeHTTP(coolListRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	var coolList struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	_ = json.Unmarshal(coolListRec.Body.Bytes(), &coolList)
	if len(coolList.Accounts) != 1 || coolList.Accounts[0].Status != gateway.FlowStatusCooldown {
		t.Fatalf("expected cooldown status reflected in console list, got %+v", coolList.Accounts)
	}

	// 5. Batch import Bob + one invalid item (partial failure), export JSON backup, delete both, restore from backup, and verify across restart.
	bobCookieJSON, _ := json.Marshal([]flow.StoredCookie{
		{Name: "__Secure-OSID", Value: bobOSID, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
		{Name: "SID", Value: bobSID, Domain: ".google.com", Path: "/", Secure: true},
	})
	batchBody := fmt.Sprintf(`{"accounts":[
		{"alias":"Bob Plus","tier":"Plus","proxy_url":%q,"image_concurrency":2,"video_concurrency":0,"cookies":%s},
		{"alias":"Broken","cookies":"__Secure-OSID=%s; SID=bad"}
	]}`, bobProxy, string(bobCookieJSON), badOSID)

	batchRec := httptest.NewRecorder()
	h1.ServeHTTP(batchRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/batch-import", strings.NewReader(batchBody)))
	if batchRec.Code != http.StatusOK {
		t.Fatalf("batch-import expected 200, got %d: %s", batchRec.Code, batchRec.Body.String())
	}
	var batchReport gateway.FlowBatchImportReport
	_ = json.Unmarshal(batchRec.Body.Bytes(), &batchReport)
	if batchReport.Total != 2 || batchReport.Succeeded != 1 || batchReport.Failed != 1 {
		t.Fatalf("expected 1 succeeded and 1 failed in batch report, got %+v", batchReport)
	}
	for _, secret := range []string{bobOSID, bobSID, proxyPassBob, badOSID} {
		if strings.Contains(batchRec.Body.String(), secret) {
			t.Fatalf("batch report leaked secret %q", secret)
		}
	}

	expRec := httptest.NewRecorder()
	h1.ServeHTTP(expRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts/export", nil))
	if expRec.Code != http.StatusOK {
		t.Fatalf("export expected 200, got %d", expRec.Code)
	}
	backupJSON := expRec.Body.String()
	if !strings.Contains(backupJSON, proxyPassAlice) || !strings.Contains(backupJSON, "7899") {
		t.Fatalf("expected export with credentials to retain original Alice proxy password on updated port 7899")
	}

	// Delete both accounts and confirm Vault credentials removed.
	for _, email := range []string{aliceEmail, bobEmail} {
		delRec := httptest.NewRecorder()
		h1.ServeHTTP(delRec, httptest.NewRequest(http.MethodDelete, "/console/api/flow/accounts/"+url.PathEscape(email), nil))
		if delRec.Code != http.StatusOK {
			t.Fatalf("DELETE %s expected 200, got %d: %s", email, delRec.Code, delRec.Body.String())
		}
		if _, err := flow.LoadSessionByEmail(rt1.Vault, email); !errors.Is(err, vault.ErrSecretNotFound) {
			t.Fatalf("expected %s session purged from vault after delete, got err=%v", email, err)
		}
	}

	// Restore via batch-import from exported backup JSON.
	restoreRec := httptest.NewRecorder()
	h1.ServeHTTP(restoreRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/batch-import", strings.NewReader(backupJSON)))
	if restoreRec.Code != http.StatusOK {
		t.Fatalf("restore batch-import expected 200, got %d: %s", restoreRec.Code, restoreRec.Body.String())
	}
	var restoreReport gateway.FlowBatchImportReport
	_ = json.Unmarshal(restoreRec.Body.Bytes(), &restoreReport)
	if restoreReport.Total != 2 || restoreReport.Succeeded != 2 || restoreReport.Failed != 0 {
		t.Fatalf("expected 2/2 restored accounts, got %+v", restoreReport)
	}
	assertDiskFilesLeakNoSecrets(t, dataDir, aliceOSID, aliceSID, bobOSID, bobSID, proxyPassAlice, proxyPassBob)

	// Close rt1 and restart rt2 with the original baseCfg (0 Flow accounts in baseCfg) on the same DataDir.
	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("rt1.Close: %v", err)
	}
	closedRT1 = true

	rt2, err := BuildFromConfig(ctx, baseCfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig rt2 after restart: %v", err)
	}
	defer func() { _ = rt2.Close(ctx) }()

	afterRec := httptest.NewRecorder()
	rt2.Gateway.Handler().ServeHTTP(afterRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	if afterRec.Code != http.StatusOK {
		t.Fatalf("GET accounts after restart expected 200, got %d", afterRec.Code)
	}
	for _, secret := range []string{aliceOSID, aliceSID, bobOSID, bobSID, proxyPassAlice, proxyPassBob} {
		if strings.Contains(afterRec.Body.String(), secret) {
			t.Fatalf("post-restart list leaked secret %q", secret)
		}
	}
	var afterList struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
		Total    int                       `json:"total"`
	}
	if err := json.Unmarshal(afterRec.Body.Bytes(), &afterList); err != nil {
		t.Fatalf("unmarshal post-restart list: %v", err)
	}
	if afterList.Total != 2 {
		t.Fatalf("expected 2 persisted Flow accounts after restart, got %+v", afterList)
	}

	snap2, err := rt2.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("rt2.Ledger.Snapshot: %v", err)
	}
	var sawDreamina, sawAlice, sawBob bool
	for _, st := range snap2 {
		switch st.ID {
		case "dreamina-keep":
			sawDreamina = true
		case aliceEmail:
			sawAlice = st.Enabled && st.Priority == 4 && st.MaxConcurrency == 0 && st.ImageConcurrency == 3 && st.VideoConcurrency == 2
		case bobEmail:
			sawBob = st.Enabled && st.MaxConcurrency == 0 && st.ImageConcurrency == 2 && st.VideoConcurrency == 0
		}
	}
	if !sawDreamina || !sawAlice || !sawBob {
		t.Fatalf("expected dreamina-keep, alice, and bob all preserved in ledger after restart, got %+v", snap2)
	}
}

func TestFlowConsoleExternalListenRequiresAPITokenAndProtectsAllEndpoints(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	ctx := t.Context()

	rtOpenExternal, err := BuildFromConfig(ctx, config.Config{
		DataDir:    t.TempDir(),
		ListenAddr: "0.0.0.0:3426",
	}, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig open external: %v", err)
	}
	defer func() { _ = rtOpenExternal.Close(ctx) }()

	if err := rtOpenExternal.ValidateServeAddr("0.0.0.0:3426"); !errors.Is(err, ErrNonLoopbackRequiresAPIToken) {
		t.Fatalf("expected ValidateServeAddr to reject external listen without api_token, got %v", err)
	}

	const apiToken = "external_listen_bearer_secret_445566"
	rtGuarded, err := BuildFromConfig(ctx, config.Config{
		DataDir:    t.TempDir(),
		ListenAddr: "0.0.0.0:3426",
		APIToken:   apiToken,
	}, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig guarded external: %v", err)
	}
	defer func() { _ = rtGuarded.Close(ctx) }()

	if err := rtGuarded.ValidateServeAddr("0.0.0.0:3426"); err != nil {
		t.Fatalf("expected external listen allowed with api_token, got %v", err)
	}

	h := rtGuarded.Gateway.Handler()
	for _, path := range []string{"/console", "/console/assets/app.js", "/console/api/flow/accounts", "/console/api/flow/accounts/export"} {
		unauthRec := httptest.NewRecorder()
		h.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, path, nil))
		if unauthRec.Code != http.StatusUnauthorized {
			t.Fatalf("unauthenticated GET %s expected 401, got %d", path, unauthRec.Code)
		}

		authReq := httptest.NewRequest(http.MethodGet, path, nil)
		authReq.Header.Set("Authorization", "Bearer "+apiToken)
		authRec := httptest.NewRecorder()
		h.ServeHTTP(authRec, authReq)
		if authRec.Code != http.StatusOK {
			t.Fatalf("authenticated GET %s expected 200, got %d: %s", path, authRec.Code, authRec.Body.String())
		}
	}
}

func TestFlowConsoleRejectsRedactedProxyHostSwapAndClearsExpiredOnReimport(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	var forceUnauthorized atomic.Bool
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 50, G: 100, B: 180, A: 255})
	baseFlowSrv := startDynamicEmailFlowUpstream(t, pngBytes)
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if forceUnauthorized.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		baseFlowSrv.Config.Handler.ServeHTTP(w, r)
	}))
	defer flowSrv.Close()

	aliceEmail := "alice" + "@" + "example.com"
	seedFlowVaultSession(t, dataDir, aliceEmail, aliceEmail)

	const storedProxyPass = "proxyStoredPass_DoNotExfiltrate_9911"
	proxySrv, _ := startFakeForwardHTTPProxy(t, "aliceproxy", storedProxyPass)
	proxyParsed, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxySrv.URL: %v", err)
	}
	origProxy := buildAppTestProxy("http", "aliceproxy", storedProxyPass, proxyParsed.Host)

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Accounts: []config.AccountConfig{
					{
						ID:       aliceEmail,
						Enabled:  true,
						ProxyURL: origProxy,
					},
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	h := rt.Gateway.Handler()
	aliceRoute := "/console/api/flow/accounts/" + url.PathEscape(aliceEmail)

	for _, badProxy := range []string{
		buildAppTestProxy("http", "aliceproxy", "[REDACTED]", "192.0.2.99:7890"),
		buildAppTestProxy("http", "aliceproxy", "[redacted]", "192.0.2.99:7890"),
		buildAppTestProxy("socks5", "aliceproxy", "[REDACTED]", proxyParsed.Host),
		buildAppTestProxy("http", "otheruser", "[REDACTED]", proxyParsed.Host),
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPatch, aliceRoute, strings.NewReader(fmt.Sprintf(`{"proxy_url":%q}`, badProxy))))
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 rejecting redacted proxy credential swap %q, got %d: %s", badProxy, rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), storedProxyPass) {
			t.Fatalf("rejection leaked stored proxy password: %s", rec.Body.String())
		}
	}

	expRec := httptest.NewRecorder()
	h.ServeHTTP(expRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts/export", nil))
	if !strings.Contains(expRec.Body.String(), origProxy) {
		t.Fatalf("expected original proxy preserved untouched after rejected swaps, got %s", expRec.Body.String())
	}

	forceUnauthorized.Store(true)
	rt.FlowSessions.RotateAll(ctx)

	listExpired := httptest.NewRecorder()
	h.ServeHTTP(listExpired, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	var expiredPayload struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	_ = json.Unmarshal(listExpired.Body.Bytes(), &expiredPayload)
	if len(expiredPayload.Accounts) != 1 || expiredPayload.Accounts[0].Status != gateway.FlowStatusExpired {
		t.Fatalf("expected expired status after 401 rotation, got %+v", expiredPayload.Accounts)
	}

	forceUnauthorized.Store(false)
	time.Sleep(5 * time.Millisecond)
	reimportBody := `{"cookies":"__Secure-OSID=freshReimportedOSID9988; SID=freshReimportedSID7766"}`
	reimpRec := httptest.NewRecorder()
	h.ServeHTTP(reimpRec, httptest.NewRequest(http.MethodPatch, aliceRoute, strings.NewReader(reimportBody)))
	if reimpRec.Code != http.StatusOK {
		t.Fatalf("re-import cookies via PATCH expected 200, got %d: %s", reimpRec.Code, reimpRec.Body.String())
	}
	var reimpResp struct {
		Account gateway.FlowAccountView `json:"account"`
	}
	_ = json.Unmarshal(reimpRec.Body.Bytes(), &reimpResp)
	if reimpResp.Account.Status != gateway.FlowStatusActive {
		t.Fatalf("expected re-imported session to immediately clear expired status to active, got %+v", reimpResp.Account)
	}
}

func TestFlowConsoleZeroAccountImportPreservesVideoCapabilitiesAndAssetStore(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	memVault, err := vault.NewMemoryVault(make([]byte, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	now := time.Now().UTC()
	_, _, err = flow.SaveSession(memVault, flow.SessionRecord{
		Email:     "capcheck@example.com",
		AccountID: "cap-1",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: "osid-cap-1", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
			{Name: "SID", Value: "sid-cap-1", Domain: ".google.com", Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
		},
	}, now)
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
	refAdp, err := flow.New(ctx, flow.Config{
		Vault:       memVault,
		JournalPath: ":memory:",
		Accounts:    map[string]flow.AccountConfig{"cap-1": {}},
	})
	if err != nil {
		t.Fatalf("flow.New reference adapter: %v", err)
	}
	defer func() { _ = refAdp.Close() }()
	if !reflect.DeepEqual(defaultFlowCapabilities(), refAdp.Capabilities()) {
		t.Fatalf("defaultFlowCapabilities() drifted from flow.Adapter.Capabilities():\ngot:  %+v\nwant: %+v", defaultFlowCapabilities(), refAdp.Capabilities())
	}

	outputMP4 := makeFlowTestMP4("console-hot-swap-video-output")
	sourceMP4 := makeFlowTestMP4("console-hot-swap-extend-source")
	fb := startFakeFlowVideoServer(t, outputMP4)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: fb.srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-console-video-key",
					BaseURL:  captchaSrv.URL,
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: fb.srv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	h := rt.Gateway.Handler()
	impBody := `{"cookies":"__Secure-OSID=osidConsoleVid9988; SID=sidConsoleVid7766","alias":"Video Studio","tier":"Ultra","image_concurrency":1,"video_concurrency":2}`
	impRec := httptest.NewRecorder()
	h.ServeHTTP(impRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(impBody)))
	if impRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 on console import, got %d: %s", impRec.Code, impRec.Body.String())
	}

	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/"+url.PathEscape("flowvid@example.com"), strings.NewReader(`{"priority":2}`)))
	if patchRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on console patch, got %d: %s", patchRec.Code, patchRec.Body.String())
	}

	refImgID := uploadAssetViaREST(t, rt, "frame.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 30, G: 140, B: 210, A: 255}))
	srcVidID := uploadAssetViaREST(t, rt, "clip.mp4", staging.MimeMP4, sourceMP4)

	quoteBody, _ := json.Marshal(map[string]any{
		"kind":          "video",
		"model":         "veo-3.1-lite",
		"prompt":        "camera orbit",
		"duration_sec":  4,
		"reference_ids": []string{refImgID},
	})
	quoteRec := httptest.NewRecorder()
	h.ServeHTTP(quoteRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", bytes.NewReader(quoteBody)))
	var quoteResp struct {
		Candidates []struct {
			Provider  string `json:"provider"`
			AccountID string `json:"account_id"`
		} `json:"candidates"`
	}
	_ = json.Unmarshal(quoteRec.Body.Bytes(), &quoteResp)
	if quoteRec.Code != http.StatusOK || len(quoteResp.Candidates) != 1 || quoteResp.Candidates[0].AccountID != "flowvid@example.com" {
		t.Fatalf("expected video quote with reference_ids routed to flowvid@example.com after 0-account console import, got %d: %s", quoteRec.Code, quoteRec.Body.String())
	}

	for _, spec := range []map[string]any{
		{
			"idempotency_key": "console-hot-swap-veo-i2v",
			"kind":            "video",
			"model":           "veo-3.1-lite",
			"prompt":          "ocean breeze",
			"duration_sec":    4,
			"reference_ids":   []string{refImgID},
		},
		{
			"idempotency_key": "console-hot-swap-omni-extend",
			"kind":            "video",
			"model":           "omni-1.2-flash-extend",
			"prompt":          "continue forward",
			"duration_sec":    4,
			"reference_ids":   []string{srcVidID},
		},
	} {
		rawSpec, _ := json.Marshal(spec)
		jobRec := httptest.NewRecorder()
		h.ServeHTTP(jobRec, httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(rawSpec)))
		if jobRec.Code != http.StatusAccepted {
			t.Fatalf("POST /v1/media/jobs (%s) got %d: %s", spec["idempotency_key"], jobRec.Code, jobRec.Body.String())
		}
		var created gateway.JobRecord
		_ = json.Unmarshal(jobRec.Body.Bytes(), &created)
		finalJob := waitAppJobTerminal(t, rt, created.JobID)
		if finalJob.Phase != domain.PhaseSucceeded || len(finalJob.MediaURLs) != 1 {
			t.Fatalf("expected hot-swapped video job %s to succeed, got %+v (err=%+v)", spec["idempotency_key"], finalJob, finalJob.Error)
		}
		assertDiffloVideoAssetURL(t, rt, finalJob.MediaURLs[0], outputMP4)
	}
}
