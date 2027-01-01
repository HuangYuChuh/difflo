package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image/color"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type controllableFakeCaptchaServer struct {
	srv        *httptest.Server
	secretKey  string
	mu         sync.Mutex
	mode       string
	createHits atomic.Int32
	resultHits atomic.Int32
	taskSeq    atomic.Int32
}

func startControllableFakeCaptchaServer(t *testing.T, initialMode, secretKey string) *controllableFakeCaptchaServer {
	t.Helper()
	c := &controllableFakeCaptchaServer{
		secretKey: secretKey,
		mode:      initialMode,
	}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		c.mu.Lock()
		mode := c.mode
		c.mu.Unlock()

		switch r.URL.Path {
		case "/createTask":
			c.createHits.Add(1)
			switch mode {
			case "http_404":
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprintf(w, `{"error":"route missing for clientKey=%s"}`, c.secretKey)
			case "zero_balance":
				_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"zero balance on key %s"}`, c.secretKey)
			default:
				id := c.taskSeq.Add(1)
				_, _ = fmt.Fprintf(w, `{"errorId":0,"taskId":"cap-task-%d"}`, id)
			}
		case "/getTaskResult":
			c.resultHits.Add(1)
			id := c.taskSeq.Load()
			_, _ = fmt.Fprintf(w, `{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"solved-recaptcha-token-%d","userAgent":"FakeChrome/136"}}`, id)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(c.srv.Close)
	return c
}

func (c *controllableFakeCaptchaServer) SetMode(mode string) {
	c.mu.Lock()
	c.mode = mode
	c.mu.Unlock()
}

func fetchGatewayCaptchaPoolStatus(t *testing.T, h http.Handler, bearerToken string) (gateway.FlowCaptchaPoolStatusView, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/console/api/flow/captcha-status", nil)
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/captcha-status got %d: %s", rec.Code, rec.Body.String())
	}
	raw := rec.Body.String()
	var view gateway.FlowCaptchaPoolStatusView
	if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
		t.Fatalf("decode captcha-status JSON: %v (%s)", err, raw)
	}
	return view, raw
}

func submitGatewayImageJobAndWait(t *testing.T, rt *Runtime, bearerToken, idemKey, prompt string) (*gateway.JobRecord, string) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"idempotency_key": idemKey,
		"kind":            "image",
		"model":           "gemini-3.1-flash-image",
		"prompt":          prompt,
		"aspect_ratio":    "1:1",
		"resolution":      "1k",
	})
	if err != nil {
		t.Fatalf("marshal job payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	if bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/media/jobs (%s) got %d: %s", idemKey, rec.Code, rec.Body.String())
	}
	var created gateway.JobRecord
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created job: %v", err)
	}

	waitAppJobTerminal(t, rt, created.JobID)

	getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
	if bearerToken != "" {
		getReq.Header.Set("Authorization", "Bearer "+bearerToken)
	}
	getRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("GET /v1/media/jobs/%s got %d: %s", created.JobID, getRec.Code, getRec.Body.String())
	}
	var fetched gateway.JobRecord
	if err := json.Unmarshal(getRec.Body.Bytes(), &fetched); err != nil {
		t.Fatalf("decode terminal job: %v", err)
	}
	return &fetched, getRec.Body.String()
}

func TestFlowCaptchaPoolFailoverStatusRedactionAndDualOutageZeroPenaltyE2E(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	ctx := t.Context()
	dataDir := t.TempDir()

	const (
		apiToken      = "gw-captcha-pool-e2e-token-54"
		accountID     = "flow-pool-acc-1"
		accountEmail  = "pool1@example.com"
		primaryAPIKey = "yc-primary-secret-key-541122"
		backupAPIKey  = "twocap-backup-vault-secret-543344"
		backupVKey    = "flow/captcha/backup_2captcha_key"
	)
	cookieSecretOSID := "osid-test-" + accountID + "-12345"
	cookieSecretSID := "sid-test-" + accountID + "-67890"

	seedFlowVaultSession(t, dataDir, accountID, accountEmail)
	seedVaultSecret(t, dataDir, backupVKey, backupAPIKey)

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 32, G: 168, B: 120, A: 255})
	flowSrv, _, imageCalls := startFakeFlowServer(t, pngBytes)
	primaryCap := startControllableFakeCaptchaServer(t, "http_404", primaryAPIKey)
	backupCap := startControllableFakeCaptchaServer(t, "ok", backupAPIKey)

	prio0, prio1 := 0, 1
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		APIToken:   apiToken,
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:        flowSrv.URL,
				CaptchaStrategy: config.CaptchaStrategyFailover,
				CaptchaPool: []config.CaptchaConfig{
					{
						Name:     "yes-primary",
						Provider: "yescaptcha",
						BaseURL:  primaryCap.srv.URL,
						APIKey:   primaryAPIKey,
						Priority: &prio0,
					},
					{
						Name:     "2cap-backup",
						Provider: "2captcha",
						BaseURL:  backupCap.srv.URL,
						VaultKey: backupVKey,
						Priority: &prio1,
					},
				},
				Accounts: []config.AccountConfig{
					{
						ID:               accountID,
						Tier:             "Ult",
						Enabled:          true,
						MaxConcurrency:   2,
						ImageConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 300, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()
	if rt.LedgerBackend != LedgerBackendSQLite {
		t.Fatalf("expected sqlite ledger backend, got %q", rt.LedgerBackend)
	}

	h := rt.Gateway.Handler()

	// Unauthenticated request to /console/api/flow/captcha-status must return 401.
	unauthRec := httptest.NewRecorder()
	h.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/captcha-status", nil))
	if unauthRec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got %d", unauthRec.Code)
	}

	// 1. Failover in a single image request: primary returns HTTP 404 carrying primaryAPIKey,
	// same request transparently fails over to backup and succeeds.
	job1, rawJob1 := submitGatewayImageJobAndWait(t, rt, apiToken, "idem-pool-failover-1", "lantern over misty river")
	if job1.Phase != domain.PhaseSucceeded || len(job1.MediaURLs) != 1 {
		t.Fatalf("expected failover image job to succeed, got %+v (%s)", job1, rawJob1)
	}
	if primaryCap.createHits.Load() != 1 || backupCap.createHits.Load() != 1 {
		t.Fatalf("expected primary=1 hit and backup=1 hit in single failover request, got primary=%d backup=%d",
			primaryCap.createHits.Load(), backupCap.createHits.Load())
	}
	if imageCalls.Load() != 1 {
		t.Fatalf("expected 1 upstream Flow image generation call, got %d", imageCalls.Load())
	}

	assetReq := httptest.NewRequest(http.MethodGet, job1.MediaURLs[0], nil)
	assetReq.Header.Set("Authorization", "Bearer "+apiToken)
	assetRec := httptest.NewRecorder()
	h.ServeHTTP(assetRec, assetReq)
	if assetRec.Code != http.StatusOK || !bytes.Equal(assetRec.Body.Bytes(), pngBytes) {
		t.Fatalf("persisted asset mismatch: status=%d len=%d want=%d", assetRec.Code, assetRec.Body.Len(), len(pngBytes))
	}

	// 2. Query GET /console/api/flow/captcha-status: strategy=failover, primary=cooldown (strictly redacted), backup=active.
	status1, rawStatus1 := fetchGatewayCaptchaPoolStatus(t, h, apiToken)
	for _, secret := range []string{primaryAPIKey, backupAPIKey, cookieSecretOSID, cookieSecretSID} {
		if strings.Contains(rawStatus1, secret) {
			t.Fatalf("captcha-status response leaked plaintext secret %q: %s", secret, rawStatus1)
		}
	}
	if status1.Strategy != "failover" || len(status1.Providers) != 2 {
		t.Fatalf("unexpected captcha-status view: %+v", status1)
	}
	if status1.Providers[0].ID != "yes-primary" ||
		status1.Providers[0].Status != "cooldown" ||
		status1.Providers[0].CooldownRemainingS <= 0 ||
		status1.Providers[0].ConsecutiveFailures != 1 ||
		status1.Providers[0].CooldownReason == "" {
		t.Fatalf("expected primary provider in redacted cooldown with remaining_seconds > 0, got %+v", status1.Providers[0])
	}
	if status1.Providers[1].ID != "2cap-backup" ||
		status1.Providers[1].Status != "active" ||
		status1.Providers[1].CooldownRemainingS != 0 ||
		status1.Providers[1].ConsecutiveFailures != 0 {
		t.Fatalf("expected backup provider active, got %+v", status1.Providers[1])
	}

	// 3. Simultaneous outage across both captcha providers (primary HTTP 404 / in cooldown + backup ERROR_ZERO_BALANCE):
	// also test a fresh dual-failure request on backup while primary is in cooldown, AND a fresh runtime where both actively fail in one request.
	backupCap.SetMode("zero_balance")
	job2, rawJob2 := submitGatewayImageJobAndWait(t, rt, apiToken, "idem-pool-dual-outage-1", "stormy cliff")
	for _, secret := range []string{primaryAPIKey, backupAPIKey, cookieSecretOSID, cookieSecretSID} {
		if strings.Contains(rawJob2, secret) {
			t.Fatalf("failed job response leaked secret %q: %s", secret, rawJob2)
		}
	}
	if job2.Phase != domain.PhaseFailed || job2.Error == nil || job2.Error.Code != "flow_captcha_provider_failed" {
		t.Fatalf("expected external infra error flow_captcha_provider_failed, got %+v", job2)
	}

	status2, rawStatus2 := fetchGatewayCaptchaPoolStatus(t, h, apiToken)
	for _, secret := range []string{primaryAPIKey, backupAPIKey, cookieSecretOSID, cookieSecretSID} {
		if strings.Contains(rawStatus2, secret) {
			t.Fatalf("dual-outage captcha-status leaked secret %q: %s", secret, rawStatus2)
		}
	}
	if status2.Providers[0].Status != "cooldown" || status2.Providers[1].Status != "cooldown" {
		t.Fatalf("expected both providers in cooldown after dual outage, got %+v", status2.Providers)
	}

	// Verify in a fresh runtime where BOTH providers start active and fail in the same request (HTTP 404 + ERROR_ZERO_BALANCE).
	dataDirDual := t.TempDir()
	seedFlowVaultSession(t, dataDirDual, accountID, accountEmail)
	seedVaultSecret(t, dataDirDual, backupVKey, backupAPIKey)
	dualCfg := cfg
	dualCfg.DataDir = dataDirDual
	rtDual, err := BuildFromConfig(ctx, dualCfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig rtDual: %v", err)
	}
	defer func() { _ = rtDual.Close(ctx) }()

	pHitsBefore := primaryCap.createHits.Load()
	bHitsBefore := backupCap.createHits.Load()
	jobDual, rawJobDual := submitGatewayImageJobAndWait(t, rtDual, apiToken, "idem-pool-dual-same-req", "desert mirage")
	for _, secret := range []string{primaryAPIKey, backupAPIKey, cookieSecretOSID, cookieSecretSID} {
		if strings.Contains(rawJobDual, secret) {
			t.Fatalf("same-request dual outage leaked secret %q: %s", secret, rawJobDual)
		}
	}
	if primaryCap.createHits.Load() != pHitsBefore+1 || backupCap.createHits.Load() != bHitsBefore+1 {
		t.Fatalf("expected both primary and backup attempted once in same request, got delta primary=%d backup=%d",
			primaryCap.createHits.Load()-pHitsBefore, backupCap.createHits.Load()-bHitsBefore)
	}
	if jobDual.Phase != domain.PhaseFailed || jobDual.Error == nil || jobDual.Error.Code != "flow_captcha_provider_failed" {
		t.Fatalf("expected flow_captcha_provider_failed on dual same-request outage, got %+v", jobDual)
	}

	for label, checkRT := range map[string]*Runtime{"rt1": rt, "rtDual": rtDual} {
		snaps, snapErr := checkRT.Ledger.Snapshot(ctx)
		if snapErr != nil {
			t.Fatalf("%s Ledger.Snapshot: %v", label, snapErr)
		}
		if len(snaps) != 1 {
			t.Fatalf("%s expected 1 account in SQLite ledger, got %d", label, len(snaps))
		}
		acc := snaps[0]
		if !acc.Enabled || acc.ConsecutiveFailures != 0 || acc.Health.CooldownUntil != nil || acc.Health.RequiresProbe {
			t.Fatalf("%s expected zero Flow account penalty in SQLite ledger, got %+v", label, acc)
		}
	}
}

func TestFlowCaptchaPoolZeroAccountHotReloadStatusPrecedenceE2E(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	ctx := t.Context()
	dataDir := t.TempDir()

	const (
		apiToken      = "gw-hotreload-captcha-token-54"
		primaryAPIKey = "yc-hotreload-primary-secret-7788"
		backupAPIKey  = "twocap-hotreload-backup-secret-9900"
	)

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 70, G: 130, B: 210, A: 255})
	flowSrv := startDynamicEmailFlowUpstream(t, pngBytes)
	primaryCap := startControllableFakeCaptchaServer(t, "http_404", primaryAPIKey)
	backupCap := startControllableFakeCaptchaServer(t, "ok", backupAPIKey)

	prio0, prio1 := 0, 1
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		APIToken:   apiToken,
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:        flowSrv.URL,
				CaptchaStrategy: config.CaptchaStrategyFailover,
				CaptchaPool: []config.CaptchaConfig{
					{
						Name:     "yes-primary",
						Provider: "yescaptcha",
						BaseURL:  primaryCap.srv.URL,
						APIKey:   primaryAPIKey,
						Priority: &prio0,
					},
					{
						Name:     "2cap-backup",
						Provider: "2captcha",
						BaseURL:  backupCap.srv.URL,
						APIKey:   backupAPIKey,
						Priority: &prio1,
					},
				},
			},
		},
	}

	// Start with ZERO Flow accounts (creates static fallback statusPool + empty dynFlow).
	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig (0 accounts): %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	h := rt.Gateway.Handler()

	// Before adding any Flow account, static fallback pool reports both configured providers active.
	initialStatus, _ := fetchGatewayCaptchaPoolStatus(t, h, apiToken)
	if initialStatus.Strategy != "failover" || len(initialStatus.Providers) != 2 {
		t.Fatalf("unexpected initial status with 0 Flow accounts: %+v", initialStatus)
	}
	if initialStatus.Providers[0].Status != "active" || initialStatus.Providers[1].Status != "active" {
		t.Fatalf("expected both providers active before any traffic, got %+v", initialStatus.Providers)
	}

	// Dynamically import a Flow account via Web Console API, triggering dynFlow hot-reload.
	importReq := httptest.NewRequest(
		http.MethodPost,
		"/console/api/flow/accounts",
		strings.NewReader(`{"cookies":"__Secure-OSID=osidAliceHotReload54; SID=sidAliceHotReload54","alias":"HotReload Studio","tier":"Ult","image_concurrency":2}`),
	)
	importReq.Header.Set("Authorization", "Bearer "+apiToken)
	importReq.Header.Set("Content-Type", "application/json")
	importRec := httptest.NewRecorder()
	h.ServeHTTP(importRec, importReq)
	if importRec.Code != http.StatusCreated {
		t.Fatalf("POST /console/api/flow/accounts expected 201, got %d: %s", importRec.Code, importRec.Body.String())
	}

	// Trigger an image generation through the hot-reloaded dynFlow adapter:
	// primary returns HTTP 404 (putting active dynFlow's primary slot into cooldown), backup succeeds.
	job, rawJob := submitGatewayImageJobAndWait(t, rt, apiToken, "idem-hotreload-failover-1", "origami crane")
	if job.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected hot-reloaded failover job to succeed, got %+v (%s)", job, rawJob)
	}

	// flowCaptchaStatusService MUST read live status from active dynFlow (primary=cooldown), NOT the zombie startup fallback pool!
	liveStatus, rawLive := fetchGatewayCaptchaPoolStatus(t, h, apiToken)
	for _, secret := range []string{primaryAPIKey, backupAPIKey, "osidAliceHotReload54", "sidAliceHotReload54"} {
		if strings.Contains(rawLive, secret) {
			t.Fatalf("live captcha-status leaked secret %q: %s", secret, rawLive)
		}
	}
	if liveStatus.Strategy != "failover" || len(liveStatus.Providers) != 2 {
		t.Fatalf("unexpected live status after hot-reload: %+v", liveStatus)
	}
	if liveStatus.Providers[0].Status != "cooldown" || liveStatus.Providers[0].CooldownRemainingS <= 0 {
		t.Fatalf("expected active dynFlow primary provider in cooldown (not stale static fallback pool), got %+v", liveStatus.Providers[0])
	}
	if liveStatus.Providers[1].Status != "active" {
		t.Fatalf("expected active dynFlow backup provider active, got %+v", liveStatus.Providers[1])
	}

	// Delete the Flow account so dynFlow swaps back to nil; status endpoint must cleanly fall back to static pool.
	delReq := httptest.NewRequest(http.MethodDelete, "/console/api/flow/accounts/"+url.PathEscape("alice@example.com"), nil)
	delReq.Header.Set("Authorization", "Bearer "+apiToken)
	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, delReq)
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE Flow account got %d: %s", delRec.Code, delRec.Body.String())
	}
	fallbackStatus, _ := fetchGatewayCaptchaPoolStatus(t, h, apiToken)
	if fallbackStatus.Strategy != "failover" || len(fallbackStatus.Providers) != 2 {
		t.Fatalf("expected clean fallback to static pool when dynFlow has no active adapter, got %+v", fallbackStatus)
	}
}
