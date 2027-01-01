package app

import (
	"encoding/json"
	"image/color"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func TestFlowConsoleRotationStatusLifecycleAndBearerAPI(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	const (
		apiToken  = "bearer_rotation_test_token_778899"
		proxyPass = "SuperSecretConsoleProxyPass42"
		proxyUser = "consoleproxyuser"
	)
	proxySrv, _ := startFakeForwardHTTPProxy(t, proxyUser, proxyPass)
	proxyParsed, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxySrv.URL: %v", err)
	}
	proxyURL := buildAppTestProxy("http", proxyUser, proxyPass, proxyParsed.Host)

	ctx := t.Context()
	dataDir := t.TempDir()

	var mode atomic.Int32 // 0=ok, 1=500, 2=401, 3=redirect
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 20, G: 120, B: 160, A: 255})
	baseFlowSrv := startDynamicEmailFlowUpstream(t, pngBytes)
	loginRedirectURL := (&url.URL{
		Scheme:   "https",
		Host:     "accounts.example.invalid",
		Path:     "/ServiceLogin",
		RawQuery: "continue=secretToken123456",
	}).String()
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("internal upstream failure"))
		case 2:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("session unauthorized"))
		case 3:
			http.Redirect(w, r, loginRedirectURL, http.StatusFound)
		default:
			baseFlowSrv.Config.Handler.ServeHTTP(w, r)
		}
	}))
	defer flowSrv.Close()

	aliceEmail := "alice" + "@" + "example.com"
	seedFlowVaultSession(t, dataDir, aliceEmail, aliceEmail)

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		APIToken:   apiToken,
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Accounts: []config.AccountConfig{
					{
						ID:       aliceEmail,
						Enabled:  true,
						ProxyURL: proxyURL,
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

	fetchAccount := func() (gateway.FlowAccountView, string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil)
		req.Header.Set("Authorization", "Bearer "+apiToken)
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /console/api/flow/accounts expected 200, got %d: %s", rec.Code, rec.Body.String())
		}
		var payload struct {
			Accounts []gateway.FlowAccountView `json:"accounts"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &payload); err != nil {
			t.Fatalf("decode accounts response: %v", err)
		}
		if len(payload.Accounts) != 1 {
			t.Fatalf("expected 1 account, got %+v", payload.Accounts)
		}
		body := rec.Body.String()
		for _, secret := range []string{proxyPass, proxyUser, apiToken} {
			if strings.Contains(body, secret) {
				t.Fatalf("console API JSON leaked secret %q: %s", secret, body)
			}
		}
		return payload.Accounts[0], body
	}

	// a. Successful rotation -> healthy, non-zero timestamps, empty last_rotation_error.
	mode.Store(0)
	rt.FlowSessions.RotateAll(ctx)
	acc, _ := fetchAccount()
	if acc.Status != gateway.FlowStatusActive || acc.RotationStatus != "healthy" {
		t.Fatalf("expected active + healthy rotation after success, got %+v", acc)
	}
	if acc.LastRotatedAt == nil || acc.LastRotatedAt.IsZero() {
		t.Fatalf("expected non-zero last_rotated_at after success, got %+v", acc)
	}
	if acc.NextRotationAt == nil || acc.NextRotationAt.IsZero() {
		t.Fatalf("expected non-zero next_rotation_at after success, got %+v", acc)
	}
	if acc.LastRotationError != "" {
		t.Fatalf("expected empty last_rotation_error after success, got %q", acc.LastRotationError)
	}

	// b. Dynamic PATCH (alias change) preserves rotation state on live SessionManager.
	patchReq := httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/"+url.PathEscape(aliceEmail), strings.NewReader(`{"alias":"Alice Studio Renamed"}`))
	patchReq.Header.Set("Authorization", "Bearer "+apiToken)
	patchRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(patchRec, patchReq)
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH alias expected 200, got %d: %s", patchRec.Code, patchRec.Body.String())
	}
	accAfterPatch, _ := fetchAccount()
	if accAfterPatch.RotationStatus != "healthy" || accAfterPatch.LastRotatedAt == nil {
		t.Fatalf("expected PATCH refresh to preserve live rotation state, got %+v", accAfterPatch)
	}

	// c. Transient 5xx -> backing_off, non-zero next_rotation_at, redacted last_rotation_error & status_reason visible.
	mode.Store(1)
	rt.FlowSessions.RotateAll(ctx)
	accBackoff, _ := fetchAccount()
	if accBackoff.RotationStatus != "backing_off" {
		t.Fatalf("expected backing_off after HTTP 500 rotation, got %+v", accBackoff)
	}
	if accBackoff.NextRotationAt == nil || accBackoff.NextRotationAt.IsZero() {
		t.Fatalf("expected non-zero next_rotation_at while backing_off, got %+v", accBackoff)
	}
	if accBackoff.LastRotationError == "" || accBackoff.StatusReason == "" {
		t.Fatalf("expected non-empty redacted failure reason on backing_off, got %+v", accBackoff)
	}

	// d. Cross-site login redirect -> immediately expired with redacted last_rotation_error & status_reason.
	mode.Store(3)
	rt.FlowSessions.RotateAll(ctx)
	accRedirect, rawRedirect := fetchAccount()
	if accRedirect.Status != gateway.FlowStatusExpired || accRedirect.RotationStatus != "expired" {
		t.Fatalf("expected expired status after login redirect, got %+v", accRedirect)
	}
	if accRedirect.LastRotationError == "" || accRedirect.StatusReason == "" {
		t.Fatalf("expected non-empty redacted reason after redirect expiry, got %+v", accRedirect)
	}
	if strings.Contains(rawRedirect, "secretToken123456") {
		t.Fatalf("redirect expiry leaked query token: %s", rawRedirect)
	}

	// e. Re-import fresh cookies clears expired state and restores active.
	mode.Store(0)
	time.Sleep(5 * time.Millisecond)
	reimpReq := httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/"+url.PathEscape(aliceEmail), strings.NewReader(`{"cookies":"__Secure-OSID=freshOSID_9988; SID=freshSID_7766"}`))
	reimpReq.Header.Set("Authorization", "Bearer "+apiToken)
	reimpRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(reimpRec, reimpReq)
	if reimpRec.Code != http.StatusOK {
		t.Fatalf("re-import PATCH expected 200, got %d: %s", reimpRec.Code, reimpRec.Body.String())
	}
	accRestored, _ := fetchAccount()
	if accRestored.Status != gateway.FlowStatusActive || accRestored.LastRotationError != "" {
		t.Fatalf("expected re-import to clear expired and restore active, got %+v", accRestored)
	}
}
