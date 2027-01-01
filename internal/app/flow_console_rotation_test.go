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
		apiToken           = "bearer_rotation_test_token_778899"
		proxyPass          = "SuperSecretConsoleProxyPass42"
		proxyUser          = "consoleproxyuser"
		unauthorizedSecret = "secret401Token987654"
		redirectSecret     = "secretToken123456"
	)
	proxySrv, _ := startFakeForwardHTTPProxy(t, proxyUser, proxyPass)
	proxyParsed, err := url.Parse(proxySrv.URL)
	if err != nil {
		t.Fatalf("parse proxySrv.URL: %v", err)
	}
	proxyURL := buildAppTestProxy("http", proxyUser, proxyPass, proxyParsed.Host)

	ctx := t.Context()
	dataDir := t.TempDir()

	var mode atomic.Int32
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 20, G: 120, B: 160, A: 255})
	baseFlowSrv := startDynamicEmailFlowUpstream(t, pngBytes)
	loginRedirectURL := (&url.URL{
		Scheme:   "https",
		Host:     "accounts.example.invalid",
		Path:     "/ServiceLogin",
		RawQuery: "continue=" + redirectSecret,
	}).String()
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("internal upstream failure"))
		case 2:
			w.Header().Set("WWW-Authenticate", `Bearer realm="flow", error_description="token=`+unauthorizedSecret+`"`)
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("session unauthorized " + unauthorizedSecret))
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
		for _, secret := range []string{
			proxyPass,
			proxyUser,
			apiToken,
			"osid-test-" + aliceEmail + "-12345",
			unauthorizedSecret,
			redirectSecret,
			"freshOSID_401_8877",
			"freshSID_401_6655",
			"freshOSID_9988",
			"freshSID_7766",
		} {
			if strings.Contains(body, secret) {
				t.Fatalf("console API JSON leaked secret %q: %s", secret, body)
			}
		}
		return payload.Accounts[0], body
	}

	assertNoSecretLeak := func(raw string) {
		t.Helper()
		for _, secret := range []string{
			proxyPass,
			proxyUser,
			apiToken,
			"osid-test-" + aliceEmail + "-12345",
			unauthorizedSecret,
			redirectSecret,
			"freshOSID_401_8877",
			"freshSID_401_6655",
			"freshOSID_9988",
			"freshSID_7766",
		} {
			if strings.Contains(raw, secret) {
				t.Fatalf("response JSON leaked secret %q: %s", secret, raw)
			}
		}
	}

	reimportCookies := func(cookieHeader string) {
		t.Helper()
		mode.Store(0)
		time.Sleep(5 * time.Millisecond)
		reimpBody, err := json.Marshal(map[string]string{"cookies": cookieHeader})
		if err != nil {
			t.Fatalf("marshal cookies patch: %v", err)
		}
		reimpReq := httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/"+url.PathEscape(aliceEmail), strings.NewReader(string(reimpBody)))
		reimpReq.Header.Set("Authorization", "Bearer "+apiToken)
		reimpReq.Header.Set("Content-Type", "application/json")
		reimpRec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(reimpRec, reimpReq)
		if reimpRec.Code != http.StatusOK {
			t.Fatalf("re-import PATCH expected 200, got %d: %s", reimpRec.Code, reimpRec.Body.String())
		}
		assertNoSecretLeak(reimpRec.Body.String())
		restored, _ := fetchAccount()
		if restored.Status != gateway.FlowStatusActive ||
			!restored.HasSession ||
			restored.RotationStatus != "" ||
			restored.NextRotationAt != nil ||
			restored.LastRotationError != "" ||
			restored.StatusReason != "" {
			t.Fatalf("expected re-import to clear expired state and restore active, got %+v", restored)
		}
	}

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

	patchReq := httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/"+url.PathEscape(aliceEmail), strings.NewReader(`{"alias":"Alice Studio Renamed"}`))
	patchReq.Header.Set("Authorization", "Bearer "+apiToken)
	patchReq.Header.Set("Content-Type", "application/json")
	patchRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(patchRec, patchReq)
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH alias expected 200, got %d: %s", patchRec.Code, patchRec.Body.String())
	}
	accAfterPatch, _ := fetchAccount()
	if accAfterPatch.RotationStatus != "healthy" || accAfterPatch.LastRotatedAt == nil {
		t.Fatalf("expected PATCH refresh to preserve live rotation state, got %+v", accAfterPatch)
	}

	mode.Store(1)
	rt.FlowSessions.RotateAll(ctx)
	accBackoff, _ := fetchAccount()
	if accBackoff.Status != gateway.FlowStatusActive || accBackoff.RotationStatus != "backing_off" {
		t.Fatalf("expected active + backing_off after HTTP 500 rotation, got %+v", accBackoff)
	}
	if accBackoff.NextRotationAt == nil || accBackoff.NextRotationAt.IsZero() {
		t.Fatalf("expected non-zero next_rotation_at while backing_off, got %+v", accBackoff)
	}
	if accBackoff.LastRotationError == "" || accBackoff.StatusReason == "" {
		t.Fatalf("expected non-empty redacted failure reason on backing_off, got %+v", accBackoff)
	}

	mode.Store(0)
	rt.FlowSessions.RotateAll(ctx)
	accHealthyBefore401, _ := fetchAccount()
	if accHealthyBefore401.Status != gateway.FlowStatusActive || accHealthyBefore401.RotationStatus != "healthy" {
		t.Fatalf("expected active + healthy before HTTP 401 rotation, got %+v", accHealthyBefore401)
	}

	mode.Store(2)
	rt.FlowSessions.RotateAll(ctx)
	acc401, raw401 := fetchAccount()
	if acc401.Status != gateway.FlowStatusExpired || acc401.RotationStatus != "expired" || acc401.HasSession || acc401.NextRotationAt != nil {
		t.Fatalf("expected immediate expired status without active session or retry schedule after HTTP 401, got %+v", acc401)
	}
	if acc401.LastRotationError == "" || acc401.StatusReason == "" || !strings.Contains(acc401.LastRotationError, "401") {
		t.Fatalf("expected non-empty redacted HTTP 401 error and status_reason, got %+v", acc401)
	}
	if strings.Contains(raw401, unauthorizedSecret) {
		t.Fatalf("HTTP 401 expiry leaked upstream secret: %s", raw401)
	}

	reimportCookies("__Secure-OSID=freshOSID_401_8877; SID=freshSID_401_6655")

	mode.Store(3)
	rt.FlowSessions.RotateAll(ctx)
	accRedirect, rawRedirect := fetchAccount()
	if accRedirect.Status != gateway.FlowStatusExpired || accRedirect.RotationStatus != "expired" || accRedirect.HasSession || accRedirect.NextRotationAt != nil {
		t.Fatalf("expected immediate expired status without active session or retry schedule after login redirect, got %+v", accRedirect)
	}
	if accRedirect.LastRotationError == "" || accRedirect.StatusReason == "" {
		t.Fatalf("expected non-empty redacted error and status_reason after redirect expiry, got %+v", accRedirect)
	}
	if strings.Contains(rawRedirect, redirectSecret) {
		t.Fatalf("redirect expiry leaked query token: %s", rawRedirect)
	}

	reimportCookies("__Secure-OSID=freshOSID_9988; SID=freshSID_7766")
}
