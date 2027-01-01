package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type stubCaptchaStatusSvc struct {
	view FlowCaptchaPoolStatusView
}

func (s stubCaptchaStatusSvc) CaptchaPoolStatus(context.Context) FlowCaptchaPoolStatusView {
	return s.view
}

func TestConsoleCaptchaStatusAPIAndReadOnlyUI(t *testing.T) {
	until := time.Date(2027, 1, 1, 1, 0, 0, 0, time.UTC)
	srv := NewServer("127.0.0.1:0", "test",
		WithAPIToken("gw-secret-token"),
		WithFlowCaptchaStatusService(stubCaptchaStatusSvc{
			view: FlowCaptchaPoolStatusView{
				Strategy: "failover",
				Providers: []FlowCaptchaProviderStatusView{
					{
						ID:                  "yes-primary",
						Name:                "YesCaptcha Primary",
						Provider:            "yescaptcha",
						Enabled:             true,
						Priority:            0,
						Weight:              1,
						Status:              "cooldown",
						CooldownUntil:       &until,
						CooldownRemainingS:  540,
						CooldownReason:      "ERROR_ZERO_BALANCE api_key=sk-leak-should-redact token=tok-leak-xyz",
						ConsecutiveFailures: 2,
					},
					{
						ID:       "2cap-backup",
						Name:     "2Captcha Backup",
						Provider: "2captcha",
						Enabled:  true,
						Priority: 1,
						Weight:   1,
						Status:   "active",
					},
				},
			},
		}),
	)
	handler := srv.Handler()

	// 1. Missing bearer token -> 401
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/console/api/flow/captcha-status", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d", rec.Code)
	}

	// 2. Wrong bearer token -> 401
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/console/api/flow/captcha-status", nil)
	req.Header.Set("Authorization", "Bearer wrong-token")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 with wrong bearer token, got %d", rec.Code)
	}

	// 3. Valid bearer token -> 200 and strictly redacted
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/console/api/flow/captcha-status", nil)
	req.Header.Set("Authorization", "Bearer gw-secret-token")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 with valid bearer token, got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "sk-leak-should-redact") || strings.Contains(body, "tok-leak-xyz") {
		t.Fatalf("secret leaked in captcha status response: %s", body)
	}
	var got FlowCaptchaPoolStatusView
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if got.Strategy != "failover" || len(got.Providers) != 2 {
		t.Fatalf("unexpected response: %+v", got)
	}
	if got.Providers[0].Status != "cooldown" || got.Providers[0].CooldownRemainingS != 540 || got.Providers[0].ConsecutiveFailures != 2 {
		t.Fatalf("unexpected primary status: %+v", got.Providers[0])
	}
	if got.Providers[1].Status != "active" {
		t.Fatalf("unexpected backup status: %+v", got.Providers[1])
	}

	// 4. Console HTML includes read-only status bar and no captcha CRUD form / key inputs.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/console", nil)
	req.Header.Set("Authorization", "Bearer gw-secret-token")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /console, got %d", rec.Code)
	}
	html := rec.Body.String()
	for _, want := range []string{"captchaStatusBar", "captchaStrategyBadge", "captchaProviderList", "captcha_status.js"} {
		if !strings.Contains(html, want) {
			t.Fatalf("/console HTML missing %q", want)
		}
	}
	for _, forbid := range []string{"captchaForm", "captchaApiKeyInput", "Add Captcha Provider", "Delete Captcha"} {
		if strings.Contains(html, forbid) {
			t.Fatalf("/console HTML must be read-only for captcha pool, found %q", forbid)
		}
	}
	flowSecIdx := strings.Index(html, `id="section-accounts"`)
	barIdx := strings.Index(html, `id="captchaStatusBar"`)
	klingSecIdx := strings.Index(html, `id="section-kling"`)
	if flowSecIdx < 0 || barIdx <= flowSecIdx || (klingSecIdx >= 0 && barIdx >= klingSecIdx) {
		t.Fatalf("captchaStatusBar must reside inside Flow Accounts view before Kling view (flow=%d bar=%d kling=%d)", flowSecIdx, barIdx, klingSecIdx)
	}

	// 5. Embedded captcha_status.js uses window.DiffloConsole and never lowercase window.diffloConsole.
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/console/assets/captcha_status.js", nil)
	req.Header.Set("Authorization", "Bearer gw-secret-token")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 on /console/assets/captcha_status.js, got %d", rec.Code)
	}
	js := rec.Body.String()
	if !strings.Contains(js, "window.DiffloConsole") {
		t.Fatalf("captcha_status.js must reference window.DiffloConsole:\n%s", js)
	}
	if strings.Contains(js, "window.diffloConsole") {
		t.Fatalf("captcha_status.js must not reference lowercase window.diffloConsole:\n%s", js)
	}
	if !strings.Contains(js, "/console/api/flow/captcha-status") {
		t.Fatalf("captcha_status.js missing status endpoint path:\n%s", js)
	}
}
