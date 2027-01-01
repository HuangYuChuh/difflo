package flow

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func (b *lockedBuffer) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.buf.Reset()
}

func parseJSONLogLines(t *testing.T, raw string) []map[string]any {
	t.Helper()
	var records []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("failed to parse JSON log line %q: %v", line, err)
		}
		records = append(records, rec)
	}
	return records
}

func TestSessionManagerAuditLogsAndStrictSecretRedaction(t *testing.T) {
	t.Parallel()

	const (
		accountID  = "flow-audit-1"
		email      = "audit@example.com"
		rawOSID    = "OSID_REAL_SECRET_VALUE_99887766"
		rawSID     = "SID_REAL_SECRET_VALUE_55443322"
		rawToken   = "ya29.fake_audit_bearer_token_11223344"
		proxyUser  = "proxyuser"
		proxyPass  = "SuperSecretProxyPass99"
		proxyHost  = "127.0.0.1:8888"
		rotatedSID = "SID_ROTATED_SECRET_VALUE_776655"
	)
	proxyURL := fmt.Sprintf("http://%s:%s@%s", proxyUser, proxyPass, proxyHost)
	encodedPass := url.QueryEscape(proxyPass)

	var mode atomic.Int32 // 0=ok, 1=500, 2=401, 3=redirect
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = fmt.Fprintf(w, "upstream err proxy=%s cookie=%s token=%s", proxyURL, rawOSID, rawToken)
		case 2:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprintf(w, "unauthorized proxy=%s cookie=%s token=%s", proxyURL, rawSID, rawToken)
		case 3:
			http.Redirect(w, r, "https://accounts.google.com/ServiceLogin?continue="+rawToken+"&p="+encodedPass, http.StatusFound)
		default:
			http.SetCookie(w, &http.Cookie{
				Name:   "__Secure-OSID",
				Value:  rotatedSID,
				Path:   "/",
				Secure: true,
				MaxAge: 7200,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML(email)))
		}
	}))
	defer flowSrv.Close()

	rotateSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusBadGateway)
		case 2:
			w.WriteHeader(http.StatusForbidden)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("[]"))
		}
	}))
	defer rotateSrv.Close()

	memVault, err := vault.NewMemoryVault(bytes.Repeat([]byte{0x42}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	baseNow := time.Date(2026, 5, 1, 10, 0, 0, 0, time.UTC)
	clockNow := baseNow

	vk, _, err := SaveSession(memVault, SessionRecord{
		Email:     email,
		AccountID: accountID,
		Cookies: []StoredCookie{
			{Name: "__Secure-OSID", Value: rawOSID, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: baseNow.Add(24 * time.Hour).Unix()},
			{Name: "SID", Value: rawSID, Domain: ".google.com", Path: "/", Secure: true, Expires: baseNow.Add(24 * time.Hour).Unix()},
		},
	}, baseNow)
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	var logBuf lockedBuffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault:    memVault,
		Logger:   logger,
		Interval: 30 * time.Minute,
		Now:      func() time.Time { return clockNow },
		Accounts: []AccountTarget{
			{
				AccountID:        accountID,
				VaultKey:         vk,
				BaseURL:          flowSrv.URL,
				RotateCookiesURL: rotateSrv.URL,
				ProxyURL:         proxyURL,
				HTTPClient:       flowSrv.Client(),
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	// 1. Success cycle (healthy)
	mode.Store(0)
	resOK := mgr.RotateAll(context.Background())
	if len(resOK) != 1 || resOK[0].Status != RotationStatusHealthy || !resOK[0].Updated {
		t.Fatalf("expected healthy updated rotation result, got %+v", resOK)
	}
	recs := parseJSONLogLines(t, logBuf.String())
	if len(recs) != 1 {
		t.Fatalf("expected 1 log record for success cycle, got %d: %s", len(recs), logBuf.String())
	}
	if recs[0]["account_id"] != accountID || recs[0]["outcome"] != "healthy" || recs[0]["rotation_status"] != "healthy" {
		t.Fatalf("unexpected success log fields: %+v", recs[0])
	}
	if updated, ok := recs[0]["cookies_updated"].(bool); !ok || !updated {
		t.Fatalf("expected cookies_updated=true in success log, got %+v", recs[0])
	}
	if nextStr, _ := recs[0]["next_attempt_at"].(string); nextStr == "" {
		t.Fatalf("expected non-empty next_attempt_at in success log, got %+v", recs[0])
	}
	if reason, _ := recs[0]["reason"].(string); reason != "" {
		t.Fatalf("expected empty reason on healthy rotation, got %q", reason)
	}
	logBuf.Reset()

	// 2. Transient 5xx cycle (backing_off)
	clockNow = baseNow.Add(31 * time.Minute)
	mode.Store(1)
	resBackoff := mgr.RotateAll(context.Background())
	if len(resBackoff) != 1 || resBackoff[0].Status != RotationStatusBackingOff || resBackoff[0].Err == nil {
		t.Fatalf("expected backing_off rotation result, got %+v", resBackoff)
	}
	recs = parseJSONLogLines(t, logBuf.String())
	if len(recs) != 1 {
		t.Fatalf("expected 1 log record for backoff cycle, got %d: %s", len(recs), logBuf.String())
	}
	if recs[0]["account_id"] != accountID || recs[0]["outcome"] != "backing_off" || recs[0]["cookies_updated"] != false {
		t.Fatalf("unexpected backoff log fields: %+v", recs[0])
	}
	if nextStr, _ := recs[0]["next_attempt_at"].(string); nextStr == "" {
		t.Fatalf("expected non-empty next_attempt_at in backoff log, got %+v", recs[0])
	}
	if reason, _ := recs[0]["reason"].(string); reason == "" {
		t.Fatalf("expected non-empty redacted reason in backoff log, got %+v", recs[0])
	}
	backoffRaw := logBuf.String()
	logBuf.Reset()

	// 3. Expired cycle via 403
	clockNow = baseNow.Add(35 * time.Minute)
	mode.Store(2)
	resExp := mgr.RotateAll(context.Background())
	if len(resExp) != 1 || resExp[0].Status != RotationStatusExpired || !errors.Is(resExp[0].Err, ErrSessionExpired) {
		t.Fatalf("expected expired rotation result, got %+v", resExp)
	}
	recs = parseJSONLogLines(t, logBuf.String())
	if len(recs) != 1 {
		t.Fatalf("expected 1 log record for expired cycle, got %d: %s", len(recs), logBuf.String())
	}
	if recs[0]["account_id"] != accountID || recs[0]["outcome"] != "expired" || recs[0]["cookies_updated"] != false {
		t.Fatalf("unexpected expired log fields: %+v", recs[0])
	}
	if reason, _ := recs[0]["reason"].(string); reason == "" {
		t.Fatalf("expected non-empty redacted reason in expired log, got %+v", recs[0])
	}
	expRaw := logBuf.String()
	logBuf.Reset()

	// 4. Verify direct proxy/token/cookie leakage scrubbing inside redactFlowErrorWithProxy
	leakyErr := fmt.Errorf("dial tcp: proxy %s (user=%s pass=%s enc=%s) cookie=%s token=%s",
		proxyURL, proxyUser, proxyPass, encodedPass, rawOSID, rawToken)
	scrubbed := redactFlowErrorWithProxy(leakyErr, []StoredCookie{
		{Name: "__Secure-OSID", Value: rawOSID},
		{Name: "SID", Value: rawSID},
	}, proxyURL)
	allSensitive := []string{rawOSID, rawSID, rotatedSID, rawToken, proxyUser, proxyPass, encodedPass, proxyURL}
	for _, secret := range allSensitive {
		if strings.Contains(backoffRaw, secret) {
			t.Fatalf("backoff audit log leaked secret %q: %s", secret, backoffRaw)
		}
		if strings.Contains(expRaw, secret) {
			t.Fatalf("expired audit log leaked secret %q: %s", secret, expRaw)
		}
		if strings.Contains(scrubbed, secret) {
			t.Fatalf("redactFlowErrorWithProxy leaked secret %q: %s", secret, scrubbed)
		}
	}

	// 5. UpdateTargets preserves existing rotation state across hot refresh
	if err := mgr.UpdateTargets([]AccountTarget{
		{
			AccountID:        accountID,
			VaultKey:         vk,
			BaseURL:          flowSrv.URL,
			RotateCookiesURL: rotateSrv.URL,
			ProxyURL:         proxyURL,
			HTTPClient:       flowSrv.Client(),
		},
	}); err != nil {
		t.Fatalf("UpdateTargets: %v", err)
	}
	statesAfterUpdate := mgr.States()
	if len(statesAfterUpdate) != 1 || statesAfterUpdate[0].Status != RotationStatusExpired {
		t.Fatalf("expected UpdateTargets to preserve existing rotation state, got %+v", statesAfterUpdate)
	}

	// 6. ClearExpiredIfNewer clears stale expired state after fresh cookie reimport
	mgr.ClearExpiredIfNewer(vk, clockNow.Add(time.Minute))
	statesAfterClear := mgr.States()
	if len(statesAfterClear) != 1 || statesAfterClear[0].Status != RotationStatusHealthy || statesAfterClear[0].LastError != "" {
		t.Fatalf("expected ClearExpiredIfNewer to restore healthy status, got %+v", statesAfterClear)
	}

	// 7. Standalone RFC 3986 userinfo-encoded proxy credentials & AccountID-only markExpired redaction
	specialProxy := (&url.URL{
		Scheme: "http",
		User:   url.UserPassword("my+user", "p@ss:word+99"),
		Host:   "127.0.0.1:8888",
	}).String()
	parsedSpecial, err := url.Parse(specialProxy)
	if err != nil {
		t.Fatalf("parse specialProxy: %v", err)
	}
	encUser, encPass, _ := strings.Cut(parsedSpecial.User.String(), ":")
	standaloneErr := fmt.Errorf("proxy auth rejected standalone user=%s pass=%s", encUser, encPass)
	scrubbedStandalone := redactFlowErrorWithProxy(standaloneErr, nil, specialProxy)
	for _, secret := range []string{"my+user", "p@ss:word+99", encUser, encPass} {
		if strings.Contains(scrubbedStandalone, secret) {
			t.Fatalf("standalone encoded proxy credential %q leaked in %q", secret, scrubbedStandalone)
		}
	}
}
