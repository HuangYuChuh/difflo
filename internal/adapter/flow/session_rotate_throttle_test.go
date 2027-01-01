package flow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestIsCanonicalFlowBaseURLAndRotateCookiesResolution(t *testing.T) {
	t.Parallel()

	httpsBase := DefaultBaseURL
	httpsUpper := "https://" + strings.ToUpper(flowCookieHost)
	positives := []string{
		httpsBase,
		httpsBase + "/",
		httpsBase + "/u/0",
		httpsBase + "/u/0/",
		httpsBase + "/u/2",
		httpsBase + "/u/2/",
		httpsBase + "/u/12",
		httpsUpper + "/u/3/",
	}
	for _, raw := range positives {
		u, err := url.Parse(raw)
		if err != nil {
			t.Fatalf("url.Parse(%q): %v", raw, err)
		}
		if !isCanonicalFlowBaseURL(u) {
			t.Fatalf("expected %q to be canonical Flow base URL", raw)
		}
		v := &Validator{BaseURL: raw}
		rotURL, err := v.resolveRotateURL(u)
		if err != nil || rotURL == nil || rotURL.String() != DefaultRotateCookiesURL {
			t.Fatalf("resolveRotateURL(%q) = (%v, %v), want %q", raw, rotURL, err, DefaultRotateCookiesURL)
		}
	}

	negatives := []*url.URL{
		{Scheme: "https", Host: flowCookieHost, Path: "/u/"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/abc"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/2//"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/2/projects"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/2", RawQuery: "foo=1"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/2", ForceQuery: true},
		{Scheme: "https", Host: flowCookieHost, Path: "/other"},
		{Scheme: "http", Host: flowCookieHost, Path: "/u/2"},
		{Scheme: "http", Host: "127.0.0.1:8080", Path: "/u/2"},
		{Scheme: "https", Host: flowCookieHost + ":8443", Path: "/u/2"},
		{Scheme: "https", Host: flowCookieHost, Path: "/u/2", User: url.User("alice")},
	}
	for _, u := range negatives {
		raw := u.String()
		if isCanonicalFlowBaseURL(u) {
			t.Fatalf("expected %q to be rejected as non-canonical Flow base URL", raw)
		}
		v := &Validator{BaseURL: raw}
		rotURL, err := v.resolveRotateURL(u)
		if err != nil || rotURL != nil {
			t.Fatalf("resolveRotateURL(%q) = (%v, %v), want (nil, nil)", raw, rotURL, err)
		}
	}
}

func TestRenewCookiesMultiAccountEndToEndAndVaultPersistence(t *testing.T) {
	t.Parallel()

	vaultPath := filepath.Join(t.TempDir(), "vault.enc")
	fv, err := vault.NewFileVault(vaultPath, bytes.Repeat([]byte{0x77}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}

	t0 := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	oldOSID := "old_osid_multi_11111111"
	newOSID := "new_osid_multi_22222222"
	newPSIDTS := "new_psidts_multi_33333333"

	if _, _, err := SaveSession(fv, SessionRecord{
		Email:     "multi@example.com",
		AccountID: "flow-u2",
		Cookies:   testFlowCookies(oldOSID, "sid_multi_11111111", t0.Add(48*time.Hour).Unix()),
	}, t0); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	expectedProjectsURL := DefaultBaseURL + "/u/2/projects"
	var (
		rotateCalls   atomic.Int32
		projectsCalls atomic.Int32
		projectsCook  atomic.Value
	)
	client := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.String() {
			case DefaultRotateCookiesURL:
				rotateCalls.Add(1)
				if req.Method != http.MethodPost {
					t.Errorf("RotateCookies method = %s, want POST", req.Method)
				}
				if req.Header.Get("Origin") != DefaultBaseURL {
					t.Errorf("RotateCookies Origin = %q, want %q", req.Header.Get("Origin"), DefaultBaseURL)
				}
				if req.Header.Get("Referer") != DefaultBaseURL+"/" {
					t.Errorf("RotateCookies Referer = %q, want %q", req.Header.Get("Referer"), DefaultBaseURL+"/")
				}
				resp := &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`["-0000000000000000000"]`)),
					Request:    req,
				}
				resp.Header.Add("Set-Cookie", "__Secure-1PSIDTS="+newPSIDTS+"; Domain=.google.com; Path=/; Secure; HttpOnly; Max-Age=3600")
				return resp, nil
			case expectedProjectsURL:
				projectsCalls.Add(1)
				projectsCook.Store(req.Header.Get("Cookie"))
				resp := &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(testFlowHTML("multi@example.com"))),
					Request:    req,
				}
				resp.Header.Add("Set-Cookie", "__Secure-OSID="+newOSID+"; Path=/; Secure; HttpOnly; Max-Age=3600")
				return resp, nil
			default:
				t.Errorf("unexpected HTTP request: %s %s", req.Method, req.URL.String())
				return &http.Response{
					StatusCode: http.StatusNotFound,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader("not found")),
					Request:    req,
				}, nil
			}
		}),
	}

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault: fv,
		Accounts: []AccountTarget{
			{
				AccountID:  "flow-u2",
				BaseURL:    DefaultBaseURL + "/u/2/",
				HTTPClient: client,
			},
		},
		Now: func() time.Time { return t1 },
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	results := mgr.RotateDue(context.Background())
	if len(results) != 1 || results[0].Err != nil || !results[0].Updated || results[0].Status != RotationStatusHealthy {
		t.Fatalf("unexpected RotateDue result: %+v", results)
	}
	if rotateCalls.Load() != 1 || projectsCalls.Load() != 1 {
		t.Fatalf("expected 1 RotateCookies and 1 projects request, got rotate=%d projects=%d", rotateCalls.Load(), projectsCalls.Load())
	}
	seenCookie, _ := projectsCook.Load().(string)
	if !strings.Contains(seenCookie, "__Secure-1PSIDTS="+newPSIDTS) {
		t.Fatalf("expected rotated __Secure-1PSIDTS sent to /u/2/projects, got %q", seenCookie)
	}

	rawDisk, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault.enc: %v", err)
	}
	for _, secret := range []string{oldOSID, newOSID, newPSIDTS} {
		if strings.Contains(string(rawDisk), secret) {
			t.Fatalf("vault.enc leaked plaintext cookie %q", secret)
		}
	}

	rec, err := LoadSessionByEmail(fv, "multi@example.com")
	if err != nil {
		t.Fatalf("LoadSessionByEmail: %v", err)
	}
	hdr := CookieHeaderForURL(rec.Cookies, flowValidationURL, t1)
	if !strings.Contains(hdr, "__Secure-OSID="+newOSID) || !strings.Contains(hdr, "__Secure-1PSIDTS="+newPSIDTS) {
		t.Fatalf("vault did not persist rotated cookies: %q", hdr)
	}

	allRes := mgr.RotateAll(context.Background())
	if len(allRes) != 1 || allRes[0].Err != nil || allRes[0].Status != RotationStatusHealthy {
		t.Fatalf("unexpected RotateAll result: %+v", allRes)
	}
	if rotateCalls.Load() != 2 || projectsCalls.Load() != 2 {
		t.Fatalf("expected RotateAll to trigger a second RotateCookies + /u/2/projects pass, got rotate=%d projects=%d", rotateCalls.Load(), projectsCalls.Load())
	}
}

func TestTransientThrottleClassificationAndWrap(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name          string
		err           error
		wantRateLimit bool
		wantTransient bool
		wantCode      string
	}{
		{
			name:          "rpc_status_8_throttle",
			err:           classifyRPCError([]any{float64(8), "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}),
			wantRateLimit: true,
			wantTransient: true,
			wantCode:      "flow_rate_limited",
		},
		{
			name:          "rpc_no_numeric_code_throttle_lowercase",
			err:           classifyRPCError([]any{"public_error_user_requests_throttled"}),
			wantRateLimit: true,
			wantTransient: true,
			wantCode:      "flow_rate_limited",
		},
		{
			name:          "http_400_throttle",
			err:           classifyHTTPError(http.StatusBadRequest, []byte(`{"error":"PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}`), true),
			wantRateLimit: true,
			wantTransient: true,
			wantCode:      "flow_rate_limited",
		},
		{
			name:          "http_429_throttle",
			err:           classifyHTTPError(http.StatusTooManyRequests, []byte(`PUBLIC_ERROR_USER_REQUESTS_THROTTLED`), true),
			wantRateLimit: true,
			wantTransient: true,
			wantCode:      "flow_rate_limited",
		},
		{
			name:          "wrapped_precommit_throttle",
			err:           wrapPreCommitRejectError(classifyRPCError([]any{float64(8), "PUBLIC_ERROR_USER_REQUESTS_THROTTLED"})),
			wantRateLimit: true,
			wantTransient: true,
			wantCode:      "flow_rate_limited",
		},
		{
			name:          "plain_http_429_not_transient",
			err:           classifyHTTPError(http.StatusTooManyRequests, []byte("Too Many Requests"), true),
			wantRateLimit: true,
			wantTransient: false,
			wantCode:      "flow_rate_limited",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var apiErr *APIError
			if !errors.As(tc.err, &apiErr) || apiErr == nil {
				t.Fatalf("expected *APIError via errors.As, got %v", tc.err)
			}
			if got := apiErr.IsRateLimited(); got != tc.wantRateLimit {
				t.Fatalf("IsRateLimited() = %v, want %v", got, tc.wantRateLimit)
			}
			if got := apiErr.IsTransientThrottle(); got != tc.wantTransient {
				t.Fatalf("IsTransientThrottle() = %v, want %v", got, tc.wantTransient)
			}
			if got := errorCodeFor(tc.err); got != tc.wantCode {
				t.Fatalf("errorCodeFor() = %q, want %q", got, tc.wantCode)
			}
		})
	}
}
