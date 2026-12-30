package flow

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestSessionManagerNonBlockingDuringRotationAndBackoff(t *testing.T) {
	t.Parallel()

	mv := newTestMemoryVault(t)
	now := time.Date(2026, 4, 20, 14, 0, 0, 0, time.UTC)
	if _, _, err := SaveSession(mv, SessionRecord{
		Email:     "nonblock@example.com",
		AccountID: "flow-nb",
		Cookies:   testFlowCookies("nb_osid_11111111", "nb_sid_11111111", now.Add(24*time.Hour).Unix()),
	}, now); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var upstreamCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := upstreamCalls.Add(1)
		if n == 1 {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testFlowHTML("nonblock@example.com")))
	}))
	defer srv.Close()

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault:          mv,
		DefaultBaseURL: srv.URL,
		HTTPClient:     srv.Client(),
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	rotDone := make(chan []RotationResult, 1)
	go func() {
		rotDone <- mgr.RotateDue(context.Background())
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("rotation did not reach upstream server")
	}

	lookupDone := make(chan error, 1)
	go func() {
		hdr, _, err := mgr.CookieHeaderForAccount(context.Background(), "flow-nb", flowValidationURL)
		if err != nil {
			lookupDone <- err
			return
		}
		if !strings.Contains(hdr, "__Secure-OSID=nb_osid_11111111") {
			lookupDone <- errors.New("unexpected cookie header: " + hdr)
			return
		}
		lookupDone <- nil
	}()

	select {
	case err := <-lookupDone:
		if err != nil {
			close(release)
			t.Fatalf("generation request failed during in-flight rotation: %v", err)
		}
	case <-time.After(500 * time.Millisecond):
		close(release)
		t.Fatal("generation request blocked on in-flight rotation")
	}

	if dup := mgr.RotateAll(context.Background()); len(dup) != 0 {
		close(release)
		t.Fatalf("expected concurrent RotateAll to skip in-flight account, got %+v", dup)
	}

	close(release)
	res := <-rotDone
	if len(res) != 1 || res[0].Status != RotationStatusBackingOff {
		t.Fatalf("expected backing_off after 503, got %+v", res)
	}

	hdr, _, err := mgr.CookieHeaderForAccount(context.Background(), "flow-nb", flowValidationURL)
	if err != nil || !strings.Contains(hdr, "__Secure-OSID=nb_osid_11111111") {
		t.Fatalf("expected generation request to succeed during backoff, hdr=%q err=%v", hdr, err)
	}
}

func TestSessionManagerExpiredCookieErrorsAndSelfHealing(t *testing.T) {
	t.Parallel()

	t.Run("local_expiry_and_no_unauthenticated_http_call", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		now := time.Date(2026, 4, 20, 15, 0, 0, 0, time.UTC)
		expiredTS := now.Add(-time.Hour).Unix()

		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "expired-local@example.com",
			AccountID: "flow-exp-local",
			Cookies:   testFlowCookies("exp_osid_1111", "exp_sid_1111", expiredTS),
		}, now); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		var httpHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			httpHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Now:            func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		res := mgr.RotateDue(context.Background())
		if len(res) != 1 || res[0].Status != RotationStatusExpired || !errors.Is(res[0].Err, ErrSessionExpired) {
			t.Fatalf("expected ErrSessionExpired on locally expired cookies, got %+v", res)
		}
		if httpHits.Load() != 0 {
			t.Fatalf("expected 0 HTTP hits when all cookies are expired locally, got %d", httpHits.Load())
		}

		_, err = mgr.SessionForAccount(context.Background(), "flow-exp-local")
		if !errors.Is(err, ErrSessionExpired) || !strings.Contains(err.Error(), "flow-login") {
			t.Fatalf("expected ErrSessionExpired asking for flow-login, got %v", err)
		}
	})

	t.Run("rotation_detected_expiry_variants_and_reimport_self_healing", func(t *testing.T) {
		cases := []struct {
			name    string
			handler http.HandlerFunc
		}{
			{
				name: "http_401",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusUnauthorized)
				},
			},
			{
				name: "http_403",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusForbidden)
				},
			},
			{
				name: "redirect_to_accounts_no_secret_leak",
				handler: func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "https://user:SecretRedirectPass@accounts.google.com/ServiceLogin?continue=SecretRedirectToken", http.StatusFound)
				},
			},
			{
				name: "revoked_osid",
				handler: func(w http.ResponseWriter, r *http.Request) {
					http.SetCookie(w, &http.Cookie{Name: "__Secure-OSID", Value: "", Path: "/", MaxAge: -1, Secure: true})
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(testFlowHTML("case@example.com")))
				},
			},
			{
				name: "logged_out_html",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`<html>boq_labs-ai-sandbox-frontend_20260401</html>`))
				},
			},
			{
				name: "email_mismatch",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(testFlowHTML("other-person@example.com")))
				},
			},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				mv := newTestMemoryVault(t)
				t0 := time.Date(2026, 4, 20, 16, 0, 0, 0, time.UTC)
				now := t0

				if _, _, err := SaveSession(mv, SessionRecord{
					Email:     "case@example.com",
					AccountID: "flow-case",
					Cookies:   testFlowCookies("case_osid_11111111", "case_sid_11111111", t0.Add(24*time.Hour).Unix()),
				}, t0); err != nil {
					t.Fatalf("SaveSession: %v", err)
				}

				var (
					healed atomic.Bool
					hits   atomic.Int32
				)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					if healed.Load() {
						http.SetCookie(w, &http.Cookie{Name: "__Secure-OSID", Value: "healed_osid_999999", Path: "/", Secure: true, MaxAge: 3600})
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte(testFlowHTML("case@example.com")))
						return
					}
					tc.handler(w, r)
				}))
				defer srv.Close()

				mgr, err := NewSessionManager(SessionManagerConfig{
					Vault:          mv,
					DefaultBaseURL: srv.URL,
					HTTPClient:     srv.Client(),
					Now:            func() time.Time { return now },
				})
				if err != nil {
					t.Fatalf("NewSessionManager: %v", err)
				}

				res := mgr.RotateDue(context.Background())
				if len(res) != 1 || res[0].Status != RotationStatusExpired || !errors.Is(res[0].Err, ErrSessionExpired) || !errors.Is(res[0].Err, ErrSessionInvalid) {
					t.Fatalf("expected expired status + ErrSessionExpired+ErrSessionInvalid, got %+v", res)
				}
				if strings.Contains(res[0].Err.Error(), "SecretRedirectPass") || strings.Contains(res[0].Err.Error(), "SecretRedirectToken") {
					t.Fatalf("error leaked redirect secret: %v", res[0].Err)
				}

				hitsBeforeSkip := hits.Load()
				if skipped := mgr.RotateDue(context.Background()); len(skipped) != 0 || hits.Load() != hitsBeforeSkip {
					t.Fatalf("expected RotateDue to skip expired revision; skipped=%+v hits=%d", skipped, hits.Load())
				}

				if _, err := mgr.SessionForAccount(context.Background(), "flow-case"); !errors.Is(err, ErrSessionExpired) || !strings.Contains(err.Error(), "flow-login") {
					t.Fatalf("expected ErrSessionExpired on generation lookup, got %v", err)
				}

				t1 := t0.Add(5 * time.Minute)
				now = t1
				healed.Store(true)
				if _, _, err := SaveSession(mv, SessionRecord{
					Email:     "case@example.com",
					AccountID: "flow-case",
					Cookies:   testFlowCookies("reimported_osid_222222", "reimported_sid_222222", t1.Add(24*time.Hour).Unix()),
				}, t1); err != nil {
					t.Fatalf("re-import SaveSession: %v", err)
				}

				rec, err := mgr.SessionForAccount(context.Background(), "flow-case")
				if err != nil {
					t.Fatalf("expected SessionForAccount to self-heal after re-import, got %v", err)
				}
				if !strings.Contains(CookieHeaderForURL(rec.Cookies, flowValidationURL, now), "reimported_osid_222222") {
					t.Fatalf("expected re-imported cookies, got %+v", rec.Cookies)
				}

				resHealed := mgr.RotateDue(context.Background())
				if len(resHealed) != 1 || resHealed[0].Err != nil || resHealed[0].Status != RotationStatusHealthy || !resHealed[0].Updated {
					t.Fatalf("expected background rotation to resume after re-import, got %+v", resHealed)
				}
			})
		}
	})

	t.Run("generation_check_response_marks_expired_and_reimport_heals", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		t0 := time.Date(2026, 4, 20, 17, 0, 0, 0, time.UTC)
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "gen@example.com",
			AccountID: "flow-gen",
			Cookies:   testFlowCookies("gen_osid_11111111", "gen_sid_11111111", t0.Add(24*time.Hour).Unix()),
		}, t0); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault: mv,
			Now:   func() time.Time { return t0 },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		rec, err := mgr.SessionForAccount(context.Background(), "flow-gen")
		if err != nil {
			t.Fatalf("SessionForAccount: %v", err)
		}

		reqURL, _ := url.Parse("https://flow.google.com/api/generate")
		for _, resp := range []*http.Response{
			{StatusCode: http.StatusOK},
			{StatusCode: http.StatusTooManyRequests},
			{StatusCode: http.StatusInternalServerError},
			{StatusCode: http.StatusFound, Header: http.Header{"Location": []string{"/projects/next"}}, Request: &http.Request{URL: reqURL}},
		} {
			if err := mgr.CheckResponse("flow-gen", rec, resp); err != nil {
				t.Fatalf("expected nil for status %d, got %v", resp.StatusCode, err)
			}
		}

		redirectResp := &http.Response{
			StatusCode: http.StatusFound,
			Header:     http.Header{"Location": []string{"https://u:SecretPass99@accounts.google.com/ServiceLogin?continue=SecretToken88"}},
			Request:    &http.Request{URL: reqURL},
		}
		err = mgr.CheckResponse("flow-gen", rec, redirectResp)
		if !errors.Is(err, ErrSessionExpired) || !errors.Is(err, ErrSessionInvalid) || !strings.Contains(err.Error(), "flow-login") {
			t.Fatalf("expected ErrSessionExpired on cross-host redirect, got %v", err)
		}
		if strings.Contains(err.Error(), "SecretPass99") || strings.Contains(err.Error(), "SecretToken88") {
			t.Fatalf("CheckResponse error leaked redirect secrets: %v", err)
		}

		if _, err := mgr.SessionForAccount(context.Background(), "flow-gen"); !errors.Is(err, ErrSessionExpired) {
			t.Fatalf("expected SessionForAccount to report ErrSessionExpired, got %v", err)
		}

		t1 := t0.Add(time.Minute)
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "gen@example.com",
			AccountID: "flow-gen",
			Cookies:   testFlowCookies("gen_osid_fresh_222222", "gen_sid_fresh_222222", t1.Add(24*time.Hour).Unix()),
		}, t1); err != nil {
			t.Fatalf("re-import SaveSession: %v", err)
		}
		if _, err := mgr.SessionForAccount(context.Background(), "flow-gen"); err != nil {
			t.Fatalf("expected SessionForAccount to succeed after re-import, got %v", err)
		}
	})

	t.Run("missing_session_returns_clear_import_error", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		mgr, err := NewSessionManager(SessionManagerConfig{Vault: mv})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}
		_, err = mgr.SessionForAccount(context.Background(), "flow-missing")
		if !errors.Is(err, vault.ErrSecretNotFound) || !strings.Contains(err.Error(), "flow-login") {
			t.Fatalf("expected vault.ErrSecretNotFound asking for flow-login, got %v", err)
		}
	})
}
