package flow

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func testFlowCookies(osid, sid string, expires int64) []StoredCookie {
	return []StoredCookie{
		{
			Name:     "__Secure-OSID",
			Value:    osid,
			Domain:   "flow.google.com",
			HostOnly: true,
			Path:     "/",
			Secure:   true,
			HTTPOnly: true,
			Expires:  expires,
		},
		{
			Name:     "__Secure-1PSID",
			Value:    sid,
			Domain:   ".google.com",
			HostOnly: false,
			Path:     "/",
			Secure:   true,
			HTTPOnly: true,
			Expires:  expires,
		},
	}
}

func newTestMemoryVault(t *testing.T) *vault.MemoryVault {
	t.Helper()
	mv, err := vault.NewMemoryVault(bytes.Repeat([]byte{0x33}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	return mv
}

func TestBackoffDurationOverflowSafe(t *testing.T) {
	t.Parallel()

	want := []time.Duration{
		1 * time.Minute,
		2 * time.Minute,
		4 * time.Minute,
		8 * time.Minute,
		16 * time.Minute,
		30 * time.Minute,
		30 * time.Minute,
	}
	for i, w := range want {
		if got := BackoffDuration(i+1, DefaultInitialBackoff, DefaultMaxBackoff); got != w {
			t.Fatalf("BackoffDuration(%d) = %v, want %v", i+1, got, w)
		}
	}
	if got := BackoffDuration(0, DefaultInitialBackoff, DefaultMaxBackoff); got != DefaultInitialBackoff {
		t.Fatalf("BackoffDuration(0) = %v, want %v", got, DefaultInitialBackoff)
	}
	if got := BackoffDuration(10000, DefaultInitialBackoff, DefaultMaxBackoff); got != DefaultMaxBackoff {
		t.Fatalf("BackoffDuration(10000) = %v, want %v", got, DefaultMaxBackoff)
	}
}

func TestSessionManagerMultiAccountRotationAndEncryptedPersistence(t *testing.T) {
	t.Parallel()

	vaultPath := filepath.Join(t.TempDir(), "vault.enc")
	fv, err := vault.NewFileVault(vaultPath, bytes.Repeat([]byte{0x44}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}

	t0 := time.Date(2026, 4, 20, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(30 * time.Minute)
	now := t1

	oldOSID1 := "old_osid_alice_11111111"
	newOSID1 := "new_osid_alice_22222222"
	oldOSID2 := "old_osid_bob_33333333"
	newOSID2 := "new_osid_bob_44444444"
	newPSIDTS2 := "rotated_1psidts_bob_55555555"

	if _, _, err := SaveSession(fv, SessionRecord{
		Email:     "alice@example.com",
		AccountID: "flow-alice",
		Cookies:   testFlowCookies(oldOSID1, "sid_alice_11111111", t0.Add(48*time.Hour).Unix()),
	}, t0); err != nil {
		t.Fatalf("SaveSession alice: %v", err)
	}
	if _, _, err := SaveSession(fv, SessionRecord{
		Email:     "bob@example.com",
		AccountID: "flow-bob",
		Cookies:   testFlowCookies(oldOSID2, "sid_bob_33333333", t0.Add(48*time.Hour).Unix()),
	}, t0); err != nil {
		t.Fatalf("SaveSession bob: %v", err)
	}

	aliceSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/projects" {
			http.NotFound(w, r)
			return
		}
		http.SetCookie(w, &http.Cookie{
			Name:     "__Secure-OSID",
			Value:    newOSID1,
			Path:     "/",
			Secure:   true,
			HttpOnly: true,
			MaxAge:   3600,
		})
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(testFlowHTML("alice@example.com")))
	}))
	defer aliceSrv.Close()

	var (
		bobRotateCalled atomic.Bool
		bobProjectsSeen atomic.Value
	)
	bobSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/RotateCookies":
			bodyBytes, _ := io.ReadAll(r.Body)
			if r.Method != http.MethodPost || string(bodyBytes) != rotateCookiesBody ||
				r.Header.Get("Content-Type") != "application/json" ||
				r.Header.Get("Origin") != DefaultBaseURL ||
				r.Header.Get("Referer") != DefaultBaseURL+"/" ||
				!strings.Contains(r.Header.Get("Cookie"), "__Secure-1PSID=sid_bob_33333333") {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			bobRotateCalled.Store(true)
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-1PSIDTS",
				Value:    newPSIDTS2,
				Domain:   ".google.com",
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
				MaxAge:   3600,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`["-0000000000000000000"]`))
		case "/projects":
			bobProjectsSeen.Store(r.Header.Get("Cookie"))
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-OSID",
				Value:    newOSID2,
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
				MaxAge:   3600,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("bob@example.com")))
		default:
			http.NotFound(w, r)
		}
	}))
	defer bobSrv.Close()

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault: fv,
		Accounts: []AccountTarget{
			{
				AccountID:  "flow-alice",
				BaseURL:    aliceSrv.URL,
				HTTPClient: aliceSrv.Client(),
			},
			{
				AccountID:        "flow-bob",
				BaseURL:          bobSrv.URL,
				RotateCookiesURL: bobSrv.URL + "/RotateCookies",
				HTTPClient:       bobSrv.Client(),
			},
		},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	results := mgr.RotateDue(context.Background())
	if len(results) != 2 {
		t.Fatalf("expected 2 rotation results, got %d: %+v", len(results), results)
	}
	for _, res := range results {
		if res.Err != nil || !res.Updated || res.Status != RotationStatusHealthy {
			t.Fatalf("unexpected rotation result: %+v", res)
		}
		if !res.NextAttemptAt.Equal(t1.Add(DefaultRotateInterval)) {
			t.Fatalf("expected NextAttemptAt=%v, got %v", t1.Add(DefaultRotateInterval), res.NextAttemptAt)
		}
	}
	if !bobRotateCalled.Load() {
		t.Fatal("expected POST /RotateCookies to be called for bob")
	}
	seenBobCookie, _ := bobProjectsSeen.Load().(string)
	if !strings.Contains(seenBobCookie, "__Secure-1PSIDTS="+newPSIDTS2) {
		t.Fatalf("expected /projects to receive rotated __Secure-1PSIDTS from /RotateCookies, got %q", seenBobCookie)
	}

	rawDisk, err := os.ReadFile(vaultPath)
	if err != nil {
		t.Fatalf("read vault.enc: %v", err)
	}
	for _, secret := range []string{oldOSID1, newOSID1, oldOSID2, newOSID2, newPSIDTS2} {
		if strings.Contains(string(rawDisk), secret) {
			t.Fatalf("vault.enc leaked plaintext cookie %q", secret)
		}
	}

	hdrAlice, recAlice, err := mgr.CookieHeaderForAccount(context.Background(), "flow-alice", "https://flow.google.com/projects")
	if err != nil {
		t.Fatalf("CookieHeaderForAccount alice: %v", err)
	}
	if !strings.Contains(hdrAlice, "__Secure-OSID="+newOSID1) || !recAlice.CreatedAt.Equal(t0) || !recAlice.UpdatedAt.Equal(t1) || recAlice.AccountID != "flow-alice" {
		t.Fatalf("unexpected alice rotated session: hdr=%q rec=%+v", hdrAlice, recAlice)
	}

	hdrBob, recBob, err := mgr.CookieHeaderForAccount(context.Background(), "flow-bob", "https://flow.google.com/projects")
	if err != nil {
		t.Fatalf("CookieHeaderForAccount bob: %v", err)
	}
	if !strings.Contains(hdrBob, "__Secure-OSID="+newOSID2) || !strings.Contains(hdrBob, "__Secure-1PSIDTS="+newPSIDTS2) || !recBob.CreatedAt.Equal(t0) {
		t.Fatalf("unexpected bob rotated session: hdr=%q rec=%+v", hdrBob, recBob)
	}
}

func TestSessionManagerExponentialBackoffAndRecovery(t *testing.T) {
	t.Parallel()

	t.Run("deterministic_clock_backoff_progression_and_vault_preserved", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		t0 := time.Date(2026, 4, 20, 12, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		current := t0
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return current
		}
		advance := func(d time.Duration) {
			mu.Lock()
			current = current.Add(d)
			mu.Unlock()
		}

		origOSID := "orig_osid_backoff_111111"
		newOSID := "fresh_osid_recovered_222222"
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "backoff@example.com",
			AccountID: "flow-backoff",
			Cookies:   testFlowCookies(origOSID, "sid_backoff_111111", t0.Add(48*time.Hour).Unix()),
		}, t0); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		var attempt atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := attempt.Add(1)
			switch n {
			case 1:
				w.WriteHeader(http.StatusServiceUnavailable)
			case 2:
				w.WriteHeader(http.StatusTooManyRequests)
			case 3:
				w.WriteHeader(http.StatusBadGateway)
			default:
				http.SetCookie(w, &http.Cookie{
					Name:     "__Secure-OSID",
					Value:    newOSID,
					Path:     "/",
					Secure:   true,
					HttpOnly: true,
					MaxAge:   3600,
				})
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(testFlowHTML("backoff@example.com")))
			}
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Interval:       30 * time.Minute,
			InitialBackoff: 1 * time.Minute,
			MaxBackoff:     30 * time.Minute,
			Now:            clock,
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		res1 := mgr.RotateDue(context.Background())
		if len(res1) != 1 || res1[0].Status != RotationStatusBackingOff || !errors.Is(res1[0].Err, ErrTransient) {
			t.Fatalf("unexpected failure 1 result: %+v", res1)
		}
		if got := mgr.NextWakeup(clock()); got != 1*time.Minute {
			t.Fatalf("expected NextWakeup=1m after 1st failure, got %v", got)
		}

		advance(30 * time.Second)
		if skipped := mgr.RotateDue(context.Background()); len(skipped) != 0 {
			t.Fatalf("expected RotateDue before backoff expiry to skip, got %+v", skipped)
		}
		if attempt.Load() != 1 {
			t.Fatalf("expected 1 upstream attempt before backoff elapsed, got %d", attempt.Load())
		}

		advance(30 * time.Second)
		res2 := mgr.RotateDue(context.Background())
		if len(res2) != 1 || res2[0].Status != RotationStatusBackingOff {
			t.Fatalf("unexpected failure 2 result: %+v", res2)
		}
		if got := mgr.NextWakeup(clock()); got != 2*time.Minute {
			t.Fatalf("expected NextWakeup=2m after 2nd failure, got %v", got)
		}

		advance(2 * time.Minute)
		res3 := mgr.RotateDue(context.Background())
		if len(res3) != 1 || res3[0].Status != RotationStatusBackingOff {
			t.Fatalf("unexpected failure 3 result: %+v", res3)
		}
		if got := mgr.NextWakeup(clock()); got != 4*time.Minute {
			t.Fatalf("expected NextWakeup=4m after 3rd failure, got %v", got)
		}

		recBeforeRecovery, err := LoadSessionByEmail(mv, "backoff@example.com")
		if err != nil {
			t.Fatalf("LoadSessionByEmail: %v", err)
		}
		if !strings.Contains(CookieHeaderForURL(recBeforeRecovery.Cookies, flowValidationURL, clock()), "__Secure-OSID="+origOSID) {
			t.Fatalf("transient failures must not overwrite vault cookies: %+v", recBeforeRecovery.Cookies)
		}

		advance(4 * time.Minute)
		res4 := mgr.RotateDue(context.Background())
		if len(res4) != 1 || res4[0].Err != nil || res4[0].Status != RotationStatusHealthy || !res4[0].Updated {
			t.Fatalf("unexpected recovery result: %+v", res4)
		}
		states := mgr.States()
		if len(states) != 1 || states[0].ConsecutiveFailures != 0 || states[0].Status != RotationStatusHealthy || states[0].LastError != "" {
			t.Fatalf("expected reset healthy state after recovery, got %+v", states)
		}
		if got := mgr.NextWakeup(clock()); got != 30*time.Minute {
			t.Fatalf("expected NextWakeup=30m after recovery, got %v", got)
		}
	})

	t.Run("run_loop_retries_on_backoff_and_recovers", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		now := time.Now().UTC()
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "loop@example.com",
			AccountID: "flow-loop",
			Cookies:   testFlowCookies("loop_osid_old_1111", "loop_sid_1111", now.Add(48*time.Hour).Unix()),
		}, now); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		var calls atomic.Int32
		recoveredCh := make(chan struct{}, 1)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			n := calls.Add(1)
			if n <= 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-OSID",
				Value:    "loop_osid_new_2222",
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
				MaxAge:   3600,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("loop@example.com")))
			select {
			case recoveredCh <- struct{}{}:
			default:
			}
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Interval:       25 * time.Millisecond,
			InitialBackoff: 10 * time.Millisecond,
			MaxBackoff:     20 * time.Millisecond,
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			mgr.Run(ctx)
		}()

		select {
		case <-recoveredCh:
		case <-time.After(3 * time.Second):
			cancel()
			<-done
			t.Fatalf("timed out waiting for Run loop backoff recovery; calls=%d", calls.Load())
		}

		persistDeadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(persistDeadline) {
			rec, loadErr := LoadSessionByEmail(mv, "loop@example.com")
			if loadErr == nil && strings.Contains(CookieHeaderForURL(rec.Cookies, flowValidationURL, time.Now().UTC()), "__Secure-OSID=loop_osid_new_2222") {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}

		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Run loop did not stop promptly on context cancellation")
		}

		rec, err := LoadSessionByEmail(mv, "loop@example.com")
		if err != nil {
			t.Fatalf("LoadSessionByEmail: %v", err)
		}
		if !strings.Contains(CookieHeaderForURL(rec.Cookies, flowValidationURL, time.Now().UTC()), "__Secure-OSID=loop_osid_new_2222") {
			t.Fatalf("expected rotated cookie saved by Run loop, got %+v", rec.Cookies)
		}
	})
}

func TestSessionManagerConcurrentReimportCASSafetyAndDeletedAccount(t *testing.T) {
	t.Parallel()

	t.Run("concurrent_reimport_not_clobbered", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		t0 := time.Date(2026, 4, 20, 18, 0, 0, 0, time.UTC)
		tReimport := t0.Add(2 * time.Minute)
		tRotateDone := t0.Add(3 * time.Minute)

		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "cas@example.com",
			AccountID: "flow-cas",
			Cookies:   testFlowCookies("cas_osid_v1_111111", "cas_sid_v1_111111", t0.Add(24*time.Hour).Unix()),
		}, t0); err != nil {
			t.Fatalf("SaveSession v1: %v", err)
		}

		entered := make(chan struct{}, 1)
		release := make(chan struct{})
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			entered <- struct{}{}
			<-release
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-OSID",
				Value:    "cas_osid_stale_rotation_999999",
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
				MaxAge:   3600,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("cas@example.com")))
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Now:            func() time.Time { return tRotateDone },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		rotDone := make(chan []RotationResult, 1)
		go func() {
			rotDone <- mgr.RotateDue(context.Background())
		}()

		<-entered

		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "cas@example.com",
			AccountID: "flow-cas",
			Cookies:   testFlowCookies("cas_osid_reimported_fresh_222222", "cas_sid_v2_222222", tReimport.Add(24*time.Hour).Unix()),
		}, tReimport); err != nil {
			close(release)
			t.Fatalf("SaveSession reimport: %v", err)
		}

		close(release)
		res := <-rotDone
		if len(res) != 1 || res[0].Err != nil || res[0].Updated {
			t.Fatalf("expected CAS conflict to yield Updated=false without error, got %+v", res)
		}

		rec, err := LoadSessionByEmail(mv, "cas@example.com")
		if err != nil {
			t.Fatalf("LoadSessionByEmail: %v", err)
		}
		if !strings.Contains(CookieHeaderForURL(rec.Cookies, flowValidationURL, tRotateDone), "cas_osid_reimported_fresh_222222") {
			t.Fatalf("stale rotation clobbered concurrent re-import: %+v", rec.Cookies)
		}
	})

	t.Run("deleted_account_not_resurrected", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		t0 := time.Date(2026, 4, 20, 19, 0, 0, 0, time.UTC)
		vk, _, err := SaveSession(mv, SessionRecord{
			Email:     "deleted@example.com",
			AccountID: "flow-del",
			Cookies:   testFlowCookies("del_osid_11111111", "del_sid_11111111", t0.Add(24*time.Hour).Unix()),
		}, t0)
		if err != nil {
			t.Fatalf("SaveSession: %v", err)
		}
		if err := mv.Delete(vk); err != nil {
			t.Fatalf("Delete: %v", err)
		}

		saved, err := SaveRotatedSession(mv, vk, t0, SessionRecord{
			Email:   "deleted@example.com",
			Cookies: testFlowCookies("resurrected_osid_9999", "del_sid_11111111", t0.Add(24*time.Hour).Unix()),
		}, t0.Add(time.Minute))
		if err != nil || saved {
			t.Fatalf("expected SaveRotatedSession on deleted key to return (false, nil), got (%v, %v)", saved, err)
		}
		if _, err := LoadSessionByEmail(mv, "deleted@example.com"); !errors.Is(err, vault.ErrSecretNotFound) {
			t.Fatalf("deleted account was resurrected: err=%v", err)
		}
	})
}

func TestSessionManagerDisabledAccountAndSecretHygiene(t *testing.T) {
	t.Parallel()

	t.Run("disabled_account_skipped", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		now := time.Date(2026, 4, 20, 20, 0, 0, 0, time.UTC)
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "disabled@example.com",
			AccountID: "flow-disabled",
			Cookies:   testFlowCookies("dis_osid_11111111", "dis_sid_11111111", now.Add(24*time.Hour).Unix()),
		}, now); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(testFlowHTML("disabled@example.com")))
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Accounts: []AccountTarget{
				{AccountID: "flow-disabled", Disabled: true},
			},
			Now: func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		if res := mgr.RotateDue(context.Background()); len(res) != 0 {
			t.Fatalf("expected disabled account skipped in RotateDue, got %+v", res)
		}
		if res := mgr.RotateAll(context.Background()); len(res) != 0 {
			t.Fatalf("expected disabled account skipped in RotateAll, got %+v", res)
		}
		if hits.Load() != 0 {
			t.Fatalf("expected 0 upstream hits for disabled account, got %d", hits.Load())
		}
	})

	t.Run("proxy_password_and_cookie_scrubbed_from_errors_and_state", func(t *testing.T) {
		mv := newTestMemoryVault(t)
		proxyPass := "UltraSecretProxyPass98765"
		_, err := NewSessionManager(SessionManagerConfig{
			Vault: mv,
			Accounts: []AccountTarget{
				{AccountID: "flow-bad-proxy", ProxyURL: "ftp://alice:" + proxyPass + "@proxy.example.com:8080"},
			},
		})
		if !errors.Is(err, ErrInvalidProxy) {
			t.Fatalf("expected ErrInvalidProxy, got %v", err)
		}
		if strings.Contains(err.Error(), proxyPass) {
			t.Fatalf("NewSessionManager leaked proxy password: %v", err)
		}

		cookieSecret := "UltraSecretFlowOSID12345678"
		now := time.Date(2026, 4, 20, 21, 0, 0, 0, time.UTC)
		if _, _, err := SaveSession(mv, SessionRecord{
			Email:     "scrub@example.com",
			AccountID: "flow-scrub",
			Cookies:   testFlowCookies(cookieSecret, "sid_scrub_11111111", now.Add(24*time.Hour).Unix()),
		}, now); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		leakyClient := &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return nil, errors.New("dial failed with cookie " + cookieSecret + " and proxy http://u:" + proxyPass + "@p:80")
			}),
		}

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: "https://flow.google.com",
			HTTPClient:     leakyClient,
			Now:            func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		results := mgr.RotateDue(context.Background())
		if len(results) != 1 || results[0].Err == nil {
			t.Fatalf("expected 1 failed rotation result, got %+v", results)
		}
		if strings.Contains(results[0].Err.Error(), cookieSecret) || strings.Contains(results[0].Err.Error(), proxyPass) {
			t.Fatalf("rotation result Err leaked secret material: %v", results[0].Err)
		}
		states := mgr.States()
		if len(states) != 1 {
			t.Fatalf("expected 1 state, got %d", len(states))
		}
		if strings.Contains(states[0].LastError, cookieSecret) || strings.Contains(states[0].LastError, proxyPass) {
			t.Fatalf("state LastError leaked secret material: %q", states[0].LastError)
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}
