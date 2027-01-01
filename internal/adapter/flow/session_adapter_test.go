package flow

import (
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestAdapterUsesRotatedCookiesFromSessionManager(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	t0 := time.Date(2026, 4, 21, 10, 0, 0, 0, time.UTC)
	now := t0

	oldOSID := "adapter_old_osid_11111111"
	newOSID := "adapter_new_osid_22222222"
	if _, _, err := SaveSession(v, SessionRecord{
		Email:     "alice@example.com",
		AccountID: "flow-1",
		Cookies:   testFlowCookies(oldOSID, "adapter_sid_11111111", t0.Add(24*time.Hour).Unix()),
	}, t0); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	var (
		mu              sync.Mutex
		seenGenCookies  []string
		rotateServedNew atomic.Bool
	)
	projectUUID := uuid.NewString()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if !rotateServedNew.Swap(true) {
				http.SetCookie(w, &http.Cookie{
					Name:     "__Secure-OSID",
					Value:    newOSID,
					Path:     "/",
					Secure:   true,
					HttpOnly: true,
					MaxAge:   3600,
				})
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"998877","SNlM0e":"at-rotated-1","oPEP7c":"alice@example.com"};</script></body></html>`))
			return
		}
		mu.Lock()
		seenGenCookies = append(seenGenCookies, r.Header.Get("Cookie"))
		mu.Unlock()

		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			imgURL := srv.URL + "/image/rotated-ok.png"
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault:          v,
		DefaultBaseURL: srv.URL,
		HTTPClient:     srv.Client(),
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	now = t0.Add(30 * time.Minute)
	res := mgr.RotateDue(ctx)
	if len(res) != 1 || res[0].Err != nil || !res[0].Updated {
		t.Fatalf("RotateDue failed: %+v", res)
	}

	adp, err := New(ctx, Config{
		BaseURL:    srv.URL,
		Vault:      v,
		Sessions:   mgr,
		Accounts:   map[string]AccountConfig{"flow-1": {BaseURL: srv.URL}},
		Captcha:    &stubCaptchaSolver{},
		HTTPClient: srv.Client(),
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prepared, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "idem-rot-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "a lighthouse",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	receipt, err := adp.Submit(ctx, prepared)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if receipt.UpstreamJobID == "" {
		t.Fatal("expected non-empty upstream job ID")
	}

	mu.Lock()
	defer mu.Unlock()
	if len(seenGenCookies) == 0 {
		t.Fatal("expected batchexecute RPC calls")
	}
	for _, hdr := range seenGenCookies {
		if !strings.Contains(hdr, "__Secure-OSID="+newOSID) {
			t.Fatalf("expected rotated __Secure-OSID in generation request, got %q", hdr)
		}
	}
}

func TestAdapterDoesNotBlockOnStuckRotationOrBackoff(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	now := time.Date(2026, 4, 21, 11, 0, 0, 0, time.UTC)

	if _, _, err := SaveSession(v, SessionRecord{
		Email:     "nb@example.com",
		AccountID: "flow-nb",
		Cookies:   testFlowCookies("nb_gen_osid_111111", "nb_gen_sid_111111", now.Add(24*time.Hour).Unix()),
	}, now); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	rotEntered := make(chan struct{}, 1)
	rotRelease := make(chan struct{})
	rotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case rotEntered <- struct{}{}:
		default:
		}
		<-rotRelease
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer rotSrv.Close()

	projectUUID := uuid.NewString()
	var genSrv *httptest.Server
	genSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"111222","SNlM0e":"at-nb-1","oPEP7c":"nb@example.com"};</script></body></html>`))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			imgURL := genSrv.URL + "/image/nb-ok.png"
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer genSrv.Close()

	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault:          v,
		DefaultBaseURL: rotSrv.URL,
		HTTPClient:     rotSrv.Client(),
		Now:            func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	adp, err := New(ctx, Config{
		BaseURL:    genSrv.URL,
		Vault:      v,
		Sessions:   mgr,
		Accounts:   map[string]AccountConfig{"flow-nb": {BaseURL: genSrv.URL}},
		Captcha:    &stubCaptchaSolver{},
		HTTPClient: genSrv.Client(),
		Clock:      func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	rotDone := make(chan []RotationResult, 1)
	go func() {
		rotDone <- mgr.RotateDue(ctx)
	}()
	<-rotEntered

	genDone := make(chan error, 1)
	go func() {
		prep, prepErr := adp.Prepare(ctx, "flow-nb", domain.JobSpec{
			IdempotencyKey: "idem-nb-inflight",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "fast mountain",
		})
		if prepErr != nil {
			genDone <- prepErr
			return
		}
		_, subErr := adp.Submit(ctx, prep)
		genDone <- subErr
	}()

	select {
	case err := <-genDone:
		if err != nil {
			close(rotRelease)
			t.Fatalf("generation failed while rotation was in flight: %v", err)
		}
	case <-time.After(2 * time.Second):
		close(rotRelease)
		t.Fatal("generation blocked on in-flight background rotation")
	}

	close(rotRelease)
	rotRes := <-rotDone
	if len(rotRes) != 1 || rotRes[0].Status != RotationStatusBackingOff {
		t.Fatalf("expected backing_off after 503, got %+v", rotRes)
	}

	prep2, err := adp.Prepare(ctx, "flow-nb", domain.JobSpec{
		IdempotencyKey: "idem-nb-backoff",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "second image during backoff",
	})
	if err != nil {
		t.Fatalf("Prepare during backoff: %v", err)
	}
	if _, err := adp.Submit(ctx, prep2); err != nil {
		t.Fatalf("Submit during backoff: %v", err)
	}
}

func TestAdapterExpiryPropagationAndReimportSelfHealing(t *testing.T) {
	t.Parallel()

	t.Run("rotation_expiry_fails_prepare_before_captcha", func(t *testing.T) {
		ctx := t.Context()
		v := newTestVault(t)
		t0 := time.Date(2026, 4, 21, 12, 0, 0, 0, time.UTC)

		if _, _, err := SaveSession(v, SessionRecord{
			Email:     "exp@example.com",
			AccountID: "flow-exp",
			Cookies:   testFlowCookies("exp_osid_111111", "exp_sid_111111", t0.Add(24*time.Hour).Unix()),
		}, t0); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          v,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Now:            func() time.Time { return t0 },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		res := mgr.RotateDue(ctx)
		if len(res) != 1 || res[0].Status != RotationStatusExpired {
			t.Fatalf("expected RotationStatusExpired, got %+v", res)
		}

		captcha := &stubCaptchaSolver{}
		adp, err := New(ctx, Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Sessions:   mgr,
			Accounts:   map[string]AccountConfig{"flow-exp": {BaseURL: srv.URL}},
			Captcha:    captcha,
			HTTPClient: srv.Client(),
			Clock:      func() time.Time { return t0 },
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		_, err = adp.Prepare(ctx, "flow-exp", domain.JobSpec{
			IdempotencyKey: "idem-exp-1",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "sunset",
		})
		if !errors.Is(err, ErrSessionExpired) || !errors.Is(err, ErrUnauthorized) || !strings.Contains(err.Error(), "flow-login") {
			t.Fatalf("expected ErrSessionExpired+ErrUnauthorized asking for flow-login, got %v", err)
		}
		if captcha.calls.Load() != 0 {
			t.Fatalf("expected 0 captcha calls on expired session, got %d", captcha.calls.Load())
		}
	})

	t.Run("generation_401_marks_manager_expired_and_reimport_heals", func(t *testing.T) {
		ctx := t.Context()
		v := newTestVault(t)
		t0 := time.Date(2026, 4, 21, 13, 0, 0, 0, time.UTC)
		now := t0

		if _, _, err := SaveSession(v, SessionRecord{
			Email:     "heal@example.com",
			AccountID: "flow-heal",
			Cookies:   testFlowCookies("stale_osid_111111", "stale_sid_111111", t0.Add(24*time.Hour).Unix()),
		}, t0); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		projectUUID := uuid.NewString()
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.Contains(r.Header.Get("Cookie"), "stale_osid_111111") {
				http.SetCookie(w, &http.Cookie{Name: "AEC", Value: "ignored-on-401", Path: "/", Secure: true})
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"776655","SNlM0e":"at-heal-1","oPEP7c":"heal@example.com"};</script></body></html>`))
				return
			}
			rpcID, _, _ := decodeBatchExecuteArg(t, r)
			switch rpcID {
			case rpcCreateProject:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
			case rpcGenerateImage:
				imgURL := fmt.Sprintf("%s/image/healed.png", srv.URL)
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
			default:
				http.Error(w, "unknown rpc", http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		mgr, err := NewSessionManager(SessionManagerConfig{
			Vault:          v,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
			Now:            func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		adp, err := New(ctx, Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Sessions:   mgr,
			Accounts:   map[string]AccountConfig{"flow-heal": {BaseURL: srv.URL}},
			Captcha:    &stubCaptchaSolver{},
			HTTPClient: srv.Client(),
			Clock:      func() time.Time { return now },
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		prep1, err := adp.Prepare(ctx, "flow-heal", domain.JobSpec{
			IdempotencyKey: "idem-heal-1",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "before reimport",
		})
		if err != nil {
			t.Fatalf("Prepare 1: %v", err)
		}
		_, err = adp.Submit(ctx, prep1)
		if !errors.Is(err, ErrSessionExpired) || !errors.Is(err, ErrUnauthorized) || !strings.Contains(err.Error(), "flow-login") {
			t.Fatalf("expected ErrSessionExpired+ErrUnauthorized on upstream 401, got %v", err)
		}

		states := mgr.States()
		if len(states) != 1 || states[0].Status != RotationStatusExpired {
			t.Fatalf("expected SessionManager marked expired after generation 401, got %+v", states)
		}

		if _, err := adp.Prepare(ctx, "flow-heal", domain.JobSpec{
			IdempotencyKey: "idem-heal-blocked",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "should fail early",
		}); !errors.Is(err, ErrSessionExpired) {
			t.Fatalf("expected subsequent Prepare to fail early with ErrSessionExpired, got %v", err)
		}

		now = t0.Add(2 * time.Minute)
		if _, _, err := SaveSession(v, SessionRecord{
			Email:     "heal@example.com",
			AccountID: "flow-heal",
			Cookies:   testFlowCookies("fresh_osid_222222", "fresh_sid_222222", now.Add(24*time.Hour).Unix()),
		}, now); err != nil {
			t.Fatalf("re-import SaveSession: %v", err)
		}

		prep2, err := adp.Prepare(ctx, "flow-heal", domain.JobSpec{
			IdempotencyKey: "idem-heal-2",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "after reimport",
		})
		if err != nil {
			t.Fatalf("Prepare after re-import failed: %v", err)
		}
		receipt, err := adp.Submit(ctx, prep2)
		if err != nil {
			t.Fatalf("Submit after re-import failed: %v", err)
		}
		if receipt.UpstreamJobID == "" {
			t.Fatal("expected non-empty job ID after re-import recovery")
		}
	})
}
