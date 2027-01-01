package flow

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func newTestVault(t *testing.T) vault.Vault {
	t.Helper()
	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 1)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	return v
}

func seedFlowSession(t *testing.T, v vault.Vault, accountID, email string) {
	t.Helper()
	now := time.Now().UTC()
	cookies := []StoredCookie{
		{
			Name:     "__Secure-OSID",
			Value:    "secret-osid-" + accountID + "-998877",
			Domain:   flowCookieHost,
			HostOnly: true,
			Path:     "/",
			Secure:   true,
			Expires:  now.Add(24 * time.Hour).Unix(),
		},
		{
			Name:    "SID",
			Value:   "secret-sid-" + accountID + "-665544",
			Domain:  googleCookieDomain,
			Path:    "/",
			Secure:  true,
			Expires: now.Add(24 * time.Hour).Unix(),
		},
	}
	if _, _, err := SaveSession(v, SessionRecord{
		Email:     email,
		AccountID: accountID,
		Cookies:   cookies,
	}, now); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
}

func batchExecuteBody(frames ...[]any) string {
	outer, _ := json.Marshal(frames)
	return ")]}'\n\n" + fmt.Sprintf("%d\n%s\n", len(outer), string(outer))
}

func wrbFrame(rpcID string, payload any) []any {
	raw, _ := json.Marshal(payload)
	return []any{"wrb.fr", rpcID, string(raw), nil, nil, nil, "generic"}
}

func bootstrapHTML(bl, sid, at string) string {
	return fmt.Sprintf(
		`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"%s","FdrFJe":"%s","SNlM0e":"%s","oPEP7c":"user@example.com"};</script></body></html>`,
		bl, sid, at,
	)
}

func decodeBatchExecuteArg(t *testing.T, r *http.Request) (rpcID string, arg []any, at string) {
	t.Helper()
	rawBody, err := io.ReadAll(r.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	vals, err := url.ParseQuery(string(rawBody))
	if err != nil {
		t.Fatalf("parse form: %v", err)
	}
	at = vals.Get("at")
	var envelope [][][]any
	if err := json.Unmarshal([]byte(vals.Get("f.req")), &envelope); err != nil {
		t.Fatalf("unmarshal f.req: %v (%s)", err, vals.Get("f.req"))
	}
	rpcID, _ = envelope[0][0][0].(string)
	argStr, _ := envelope[0][0][1].(string)
	if err := json.Unmarshal([]byte(argStr), &arg); err != nil {
		t.Fatalf("unmarshal arg: %v (%s)", err, argStr)
	}
	return rpcID, arg, at
}

type stubCaptchaSolver struct {
	fn    func(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error)
	calls atomic.Int32
}

func (s *stubCaptchaSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	s.calls.Add(1)
	if s.fn != nil {
		return s.fn(ctx, req)
	}
	return CaptchaSolution{Token: "stub-recaptcha-token-123", UserAgent: "TestUA/1.0"}, nil
}

func TestProjectReuseAcrossRequestsAndAdapterRestart(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "flow.db")
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "alice@example.com")

	projectUUID := uuid.NewString()
	var createProjCalls atomic.Int32
	var genCalls atomic.Int32
	var seenProjectIDs []string
	var mu sync.Mutex

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "123456789", "at-token-1")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			createProjCalls.Add(1)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			n := genCalls.Add(1)
			if clientCtx, ok := arg[3].([]any); ok && len(clientCtx) > 5 {
				if pid, ok := clientCtx[5].(string); ok {
					mu.Lock()
					seenProjectIDs = append(seenProjectIDs, pid)
					mu.Unlock()
				}
			}
			imgURL := fmt.Sprintf("%s/image/img-%d.png", srv.URL, n)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case rpcUpsampleImage2K4K:
			mediaID, _ := arg[0].(string)
			imgURL := fmt.Sprintf("%s/image/%s-upsampled.png", srv.URL, mediaID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaID, imgURL}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	newAdapter := func() *Adapter {
		t.Helper()
		adp, err := New(ctx, Config{
			BaseURL:     srv.URL,
			Vault:       v,
			JournalPath: dbPath,
			Accounts:    map[string]AccountConfig{"flow-1": {}},
			Captcha:     &stubCaptchaSolver{},
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		return adp
	}

	adp1 := newAdapter()
	for i := 1; i <= 2; i++ {
		spec := domain.JobSpec{
			IdempotencyKey: fmt.Sprintf("idem-proj-%d", i),
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         fmt.Sprintf("sunset %d", i),
		}
		prep, err := adp1.Prepare(ctx, "flow-1", spec)
		if err != nil {
			t.Fatalf("Prepare %d: %v", i, err)
		}
		receipt, err := adp1.Submit(ctx, prep)
		if err != nil {
			t.Fatalf("Submit %d: %v", i, err)
		}
		st, err := adp1.Poll(ctx, receipt)
		if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
			t.Fatalf("Poll %d unexpected: status=%+v err=%v", i, st, err)
		}
	}
	if err := adp1.Close(); err != nil {
		t.Fatalf("adp1.Close: %v", err)
	}

	// Simulate adapter restart using the same SQLite DB.
	adp2 := newAdapter()
	defer func() { _ = adp2.Close() }()

	spec3 := domain.JobSpec{
		IdempotencyKey: "idem-proj-3",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-2k",
		Prompt:         "sunset 3",
	}
	prep3, err := adp2.Prepare(ctx, "flow-1", spec3)
	if err != nil {
		t.Fatalf("Prepare 3: %v", err)
	}
	if _, err := adp2.Submit(ctx, prep3); err != nil {
		t.Fatalf("Submit 3: %v", err)
	}

	if createProjCalls.Load() != 1 {
		t.Fatalf("expected jHPbke CreateProject called exactly once across requests and restart, got %d", createProjCalls.Load())
	}
	if genCalls.Load() != 3 {
		t.Fatalf("expected 3 ogiZ0b calls, got %d", genCalls.Load())
	}
	for idx, pid := range seenProjectIDs {
		if pid != projectUUID {
			t.Fatalf("gen call %d used project %q, want %q", idx, pid, projectUUID)
		}
	}
}

func TestImageGenerationInlineFallbackXSRFAndCookieRotation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "bob@example.com")

	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	var ogiCalls atomic.Int32
	var as29sCalls atomic.Int32
	var captured2KReqLen int
	var captured2KLastVal float64

	var bootstrapCalls atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			if bootstrapCalls.Add(1) == 1 {
				http.SetCookie(w, &http.Cookie{
					Name:   "__Secure-OSID",
					Value:  "rotated-osid-from-bootstrap-777",
					Domain: flowCookieHost,
					Path:   "/",
					Secure: true,
				})
			}
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "-987654321", "at-old")))
			return
		}
		rpcID, arg, at := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			n := ogiCalls.Add(1)
			if n == 1 && at == "at-old" {
				_, _ = w.Write([]byte(batchExecuteBody([]any{"xsrf", "at-refreshed"})))
				return
			}
			if at != "at-refreshed" {
				http.Error(w, "expected refreshed xsrf token", http.StatusBadRequest)
				return
			}
			reqs, _ := arg[1].([]any)
			reqItem, _ := reqs[0].([]any)
			captured2KReqLen = len(reqItem)
			if len(reqItem) > 0 {
				captured2KLastVal, _ = reqItem[len(reqItem)-1].(float64)
			}
			http.SetCookie(w, &http.Cookie{
				Name:   "__Secure-OSID",
				Value:  "rotated-osid-from-rpc-888",
				Domain: flowCookieHost,
				Path:   "/",
				Secure: true,
			})
			// Return mediaUUID without inline URL to exercise as29s fallback.
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, nil}}}))))
		case rpcUpsampleImage2K4K:
			as29sCalls.Add(1)
			resolvedURL := srv.URL + "/image/" + mediaUUID + ".png"
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaUUID, resolvedURL}))))
		case rpcResolveMedia:
			as29sCalls.Add(1)
			resolvedURL := srv.URL + "/image/" + mediaUUID + ".png"
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{mediaUUID, resolvedURL}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:  srv.URL,
		Vault:    v,
		Accounts: map[string]AccountConfig{"flow-1": {}},
		Captcha:  &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	spec := domain.JobSpec{
		IdempotencyKey: "idem-xsrf-as29s",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "cyberpunk street",
		Resolution:     "2k",
		AspectRatio:    "4:3",
	}
	prep, err := adp.Prepare(ctx, "flow-1", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	receipt, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	status, err := adp.Poll(ctx, receipt)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	wantURL := srv.URL + "/image/" + mediaUUID + ".png"
	if status.Phase != domain.PhaseSucceeded || len(status.MediaURLs) != 1 || status.MediaURLs[0] != wantURL {
		t.Fatalf("unexpected status: %+v", status)
	}
	if ogiCalls.Load() != 2 {
		t.Fatalf("expected 2 ogiZ0b calls (initial + XSRF retry), got %d", ogiCalls.Load())
	}
	if as29sCalls.Load() != 1 {
		t.Fatalf("expected 1 upsample call (SPrCad), got %d", as29sCalls.Load())
	}
	if captured2KReqLen != 18 || captured2KLastVal != 2 {
		t.Fatalf("expected 2K request length=18 with trailing 2, got len=%d last=%v", captured2KReqLen, captured2KLastVal)
	}

	// Verify rotated cookie was saved back to Vault.
	sess, err := LoadSession(v, "flow-1", "")
	if err != nil {
		t.Fatalf("LoadSession: %v", err)
	}
	var gotOSID string
	for _, c := range sess.Cookies {
		if c.Name == "__Secure-OSID" {
			gotOSID = c.Value
		}
	}
	if gotOSID != "rotated-osid-from-rpc-888" {
		t.Fatalf("expected rotated cookie persisted in vault, got %q", gotOSID)
	}
}

func TestErrorClassificationAndSecretHygiene(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	projectUUID := uuid.NewString()

	cases := []struct {
		name      string
		rpcStatus int
		rpcBody   string
		wantErr   error
		wantCode  string
	}{
		{
			name:      "http_401_unauthorized",
			rpcStatus: http.StatusUnauthorized,
			rpcBody:   "unauthorized cookie secret-osid-flow-1-998877",
			wantErr:   ErrUnauthorized,
			wantCode:  "flow_unauthorized",
		},
		{
			name:      "rpc_code_16_unauthenticated",
			rpcStatus: http.StatusOK,
			rpcBody:   batchExecuteBody([]any{"wrb.fr", rpcGenerateImage, nil, nil, nil, []any{16, "UNAUTHENTICATED"}, "generic"}),
			wantErr:   ErrUnauthorized,
			wantCode:  "flow_unauthorized",
		},
		{
			name:      "http_402_insufficient_quota",
			rpcStatus: http.StatusPaymentRequired,
			rpcBody:   "insufficient credits",
			wantErr:   ErrInsufficientQuota,
			wantCode:  "flow_insufficient_quota",
		},
		{
			name:      "http_429_rate_limited",
			rpcStatus: http.StatusTooManyRequests,
			rpcBody:   "too many requests",
			wantErr:   ErrRateLimited,
			wantCode:  "flow_rate_limited",
		},
		{
			name:      "rpc_public_error_policy_rejection",
			rpcStatus: http.StatusOK,
			rpcBody:   batchExecuteBody([]any{"wrb.fr", rpcGenerateImage, nil, nil, nil, []any{3, nil, []any{[]any{"type.googleapis.com/google.rpc.ErrorInfo", []any{"PUBLIC_ERROR_UNSAFE_GENERATION"}}}}, "generic"}),
			wantErr:   ErrBadRequest,
			wantCode:  "flow_bad_request",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := newTestVault(t)
			seedFlowSession(t, v, "flow-1", "carol@example.com")
			captchaSecret := "secret-captcha-token-abc123"
			proxySecret := "SuperSecretProxyPass4455"

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "111", "at-1")))
					return
				}
				rpcID, _, _ := decodeBatchExecuteArg(t, r)
				if rpcID == rpcCreateProject {
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
					return
				}
				w.WriteHeader(tc.rpcStatus)
				if tc.rpcStatus >= 400 {
					_, _ = w.Write([]byte(tc.rpcBody + " " + captchaSecret + " " + proxySecret))
				} else {
					body := strings.ReplaceAll(tc.rpcBody, "UNAUTHENTICATED", "UNAUTHENTICATED "+captchaSecret+" "+proxySecret)
					body = strings.ReplaceAll(body, "PUBLIC_ERROR_UNSAFE_GENERATION", "PUBLIC_ERROR_UNSAFE_GENERATION "+captchaSecret+" "+proxySecret)
					_, _ = w.Write([]byte(body))
				}
			}))
			defer srv.Close()

			proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fwdReq, reqErr := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
				if reqErr != nil {
					http.Error(w, reqErr.Error(), http.StatusBadGateway)
					return
				}
				for k, vals := range r.Header {
					if strings.EqualFold(k, "Proxy-Authorization") || strings.EqualFold(k, "Proxy-Connection") {
						continue
					}
					for _, val := range vals {
						fwdReq.Header.Add(k, val)
					}
				}
				resp, doErr := srv.Client().Do(fwdReq)
				if doErr != nil {
					http.Error(w, doErr.Error(), http.StatusBadGateway)
					return
				}
				defer func() { _ = resp.Body.Close() }()
				for k, vals := range resp.Header {
					for _, val := range vals {
						w.Header().Add(k, val)
					}
				}
				w.WriteHeader(resp.StatusCode)
				_, _ = io.Copy(w, resp.Body)
			}))
			defer proxySrv.Close()
			proxyAddr := strings.TrimPrefix(proxySrv.URL, "http://")

			adp, err := New(ctx, Config{
				BaseURL:    srv.URL,
				Vault:      v,
				HTTPClient: srv.Client(),
				Accounts: map[string]AccountConfig{
					"flow-1": {ProxyURL: "http://alice:" + proxySecret + "@" + proxyAddr},
				},
				Captcha: &stubCaptchaSolver{
					fn: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
						return CaptchaSolution{Token: captchaSecret}, nil
					},
				},
			})
			if err != nil {
				t.Fatalf("flow.New: %v", err)
			}
			defer func() { _ = adp.Close() }()

			spec := domain.JobSpec{
				IdempotencyKey: "idem-err-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image",
				Prompt:         "test prompt",
			}
			prep, err := adp.Prepare(ctx, "flow-1", spec)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			_, err = adp.Submit(ctx, prep)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
			if errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
				t.Fatalf("explicit upstream rejection must not wrap ErrSubmitRejectedBeforeCommit")
			}
			for _, forbidden := range []string{"secret-osid-flow-1-998877", captchaSecret, proxySecret} {
				if strings.Contains(err.Error(), forbidden) {
					t.Fatalf("error leaked secret %q: %v", forbidden, err)
				}
			}

			st, recErr := adp.Reconcile(ctx, "flow-1", spec.IdempotencyKey)
			if recErr != nil {
				t.Fatalf("Reconcile after explicit rejection failed: %v", recErr)
			}
			if st.Phase != domain.PhaseFailed || st.ErrorCode != tc.wantCode {
				t.Fatalf("expected failed status with code %q, got %+v", tc.wantCode, st)
			}
			for _, forbidden := range []string{"secret-osid-flow-1-998877", captchaSecret, proxySecret} {
				if strings.Contains(st.ErrorText, forbidden) {
					t.Fatalf("journal ErrorText leaked secret %q: %s", forbidden, st.ErrorText)
				}
			}
		})
	}
}

func TestSubmitUncertainTimeoutAndJournalRestartRecovery(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "flow-journal.db")
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "dave@example.com")
	seedFlowSession(t, v, "flow-2", "eve@example.com")

	projectUUID := uuid.NewString()
	genStarted := make(chan struct{})
	releaseServer := make(chan struct{})

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "222", "at-2")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		if rpcID == rpcCreateProject {
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
			return
		}
		select {
		case <-genStarted:
		default:
			close(genStarted)
		}
		select {
		case <-r.Context().Done():
		case <-releaseServer:
		}
	}))
	defer func() {
		close(releaseServer)
		srv.Close()
	}()

	adp1, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		JournalPath:        dbPath,
		ImageSubmitTimeout: 80 * time.Millisecond,
		Accounts: map[string]AccountConfig{
			"flow-1": {},
			"flow-2": {},
		},
		Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New adp1: %v", err)
	}

	spec := domain.JobSpec{
		IdempotencyKey: "idem-timeout-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "timeout test",
	}
	prep, err := adp1.Prepare(ctx, "flow-1", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	_, submitErr := adp1.Submit(ctx, prep)
	if !errors.Is(submitErr, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain on timeout, got %v", submitErr)
	}
	if errors.Is(submitErr, adapter.ErrSubmitRejectedBeforeCommit) {
		t.Fatalf("timeout after dispatch must never wrap ErrSubmitRejectedBeforeCommit")
	}

	if _, recErr := adp1.Reconcile(ctx, "flow-1", spec.IdempotencyKey); !errors.Is(recErr, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain from Reconcile, got %v", recErr)
	}

	// Account affinity check: flow-2 cannot reconcile flow-1's idempotency key.
	if _, affErr := adp1.Reconcile(ctx, "flow-2", spec.IdempotencyKey); !errors.Is(affErr, ErrJournalAffinity) {
		t.Fatalf("expected ErrJournalAffinity for wrong account, got %v", affErr)
	}

	// Seed a completed record and an in_flight record directly in the same SQLite DB, then restart adapter.
	if err := adp1.journal.ClaimInFlight(ctx, "flow-1", "idem-completed-restart", "flow_job_done", projectUUID, "gemini-3.1-flash-image"); err != nil {
		t.Fatalf("ClaimInFlight completed: %v", err)
	}
	wantCompletedURL := srv.URL + "/image/recovered.png"
	if err := adp1.journal.MarkCompleted(ctx, "idem-completed-restart", "flow_job_done", []string{wantCompletedURL}); err != nil {
		t.Fatalf("MarkCompleted: %v", err)
	}
	if err := adp1.journal.ClaimInFlight(ctx, "flow-1", "idem-inflight-restart", "flow_job_inflight", projectUUID, "gemini-3.1-flash-image"); err != nil {
		t.Fatalf("ClaimInFlight inflight: %v", err)
	}
	if err := adp1.Close(); err != nil {
		t.Fatalf("adp1.Close: %v", err)
	}

	adp2, err := New(ctx, Config{
		BaseURL:     srv.URL,
		Vault:       v,
		JournalPath: dbPath,
		Accounts: map[string]AccountConfig{
			"flow-1": {},
			"flow-2": {},
		},
		Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New adp2: %v", err)
	}
	defer func() { _ = adp2.Close() }()

	st, err := adp2.Reconcile(ctx, "flow-1", "idem-completed-restart")
	if err != nil {
		t.Fatalf("Reconcile completed after restart: %v", err)
	}
	if st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 || st.MediaURLs[0] != wantCompletedURL {
		t.Fatalf("unexpected recovered completed status: %+v", st)
	}

	if _, err := adp2.Reconcile(ctx, "flow-1", "idem-inflight-restart"); !errors.Is(err, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain for in_flight after restart, got %v", err)
	}
	if _, err := adp2.Reconcile(ctx, "flow-1", "idem-timeout-1"); !errors.Is(err, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain for uncertain after restart, got %v", err)
	}
	if _, err := adp2.Reconcile(ctx, "flow-2", "idem-completed-restart"); !errors.Is(err, ErrJournalAffinity) {
		t.Fatalf("expected ErrJournalAffinity after restart, got %v", err)
	}
}
