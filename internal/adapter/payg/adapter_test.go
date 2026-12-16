package payg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type pipeAddr string

func (a pipeAddr) Network() string { return "pipe" }
func (a pipeAddr) String() string  { return string(a) }

type pipeListener struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		conns:  make(chan net.Conn, 64),
		closed: make(chan struct{}),
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *pipeListener) Addr() net.Addr {
	return pipeAddr("pipe.invalid:80")
}

func (l *pipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	c1, c2 := net.Pipe()
	select {
	case l.conns <- c2:
		return c1, nil
	case <-l.closed:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = c1.Close()
		_ = c2.Close()
		return nil, ctx.Err()
	}
}

func newTestServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
		srv := httptest.NewUnstartedServer(handler)
		srv.Listener = ln
		srv.Start()
		t.Cleanup(srv.Close)
		return srv, srv.Client()
	}

	pl := newPipeListener()
	srv := &httptest.Server{
		Listener: pl,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	srv.URL = "http://pipe.invalid"
	client := &http.Client{
		Transport: &http.Transport{
			DialContext: pl.DialContext,
		},
	}
	t.Cleanup(func() {
		client.CloseIdleConnections()
		srv.Close()
	})
	return srv, client
}

func newTestVault(t *testing.T, entries map[string]string) *vault.MemoryVault {
	t.Helper()
	key := []byte("01234567890123456789012345678901")
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault failed: %v", err)
	}
	for k, val := range entries {
		if err := v.Set(k, vault.NewSecretString(val)); err != nil {
			t.Fatalf("vault.Set(%q) failed: %v", k, err)
		}
	}
	return v
}

func defaultTestCaps() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:    []domain.MediaKind{domain.MediaImage},
		Models:        []string{"gpt-image-1", "seedream-3.0"},
		AspectRatios:  []string{"1:1", "16:9", "9:16"},
		Resolutions:   []string{"1k", "2k", "1024x1024"},
		MaxReferences: 2,
	}
}

func TestMetadataAndCapabilities(t *testing.T) {
	t.Parallel()

	v := newTestVault(t, nil)
	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
	})
	if a.Name() != DefaultProviderName {
		t.Fatalf("expected default name %q, got %q", DefaultProviderName, a.Name())
	}
	if a.Channel() != domain.ChannelOfficialAPI {
		t.Fatalf("expected channel %q, got %q", domain.ChannelOfficialAPI, a.Channel())
	}

	caps := a.Capabilities()
	if len(caps.Models) != 2 || caps.MaxReferences != 2 {
		t.Fatalf("unexpected capabilities: %+v", caps)
	}
	caps.Models[0] = "mutated"
	if a.Capabilities().Models[0] != "gpt-image-1" {
		t.Fatalf("Capabilities() must return a defensive copy")
	}

	custom := New(Config{Name: "ark-payg", Vault: v})
	if custom.Name() != "ark-payg" {
		t.Fatalf("expected custom name %q, got %q", "ark-payg", custom.Name())
	}
}

func TestPrepareValidationAndMissingKey(t *testing.T) {
	t.Parallel()

	v := newTestVault(t, map[string]string{
		"payg/acc1":  "sk-live-secret-12345678",
		"payg/empty": "   ",
	})

	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
		DefaultModel: "gpt-image-1",
		Accounts: map[string]AccountConfig{
			"acc1":    {BaseURL: "https://payg.invalid", VaultKey: "payg/acc1"},
			"missing": {BaseURL: "https://payg.invalid", VaultKey: "payg/not-found"},
			"empty":   {BaseURL: "https://payg.invalid", VaultKey: "payg/empty"},
		},
	})

	ctx := context.Background()

	tests := []struct {
		name      string
		accountID string
		spec      domain.JobSpec
		wantErr   error
	}{
		{
			name:      "unconfigured account",
			accountID: "unknown",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat"},
			wantErr:   ErrAccountNotConfigured,
		},
		{
			name:      "missing vault key",
			accountID: "missing",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat"},
			wantErr:   ErrCredentialMissing,
		},
		{
			name:      "empty vault key",
			accountID: "empty",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat"},
			wantErr:   ErrCredentialMissing,
		},
		{
			name:      "unsupported media kind",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaVideo, Prompt: "cat"},
			wantErr:   ErrInvalidParameter,
		},
		{
			name:      "empty prompt",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "   "},
			wantErr:   ErrInvalidParameter,
		},
		{
			name:      "unsupported model",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Model: "bad-model", Prompt: "cat"},
			wantErr:   ErrInvalidParameter,
		},
		{
			name:      "unsupported aspect ratio",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat", AspectRatio: "21:9"},
			wantErr:   ErrInvalidParameter,
		},
		{
			name:      "unsupported resolution",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat", Resolution: "8k"},
			wantErr:   ErrInvalidParameter,
		},
		{
			name:      "too many references",
			accountID: "acc1",
			spec:      domain.JobSpec{Kind: domain.MediaImage, Prompt: "cat", ReferenceIDs: []string{"r1", "r2", "r3"}},
			wantErr:   ErrInvalidParameter,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := a.Prepare(ctx, tc.accountID, tc.spec)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
		})
	}

	prepared, err := a.Prepare(ctx, "acc1", domain.JobSpec{
		IdempotencyKey: "idem-prep-1",
		Kind:           domain.MediaImage,
		Prompt:         "a sunset over mountains",
		AspectRatio:    "16:9",
		Resolution:     "2k",
		ReferenceIDs:   []string{"ref-1"},
	})
	if err != nil {
		t.Fatalf("valid Prepare failed: %v", err)
	}
	encoded, _ := json.Marshal(prepared)
	if strings.Contains(string(encoded), "sk-live-secret-12345678") {
		t.Fatalf("PreparedPayload leaked raw API key")
	}
}

func TestSubmitPollSyncURLAndB64JSON(t *testing.T) {
	t.Parallel()

	var authHeader string
	var idemHeader string
	var customHeader string

	srv, client := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/images/generations" || r.Method != http.MethodPost {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		authHeader = r.Header.Get("Authorization")
		idemHeader = r.Header.Get("Idempotency-Key")
		customHeader = r.Header.Get("X-Custom-Tenant")

		var body imageGenerationRequest
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(body.Prompt, "b64") {
			_ = json.NewEncoder(w).Encode(imageGenerationResponse{
				Data: []imageDataItem{{B64JSON: "iVBORw0KGgoAAAANSUhEUg=="}},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(imageGenerationResponse{
			Data: []imageDataItem{{URL: "https://payg.invalid/out-1.png"}},
		})
	}))

	v := newTestVault(t, map[string]string{
		"payg/acc1": "sk-proj-testkey999",
	})
	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
		DefaultModel: "gpt-image-1",
		HTTPClient:   client,
		Accounts: map[string]AccountConfig{
			"acc1": {
				BaseURL:      srv.URL,
				VaultKey:     "payg/acc1",
				CostPerImage: 0.04,
				Headers:      map[string]string{"X-Custom-Tenant": "difflo"},
			},
		},
	})

	ctx := context.Background()

	// 1. Sync URL case
	prepURL, err := a.Prepare(ctx, "acc1", domain.JobSpec{
		IdempotencyKey: "idem-url-1",
		Kind:           domain.MediaImage,
		Prompt:         "cyberpunk skyline",
		AspectRatio:    "1:1",
	})
	if err != nil {
		t.Fatalf("Prepare URL failed: %v", err)
	}
	receiptURL, err := a.Submit(ctx, prepURL)
	if err != nil {
		t.Fatalf("Submit URL failed: %v", err)
	}
	if receiptURL.UpstreamJobID == "" {
		t.Fatalf("expected non-empty deterministic UpstreamJobID")
	}
	if authHeader != "Bearer sk-proj-testkey999" || idemHeader != "idem-url-1" || customHeader != "difflo" {
		t.Fatalf("unexpected headers: auth=%q idem=%q custom=%q", authHeader, idemHeader, customHeader)
	}

	statusURL, err := a.Poll(ctx, receiptURL)
	if err != nil {
		t.Fatalf("Poll URL failed: %v", err)
	}
	if statusURL.Phase != domain.PhaseSucceeded || len(statusURL.MediaURLs) != 1 || statusURL.MediaURLs[0] != "https://payg.invalid/out-1.png" {
		t.Fatalf("unexpected URL status: %+v", statusURL)
	}
	if statusURL.CreditCost != 0.04 {
		t.Fatalf("expected CreditCost 0.04, got %v", statusURL.CreditCost)
	}

	// 2. Sync b64_json case
	prepB64, err := a.Prepare(ctx, "acc1", domain.JobSpec{
		IdempotencyKey: "idem-b64-1",
		Kind:           domain.MediaImage,
		Prompt:         "render b64 image",
	})
	if err != nil {
		t.Fatalf("Prepare b64 failed: %v", err)
	}
	receiptB64, err := a.Submit(ctx, prepB64)
	if err != nil {
		t.Fatalf("Submit b64 failed: %v", err)
	}
	statusB64, err := a.Poll(ctx, receiptB64)
	if err != nil {
		t.Fatalf("Poll b64 failed: %v", err)
	}
	if statusB64.Phase != domain.PhaseSucceeded || len(statusB64.MediaURLs) != 1 {
		t.Fatalf("unexpected b64 status: %+v", statusB64)
	}
	if statusB64.MediaURLs[0] != "data:image/png;base64,iVBORw0KGgoAAAANSUhEUg==" {
		t.Fatalf("expected data URI, got %q", statusB64.MediaURLs[0])
	}
	if statusB64.CreditCost != 0.04 {
		t.Fatalf("expected CreditCost 0.04, got %v", statusB64.CreditCost)
	}
}

func TestAsyncTaskAndReconcileIdempotency(t *testing.T) {
	t.Parallel()

	var postCalls atomic.Int32
	var pollCalls atomic.Int32

	srv, client := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/v1/images/generations":
			postCalls.Add(1)
			var body imageGenerationRequest
			_ = json.NewDecoder(r.Body).Decode(&body)
			if strings.Contains(body.Prompt, "async") {
				_ = json.NewEncoder(w).Encode(imageGenerationResponse{
					TaskID: "task-async-42",
					Status: "running",
				})
				return
			}
			_ = json.NewEncoder(w).Encode(imageGenerationResponse{
				Data: []imageDataItem{{URL: "https://payg.invalid/sync-once.png"}},
			})

		case r.Method == http.MethodGet && r.URL.Path == "/v1/images/generations/task-async-42":
			n := pollCalls.Add(1)
			if n == 1 {
				_ = json.NewEncoder(w).Encode(taskPollResponse{
					TaskID:   "task-async-42",
					Status:   "running",
					Progress: 60,
				})
				return
			}
			_ = json.NewEncoder(w).Encode(taskPollResponse{
				TaskID:     "task-async-42",
				Status:     "succeeded",
				Data:       []imageDataItem{{URL: "https://payg.invalid/async-done.png"}},
				CreditCost: 0.08,
			})

		default:
			http.Error(w, "unexpected route", http.StatusNotFound)
		}
	}))

	v := newTestVault(t, map[string]string{"payg/acc1": "sk-test-abc12345"})
	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
		DefaultModel: "seedream-3.0",
		HTTPClient:   client,
		Accounts: map[string]AccountConfig{
			"acc1": {BaseURL: srv.URL, VaultKey: "payg/acc1", CostPerImage: 0.05},
		},
	})

	ctx := context.Background()

	// Sync submit + duplicate Submit + Reconcile must only POST once.
	prepSync, err := a.Prepare(ctx, "acc1", domain.JobSpec{
		IdempotencyKey: "idem-sync-once",
		Kind:           domain.MediaImage,
		Prompt:         "sync once",
	})
	if err != nil {
		t.Fatalf("Prepare failed: %v", err)
	}
	r1, err := a.Submit(ctx, prepSync)
	if err != nil {
		t.Fatalf("Submit 1 failed: %v", err)
	}
	r2, err := a.Submit(ctx, prepSync)
	if err != nil {
		t.Fatalf("Submit 2 failed: %v", err)
	}
	if r1.UpstreamJobID != r2.UpstreamJobID {
		t.Fatalf("expected identical receipt on duplicate Submit: %q vs %q", r1.UpstreamJobID, r2.UpstreamJobID)
	}
	recStatus, err := a.Reconcile(ctx, "acc1", "idem-sync-once")
	if err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}
	if recStatus.Phase != domain.PhaseSucceeded || recStatus.MediaURLs[0] != "https://payg.invalid/sync-once.png" {
		t.Fatalf("unexpected Reconcile status: %+v", recStatus)
	}
	if postCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 upstream POST, got %d", postCalls.Load())
	}

	// Reconcile on unknown key must not POST and must return ErrTaskNotFound.
	if _, err := a.Reconcile(ctx, "acc1", "idem-never-submitted"); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound, got %v", err)
	}
	if postCalls.Load() != 1 {
		t.Fatalf("expected still 1 upstream POST after unknown reconcile, got %d", postCalls.Load())
	}

	// Async task_id flow: Submit -> Poll (running) -> Reconcile (succeeded) without re-POSTing.
	prepAsync, err := a.Prepare(ctx, "acc1", domain.JobSpec{
		IdempotencyKey: "idem-async-42",
		Kind:           domain.MediaImage,
		Prompt:         "async landscape",
	})
	if err != nil {
		t.Fatalf("Prepare async failed: %v", err)
	}
	rAsync, err := a.Submit(ctx, prepAsync)
	if err != nil {
		t.Fatalf("Submit async failed: %v", err)
	}
	if rAsync.UpstreamJobID != "task-async-42" {
		t.Fatalf("expected task_id task-async-42, got %q", rAsync.UpstreamJobID)
	}
	s1, err := a.Poll(ctx, rAsync)
	if err != nil || s1.Phase != domain.PhaseRunning || s1.Progress != 60 {
		t.Fatalf("expected running@60, got %+v err=%v", s1, err)
	}
	s2, err := a.Reconcile(ctx, "acc1", "idem-async-42")
	if err != nil || s2.Phase != domain.PhaseSucceeded || s2.CreditCost != 0.08 {
		t.Fatalf("expected succeeded@0.08, got %+v err=%v", s2, err)
	}
	if postCalls.Load() != 2 {
		t.Fatalf("expected 2 total POST calls, got %d", postCalls.Load())
	}
}

func TestErrorClassificationAndKeyRedaction(t *testing.T) {
	t.Parallel()

	customSecret := "custom-ark-secret-token-987654"
	srv, client := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body imageGenerationRequest
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.Header().Set("Content-Type", "application/json")

		switch body.Prompt {
		case "401":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = fmt.Fprintf(w, `{"error":{"message":"invalid api key %s","code":"invalid_api_key"}}`, customSecret)
		case "402":
			w.WriteHeader(http.StatusPaymentRequired)
			_, _ = w.Write([]byte(`{"error":{"message":"balance exhausted","code":"payment_required"}}`))
		case "429-quota":
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"You exceeded your current quota","type":"insufficient_quota","code":"insufficient_quota"}}`))
		case "429-rate":
			w.Header().Set("Retry-After", "15")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limit reached","code":"rate_limit_exceeded"}}`))
		case "400":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"invalid size","code":"invalid_value"}}`))
		case "503":
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":{"message":"upstream overloaded","code":"server_error"}}`))
		default:
			w.WriteHeader(http.StatusInternalServerError)
		}
	}))

	v := newTestVault(t, map[string]string{"payg/acc1": customSecret})
	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
		DefaultModel: "gpt-image-1",
		HTTPClient:   client,
		Accounts: map[string]AccountConfig{
			"acc1": {BaseURL: srv.URL, VaultKey: "payg/acc1"},
		},
	})

	ctx := context.Background()
	cases := []struct {
		prompt     string
		wantErr    error
		retryAfter time.Duration
	}{
		{prompt: "401", wantErr: ErrUnauthorized},
		{prompt: "402", wantErr: ErrInsufficientQuota},
		{prompt: "429-quota", wantErr: ErrInsufficientQuota},
		{prompt: "429-rate", wantErr: ErrRateLimited, retryAfter: 15 * time.Second},
		{prompt: "400", wantErr: ErrBadRequest},
		{prompt: "503", wantErr: ErrUpstreamTransient},
	}

	for _, tc := range cases {
		t.Run(tc.prompt, func(t *testing.T) {
			prep, err := a.Prepare(ctx, "acc1", domain.JobSpec{
				IdempotencyKey: "idem-" + tc.prompt,
				Kind:           domain.MediaImage,
				Prompt:         tc.prompt,
			})
			if err != nil {
				t.Fatalf("Prepare failed: %v", err)
			}
			_, err = a.Submit(ctx, prep)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected %v, got %v", tc.wantErr, err)
			}
			if strings.Contains(err.Error(), customSecret) {
				t.Fatalf("error leaked secret: %s", err.Error())
			}
			var apiErr *APIError
			if !errors.As(err, &apiErr) {
				t.Fatalf("expected *APIError, got %T", err)
			}
			if tc.retryAfter > 0 && apiErr.RetryAfter != tc.retryAfter {
				t.Fatalf("expected RetryAfter %v, got %v", tc.retryAfter, apiErr.RetryAfter)
			}
		})
	}
}

func TestQuotaUnsupportedAndCustomEndpoint(t *testing.T) {
	t.Parallel()

	srv, client := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/billing/balance" || r.Method != http.MethodGet {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"data":{"available_balance":128.75}}`))
	}))

	v := newTestVault(t, map[string]string{"payg/acc1": "sk-quota-key-123456"})
	a := New(Config{
		Vault:      v,
		HTTPClient: client,
		Accounts: map[string]AccountConfig{
			"no_quota": {BaseURL: srv.URL, VaultKey: "payg/acc1"},
			"custom":   {BaseURL: srv.URL, VaultKey: "payg/acc1", QuotaPath: "/v1/billing/balance"},
		},
	})

	ctx := context.Background()
	if _, err := a.Quota(ctx, "no_quota"); !errors.Is(err, adapter.ErrQuotaUnsupported) {
		t.Fatalf("expected ErrQuotaUnsupported, got %v", err)
	}

	snap, err := a.Quota(ctx, "custom")
	if err != nil {
		t.Fatalf("Quota failed: %v", err)
	}
	if len(snap.Buckets) != 1 || snap.Buckets[0].Kind != domain.BucketPaygCash || snap.Buckets[0].Remaining != 128.75 || !snap.Buckets[0].KnownExact {
		t.Fatalf("unexpected quota snapshot: %+v", snap)
	}
}

func TestConcurrentRaceSafety(t *testing.T) {
	t.Parallel()

	var postCalls atomic.Int32
	srv, client := newTestServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/v1/images/generations":
			postCalls.Add(1)
			_ = json.NewEncoder(w).Encode(imageGenerationResponse{
				Data: []imageDataItem{{URL: "https://payg.invalid/concurrent.png"}},
			})
		case "/v1/images/generations/missing-task":
			http.Error(w, `{"error":{"message":"not found","code":"not_found"}}`, http.StatusNotFound)
		case "/v1/balance":
			_, _ = w.Write([]byte(`{"balance":99.5}`))
		default:
			http.Error(w, "not found", http.StatusNotFound)
		}
	}))

	v := newTestVault(t, map[string]string{
		"payg/a1": "sk-conc-a1-12345678",
		"payg/a2": "sk-conc-a2-12345678",
	})
	a := New(Config{
		Vault:        v,
		Capabilities: defaultTestCaps(),
		DefaultModel: "gpt-image-1",
		HTTPClient:   client,
		Accounts: map[string]AccountConfig{
			"a1": {BaseURL: srv.URL, VaultKey: "payg/a1", CostPerImage: 0.03, QuotaPath: "/v1/balance", TaskPollPath: "/v1/images/generations/{task_id}"},
			"a2": {BaseURL: srv.URL, VaultKey: "payg/a2", CostPerImage: 0.04, QuotaPath: "/v1/balance"},
		},
	})

	ctx := context.Background()
	if _, err := a.Poll(ctx, adapter.UpstreamReceipt{Provider: DefaultProviderName, AccountID: "a1", UpstreamJobID: "missing-task"}); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("expected ErrTaskNotFound on 404 poll, got %v", err)
	}

	var wg sync.WaitGroup
	errs := make(chan error, 64)

	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			accID := "a1"
			if idx%2 == 1 {
				accID = "a2"
			}
			idem := fmt.Sprintf("idem-race-%d", idx%6)
			prep, err := a.Prepare(ctx, accID, domain.JobSpec{
				IdempotencyKey: idem,
				Kind:           domain.MediaImage,
				Prompt:         "race test image",
			})
			if err != nil {
				errs <- err
				return
			}
			receipt, err := a.Submit(ctx, prep)
			if err != nil {
				errs <- err
				return
			}
			if _, err := a.Poll(ctx, receipt); err != nil {
				errs <- err
				return
			}
			if _, err := a.Reconcile(ctx, accID, idem); err != nil {
				errs <- err
				return
			}
			if _, err := a.Quota(ctx, accID); err != nil {
				errs <- err
				return
			}
		}(i)
	}

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent execution error: %v", err)
	}
	if got := postCalls.Load(); got != 6 {
		t.Fatalf("expected exactly 6 coalesced upstream POSTs for 6 unique keys, got %d", got)
	}
}
