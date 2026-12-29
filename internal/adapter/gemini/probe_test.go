package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestProbeModelsSuccessPaginationAndHeaderExclusivity(t *testing.T) {
	secret := "AIzaProbeSecretKey1234567890ABCDEF"
	var (
		calls      atomic.Int32
		gotAPIKeys []string
		gotQueries []string
		gotCustomH string
		mu         sync.Mutex
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if r.Method != http.MethodGet || r.URL.Path != "/v1beta/models" {
			t.Errorf("unexpected method/path: %s %s", r.Method, r.URL.Path)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		mu.Lock()
		gotAPIKeys = append(gotAPIKeys, r.Header.Get("x-goog-api-key"))
		gotQueries = append(gotQueries, r.URL.RawQuery)
		gotCustomH = r.Header.Get("X-Client-Trace")
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"models": []map[string]any{
					{"name": "models/gemini-3.1-flash-image-preview", "displayName": "Gemini 3.1 Flash Image"},
					{"name": "models/gemini-2.5-flash-image"},
				},
				"nextPageToken": "page-2",
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"models": []map[string]any{
				{"name": "models/gemini-3.1-flash-image-preview"},
				{"name": "gemini-3-pro-image-preview"},
			},
		})
	}))
	defer srv.Close()

	v := newTestVault(t, map[string]string{"gemini/probe": secret})
	adp := New(Config{
		BaseURL: srv.URL + "/v1beta/",
		Vault:   v,
		Accounts: map[string]AccountConfig{
			"gem-probe": {
				VaultKey: "gemini/probe",
				Headers: map[string]string{
					" X-Goog-Api-Key ": "attacker-override-attempt",
					"X-Client-Trace":   "difflo-probe-check",
				},
			},
		},
		HTTPClient: srv.Client(),
	})
	defer func() { _ = adp.Close() }()

	res, err := adp.ProbeModels(context.Background(), "gem-probe")
	if err != nil {
		t.Fatalf("ProbeModels: %v", err)
	}
	if res.AccountID != "gem-probe" || res.Endpoint != srv.URL+"/v1beta/models" {
		t.Fatalf("unexpected probe metadata: %+v", res)
	}
	wantModels := []string{
		"gemini-3.1-flash-image-preview",
		"gemini-2.5-flash-image",
		"gemini-3-pro-image-preview",
	}
	if !slices.Equal(res.Models, wantModels) {
		t.Fatalf("ProbeModels models = %v, want %v", res.Models, wantModels)
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 paginated GET /v1beta/models calls, got %d", calls.Load())
	}

	mu.Lock()
	defer mu.Unlock()
	for _, k := range gotAPIKeys {
		if k != secret {
			t.Fatalf("x-goog-api-key was overridden or wrong: got %q", k)
		}
	}
	if gotQueries[0] != "" || gotQueries[1] != "pageToken=page-2" {
		t.Fatalf("unexpected query strings (must never carry key=): %v", gotQueries)
	}
	if gotCustomH != "difflo-probe-check" {
		t.Fatalf("expected non-auth custom header preserved, got %q", gotCustomH)
	}
}

func TestProbeModelsUnauthorizedUnreachableAndSecretRedaction(t *testing.T) {
	secret := "AIzaLeakCanaryKey9988776655443322"
	v := newTestVault(t, map[string]string{"gemini/bad": secret})

	t.Run("401_invalid_api_key_redacts_secret", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":{"code":401,"status":"UNAUTHENTICATED","message":"API key not valid: ` + secret + `"}}`))
		}))
		defer srv.Close()

		adp := New(Config{
			Vault: v,
			Accounts: map[string]AccountConfig{
				"gem-unauth": {BaseURL: srv.URL, VaultKey: "gemini/bad"},
			},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		_, err := adp.ProbeModels(context.Background(), "gem-unauth")
		if err == nil {
			t.Fatal("expected error on 401 probe")
		}
		if !errors.Is(err, ErrUnauthorized) {
			t.Fatalf("expected ErrUnauthorized, got %v", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("secret leaked in 401 probe error: %q", err.Error())
		}
	})

	t.Run("unreachable_endpoint_dial_error_redacts_secret", func(t *testing.T) {
		failingClient := &http.Client{
			Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
				return nil, &net.OpError{
					Op:  "dial",
					Net: "tcp",
					Err: errors.New("connection refused while authenticating " + secret),
				}
			}),
		}

		adp := New(Config{
			Vault: v,
			Accounts: map[string]AccountConfig{
				"gem-down": {BaseURL: DefaultBaseURL, VaultKey: "gemini/bad"},
			},
			HTTPClient: failingClient,
		})
		defer func() { _ = adp.Close() }()

		_, err := adp.ProbeModels(context.Background(), "gem-down")
		if err == nil {
			t.Fatal("expected dial error on unreachable endpoint")
		}
		if !errors.Is(err, ErrUpstreamTransient) || !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
			t.Fatalf("expected ErrUpstreamTransient + ErrSubmitRejectedBeforeCommit, got %v", err)
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("secret leaked in transport error: %q", err.Error())
		}
	})
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestGeminiContractEdgeCases(t *testing.T) {
	v := newTestVault(t, map[string]string{"gemini/main": "AIzaContractEdgeKey1234567890"})

	t.Run("omits_imageConfig_when_ratio_and_resolution_unset_and_maps_pixel_sizes", func(t *testing.T) {
		outB64 := base64.StdEncoding.EncodeToString(testPNGBytes(t))
		var rawBodies []string
		var paths []string
		var mu sync.Mutex

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var buf bytes.Buffer
			_, _ = buf.ReadFrom(r.Body)
			mu.Lock()
			rawBodies = append(rawBodies, buf.String())
			paths = append(paths, r.URL.Path)
			mu.Unlock()

			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"` + outB64 + `"}}]}}]`))
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL:      srv.URL,
			Vault:        v,
			DefaultModel: "gemini-3.1-flash-image-preview",
			ModelMap: map[string]string{
				"gemini-3.1-flash-image-preview": "provider-mapped-flash",
				"logical-pro":                    "provider-pro",
			},
			Accounts: map[string]AccountConfig{
				"acc-override": {
					VaultKey: "gemini/main",
					ModelMap: map[string]string{
						"logical-pro": "account-pro-override",
					},
				},
			},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		prep1, err := adp.Prepare(context.Background(), "acc-override", domain.JobSpec{
			Kind:   domain.MediaImage,
			Model:  "auto",
			Prompt: "minimalist chair",
		})
		if err != nil {
			t.Fatalf("Prepare 1: %v", err)
		}
		if _, err := adp.Submit(context.Background(), prep1); err != nil {
			t.Fatalf("Submit 1: %v", err)
		}

		prep2, err := adp.Prepare(context.Background(), "acc-override", domain.JobSpec{
			Kind:        domain.MediaImage,
			Model:       "logical-pro",
			Prompt:      "panoramic mountain",
			AspectRatio: "16:9",
			Resolution:  "1792x1024",
		})
		if err != nil {
			t.Fatalf("Prepare 2: %v", err)
		}
		if _, err := adp.Submit(context.Background(), prep2); err != nil {
			t.Fatalf("Submit 2: %v", err)
		}

		mu.Lock()
		defer mu.Unlock()
		if len(rawBodies) != 2 {
			t.Fatalf("expected 2 requests, got %d", len(rawBodies))
		}
		if strings.Contains(rawBodies[0], "imageConfig") {
			t.Fatalf("expected imageConfig omitted when neither aspect_ratio nor resolution is set, got %s", rawBodies[0])
		}
		if paths[0] != "/v1beta/models/provider-mapped-flash:generateContent" {
			t.Fatalf("expected provider model_map applied to default_model on auto, got %q", paths[0])
		}
		if paths[1] != "/v1beta/models/account-pro-override:generateContent" {
			t.Fatalf("expected account model_map override, got %q", paths[1])
		}
		if !strings.Contains(rawBodies[1], `"aspectRatio":"16:9"`) || !strings.Contains(rawBodies[1], `"imageSize":"1K"`) {
			t.Fatalf("expected 1792x1024 mapped to 1K with 16:9, got %s", rawBodies[1])
		}
	})

	t.Run("32MiB_payload_boundary_and_snake_case_file_data_and_markdown_http", func(t *testing.T) {
		const sampleImgURL = "https://cdn.example/out.png"
		paddingLen := (32 << 20) - 512
		validEnvelopePrefix := `{"candidates":[{"content":{"parts":[{"file_data":{"mime_type":"image/png","file_uri":"` + sampleImgURL + `"}},{"text":"![alt](` + sampleImgURL + `) `
		validEnvelopeSuffix := `"}]}}]}`
		largeValidBody := validEnvelopePrefix + strings.Repeat("a", paddingLen) + validEnvelopeSuffix
		if len(largeValidBody) > maxResponseBytes {
			t.Fatalf("test setup error: len=%d > %d", len(largeValidBody), maxResponseBytes)
		}
		oversizeBody := validEnvelopePrefix + strings.Repeat("a", maxResponseBytes) + validEnvelopeSuffix

		var mode atomic.Int32
		var postHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			postHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			if mode.Load() == 0 {
				_, _ = w.Write([]byte(largeValidBody))
				return
			}
			_, _ = w.Write([]byte(oversizeBody))
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL: srv.URL,
			Vault:   v,
			Accounts: map[string]AccountConfig{
				"gem-large": {VaultKey: "gemini/main"},
			},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		prepOK, err := adp.Prepare(context.Background(), "gem-large", domain.JobSpec{
			IdempotencyKey: "large-ok",
			Kind:           domain.MediaImage,
			Prompt:         "high-res 4k",
		})
		if err != nil {
			t.Fatalf("Prepare large-ok: %v", err)
		}
		recOK, err := adp.Submit(context.Background(), prepOK)
		if err != nil {
			t.Fatalf("Submit <=32MiB should succeed, got %v", err)
		}
		stOK, err := adp.Poll(context.Background(), recOK)
		if err != nil || stOK.Phase != domain.PhaseSucceeded || len(stOK.MediaURLs) != 2 ||
			stOK.MediaURLs[0] != sampleImgURL ||
			stOK.MediaURLs[1] != sampleImgURL {
			t.Fatalf("unexpected <=32MiB poll status: %+v err=%v", stOK, err)
		}

		mode.Store(1)
		postHits.Store(0)
		prepTooBig, err := adp.Prepare(context.Background(), "gem-large", domain.JobSpec{
			IdempotencyKey: "large-overflow",
			Kind:           domain.MediaImage,
			Prompt:         "oversize",
		})
		if err != nil {
			t.Fatalf("Prepare large-overflow: %v", err)
		}
		recOverflow, err := adp.Submit(context.Background(), prepTooBig)
		if err != nil {
			t.Fatalf("expected post-send oversize response to settle via cached failed receipt, got %v", err)
		}
		stOverflow, err := adp.Poll(context.Background(), recOverflow)
		if err != nil || stOverflow.Phase != domain.PhaseFailed || !strings.Contains(stOverflow.ErrorText, "exceeded") {
			t.Fatalf("expected failed status mentioning byte limit, got %+v err=%v", stOverflow, err)
		}
		if _, err := adp.Submit(context.Background(), prepTooBig); err != nil {
			t.Fatalf("duplicate Submit on failed idempotent record: %v", err)
		}
		if postHits.Load() != 1 {
			t.Fatalf("expected strictly 1 POST on >32MiB response, got %d", postHits.Load())
		}
	})

	t.Run("402_403_404_and_dial_errors_unwrap_to_ErrSubmitRejectedBeforeCommit", func(t *testing.T) {
		for _, tc := range []struct {
			code     int
			body     string
			wantKind error
		}{
			{http.StatusPaymentRequired, `{"error":{"code":402,"message":"insufficient balance"}}`, ErrInsufficientQuota},
			{http.StatusForbidden, `{"error":{"code":403,"status":"PERMISSION_DENIED","message":"forbidden"}}`, ErrUnauthorized},
			{http.StatusNotFound, `{"error":{"code":404,"status":"NOT_FOUND","message":"model not found"}}`, ErrBadRequest},
		} {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = w.Write([]byte(tc.body))
			}))
			adp := New(Config{
				BaseURL:    srv.URL,
				Vault:      v,
				Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
				HTTPClient: srv.Client(),
			})
			prep, err := adp.Prepare(context.Background(), "acc", domain.JobSpec{Kind: domain.MediaImage, Prompt: "test"})
			if err != nil {
				srv.Close()
				t.Fatalf("Prepare(%d): %v", tc.code, err)
			}
			_, subErr := adp.Submit(context.Background(), prep)
			_ = adp.Close()
			srv.Close()
			if !errors.Is(subErr, tc.wantKind) || !errors.Is(subErr, adapter.ErrSubmitRejectedBeforeCommit) {
				t.Fatalf("status %d: expected %v + ErrSubmitRejectedBeforeCommit, got %v", tc.code, tc.wantKind, subErr)
			}
		}
	})

	t.Run("concurrent_duplicate_submit_and_close_cancels_inflight_request", func(t *testing.T) {
		outB64 := base64.StdEncoding.EncodeToString(testPNGBytes(t))
		started := make(chan struct{})
		release := make(chan struct{})
		var postCount atomic.Int32
		var startOnce sync.Once

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			postCount.Add(1)
			startOnce.Do(func() { close(started) })
			select {
			case <-release:
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"` + outB64 + `"}}]}}]`))
			case <-r.Context().Done():
			}
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
			HTTPClient: srv.Client(),
		})

		prep, err := adp.Prepare(context.Background(), "acc", domain.JobSpec{
			IdempotencyKey: "concurrent-idem-1",
			Kind:           domain.MediaImage,
			Prompt:         "concurrent test",
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}

		const workers = 6
		var wg sync.WaitGroup
		receipts := make([]adapter.UpstreamReceipt, workers)
		errs := make([]error, workers)
		for i := 0; i < workers; i++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				receipts[idx], errs[idx] = adp.Submit(context.Background(), prep)
			}(i)
		}

		<-started
		recRunning, recErr := adp.Reconcile(context.Background(), "acc", "concurrent-idem-1")
		if recErr != nil || recRunning.Phase != domain.PhaseRunning {
			t.Fatalf("expected Reconcile running while in-flight before handoff, got %+v err=%v", recRunning, recErr)
		}

		close(release)
		wg.Wait()

		for i := 0; i < workers; i++ {
			if errs[i] != nil {
				t.Fatalf("worker %d err: %v", i, errs[i])
			}
			if receipts[i].UpstreamJobID == "" || receipts[i].UpstreamJobID != receipts[0].UpstreamJobID {
				t.Fatalf("worker %d receipt mismatch: %+v vs %+v", i, receipts[i], receipts[0])
			}
		}
		if postCount.Load() != 1 {
			t.Fatalf("expected strictly 1 upstream POST across %d concurrent callers, got %d", workers, postCount.Load())
		}

		slowStarted := make(chan struct{})
		reqCanceled := make(chan struct{})
		slowSrv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			var drain bytes.Buffer
			_, _ = drain.ReadFrom(r.Body)
			close(slowStarted)
			<-r.Context().Done()
			close(reqCanceled)
		}))
		defer slowSrv.Close()

		adpSlow := New(Config{
			BaseURL:    slowSrv.URL,
			Vault:      v,
			Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
			HTTPClient: slowSrv.Client(),
		})
		prepSlow, err := adpSlow.Prepare(context.Background(), "acc", domain.JobSpec{
			IdempotencyKey: "close-cancel-1",
			Kind:           domain.MediaImage,
			Prompt:         "slow request",
		})
		if err != nil {
			t.Fatalf("Prepare slow: %v", err)
		}
		subCtx, subCancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer subCancel()
		if _, err := adpSlow.Submit(subCtx, prepSlow); err != nil {
			t.Fatalf("Submit handoff: %v", err)
		}
		<-slowStarted

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- adpSlow.Close()
		}()
		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close err: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("Adapter.Close() hung instead of canceling in-flight HTTP request")
		}
		select {
		case <-reqCanceled:
		case <-time.After(2 * time.Second):
			t.Fatal("upstream did not observe HTTP request cancellation on Close()")
		}
		_ = adp.Close()
	})
}

func TestGeminiSelfReviewFixes(t *testing.T) {
	v := newTestVault(t, map[string]string{"gemini/main": "AIzaSelfReviewFixKey1234567890"})

	t.Run("strips_custom_authorization_header_for_key_exclusivity", func(t *testing.T) {
		var gotAuth string
		var gotAPIKey string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotAPIKey = r.Header.Get("x-goog-api-key")
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"models":[{"name":"models/gemini-3.1-flash-image-preview"}]}`))
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL: srv.URL,
			Vault:   v,
			Accounts: map[string]AccountConfig{
				"acc-auth": {
					VaultKey: "gemini/main",
					Headers: map[string]string{
						"Authorization": "Bearer should-be-stripped",
					},
				},
			},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		if _, err := adp.ProbeModels(context.Background(), "acc-auth"); err != nil {
			t.Fatalf("ProbeModels: %v", err)
		}
		if gotAuth != "" {
			t.Fatalf("expected Authorization header stripped, got %q", gotAuth)
		}
		if gotAPIKey != "AIzaSelfReviewFixKey1234567890" {
			t.Fatalf("expected x-goog-api-key preserved, got %q", gotAPIKey)
		}
	})

	t.Run("empty_200_post_body_does_not_allow_precommit_failover", func(t *testing.T) {
		var postHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodPost {
				postHits.Add(1)
			}
			w.WriteHeader(http.StatusOK)
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		// GET 空响应体允许提交前重试。
		_, getErr := adp.ProbeModels(context.Background(), "acc")
		if !errors.Is(getErr, adapter.ErrSubmitRejectedBeforeCommit) {
			t.Fatalf("expected GET empty 200 to wrap ErrSubmitRejectedBeforeCommit, got %v", getErr)
		}

		// POST 空响应体绝不允许提交前故障转移，应缓存失败终态防止重复扣费。
		prep, err := adp.Prepare(context.Background(), "acc", domain.JobSpec{
			IdempotencyKey: "empty-post-1",
			Kind:           domain.MediaImage,
			Prompt:         "empty body test",
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		rec, subErr := adp.Submit(context.Background(), prep)
		if subErr != nil {
			t.Fatalf("expected POST empty 200 to settle as cached failed receipt, got %v", subErr)
		}
		st, pollErr := adp.Poll(context.Background(), rec)
		if pollErr != nil || st.Phase != domain.PhaseFailed {
			t.Fatalf("expected PhaseFailed after empty POST 200, got %+v err=%v", st, pollErr)
		}
		if _, err := adp.Submit(context.Background(), prep); err != nil {
			t.Fatalf("duplicate submit error: %v", err)
		}
		if postHits.Load() != 1 {
			t.Fatalf("expected strictly 1 POST after empty 200, got %d", postHits.Load())
		}
	})

	t.Run("waiter_cancel_midflight_records_terminal_to_prevent_double_post", func(t *testing.T) {
		started := make(chan struct{})
		var postHits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
			postHits.Add(1)
			var drain bytes.Buffer
			_, _ = drain.ReadFrom(r.Body)
			close(started)
			<-r.Context().Done()
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
			HTTPClient: srv.Client(),
		})
		defer func() { _ = adp.Close() }()

		prep, err := adp.Prepare(context.Background(), "acc", domain.JobSpec{
			IdempotencyKey: "cancel-no-retry",
			Kind:           domain.MediaImage,
			Prompt:         "slow cancel test",
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}

		ctx, cancel := context.WithCancel(context.Background())
		go func() {
			<-started
			cancel()
		}()

		rec, subErr := adp.Submit(ctx, prep)
		if subErr != nil {
			t.Fatalf("expected canceled in-flight POST to record terminal receipt, got %v", subErr)
		}
		st, pollErr := adp.Poll(context.Background(), rec)
		if pollErr != nil || st.Phase != domain.PhaseFailed {
			t.Fatalf("expected PhaseFailed after midflight cancel, got %+v err=%v", st, pollErr)
		}
		if _, err := adp.Submit(context.Background(), prep); err != nil {
			t.Fatalf("retry submit should return cached receipt, got %v", err)
		}
		if postHits.Load() != 1 {
			t.Fatalf("expected strictly 1 POST across cancel+retry, got %d", postHits.Load())
		}
	})

	t.Run("terminal_record_cache_is_bounded", func(t *testing.T) {
		outB64 := base64.StdEncoding.EncodeToString(testPNGBytes(t))
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"` + outB64 + `"}}]}}]`))
		}))
		defer srv.Close()

		adp := New(Config{
			BaseURL:    srv.URL,
			Vault:      v,
			Accounts:   map[string]AccountConfig{"acc": {VaultKey: "gemini/main"}},
			HTTPClient: srv.Client(),
		})
		adp.maxTerminalRecords = 3
		defer func() { _ = adp.Close() }()

		for i := 0; i < 6; i++ {
			prep, err := adp.Prepare(context.Background(), "acc", domain.JobSpec{
				IdempotencyKey: "evict-" + string(rune('a'+i)),
				Kind:           domain.MediaImage,
				Prompt:         "evict test",
				Resolution:     "1024 x 1024",
			})
			if err != nil {
				t.Fatalf("Prepare %d: %v", i, err)
			}
			if _, err := adp.Submit(context.Background(), prep); err != nil {
				t.Fatalf("Submit %d: %v", i, err)
			}
		}
		adp.mu.RLock()
		byJobLen := len(adp.byJob)
		byIdemLen := len(adp.byIdem)
		orderLen := len(adp.terminalOrder)
		adp.mu.RUnlock()
		if byJobLen != 3 || byIdemLen != 3 || orderLen != 3 {
			t.Fatalf("expected terminal cache bounded at 3, got byJob=%d byIdem=%d order=%d", byJobLen, byIdemLen, orderLen)
		}
	})
}
