package gemini

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func testPNGBytes(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 2, 2))
	img.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test png: %v", err)
	}
	return buf.Bytes()
}

func newTestVault(t *testing.T, entries map[string]string) vault.Vault {
	t.Helper()
	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 1)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	for k, val := range entries {
		if err := v.Set(k, vault.NewSecretString(val)); err != nil {
			t.Fatalf("vault.Set(%s): %v", k, err)
		}
	}
	return v
}

func TestGeminiGenerateImageWithReferencesAndModelMap(t *testing.T) {
	refPNG := testPNGBytes(t)
	outPNG := testPNGBytes(t)
	outB64 := base64.StdEncoding.EncodeToString(outPNG)

	var (
		gotPath       string
		gotAPIKey     string
		gotRawQuery   string
		gotReq        generateContentRequest
		requestCounts atomic.Int32
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCounts.Add(1)
		gotPath = r.URL.Path
		gotRawQuery = r.URL.RawQuery
		gotAPIKey = r.Header.Get("x-goog-api-key")
		if err := json.NewDecoder(r.Body).Decode(&gotReq); err != nil {
			t.Errorf("decode request body: %v", err)
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"responseId": "resp-001",
			"candidates": []map[string]any{
				{
					"finishReason": "STOP",
					"content": map[string]any{
						"role": "model",
						"parts": []map[string]any{
							{
								"inlineData": map[string]any{
									"mimeType": "image/png",
									"data":     outB64,
								},
							},
						},
					},
				},
			},
		})
	}))
	defer srv.Close()

	v := newTestVault(t, map[string]string{"gemini/main": "AIzaSecretTestKey1234567890"})
	adp := New(Config{
		Vault: v,
		Accounts: map[string]AccountConfig{
			"gem-1": {
				BaseURL:      srv.URL,
				VaultKey:     "gemini/main",
				CostPerImage: 0.04,
				ModelMap: map[string]string{
					"gemini-3.1-flash-image-preview": "gemini-3.1-flash-image",
				},
			},
		},
		HTTPClient: srv.Client(),
		ReferenceLoader: func(_ context.Context, refID string) (ReferenceAsset, error) {
			if refID != "ast_ref1" {
				return ReferenceAsset{}, errors.New("not found")
			}
			return ReferenceAsset{
				Filename:    "ref.png",
				ContentType: "image/png",
				Data:        refPNG,
			}, nil
		},
	})
	defer func() { _ = adp.Close() }()

	if adp.Name() != DefaultProviderName || adp.Channel() != domain.ChannelOfficialAPI {
		t.Fatalf("unexpected identity: name=%q channel=%q", adp.Name(), adp.Channel())
	}

	ctx := context.Background()
	spec := domain.JobSpec{
		IdempotencyKey: "idem-001",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-preview",
		Prompt:         "A red ceramic mug on an oak desk",
		AspectRatio:    "16:9",
		Resolution:     "2k",
		ReferenceIDs:   []string{"ast_ref1"},
	}

	prepared, err := adp.Prepare(ctx, "gem-1", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	receipt, err := adp.Submit(ctx, prepared)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if receipt.Provider != DefaultProviderName || receipt.AccountID != "gem-1" || receipt.UpstreamJobID == "" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	if gotPath != "/v1beta/models/gemini-3.1-flash-image:generateContent" {
		t.Fatalf("unexpected request path: %q", gotPath)
	}
	if gotRawQuery != "" {
		t.Fatalf("api key must never be sent in query string, got %q", gotRawQuery)
	}
	if gotAPIKey != "AIzaSecretTestKey1234567890" {
		t.Fatalf("unexpected x-goog-api-key header: %q", gotAPIKey)
	}
	if len(gotReq.Contents) != 1 || len(gotReq.Contents[0].Parts) != 2 {
		t.Fatalf("expected 1 message with text + inlineData parts, got %+v", gotReq.Contents)
	}
	if gotReq.Contents[0].Parts[0].Text != spec.Prompt {
		t.Fatalf("unexpected prompt part: %q", gotReq.Contents[0].Parts[0].Text)
	}
	if gotReq.Contents[0].Parts[1].InlineData == nil ||
		gotReq.Contents[0].Parts[1].InlineData.MimeType != "image/png" ||
		gotReq.Contents[0].Parts[1].InlineData.Data != base64.StdEncoding.EncodeToString(refPNG) {
		t.Fatalf("unexpected reference inlineData: %+v", gotReq.Contents[0].Parts[1].InlineData)
	}
	if gotReq.GenerationConfig == nil || gotReq.GenerationConfig.ImageConfig == nil {
		t.Fatalf("expected generationConfig.imageConfig, got %+v", gotReq.GenerationConfig)
	}
	if gotReq.GenerationConfig.ImageConfig.AspectRatio != "16:9" || gotReq.GenerationConfig.ImageConfig.ImageSize != "2K" {
		t.Fatalf("unexpected imageConfig: %+v", gotReq.GenerationConfig.ImageConfig)
	}

	status, err := adp.Poll(ctx, receipt)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if status.Phase != domain.PhaseSucceeded || status.Progress != 100 || status.CreditCost != 0.04 {
		t.Fatalf("unexpected poll status: %+v", status)
	}
	if len(status.MediaURLs) != 1 || status.MediaURLs[0] != "data:image/png;base64,"+outB64 {
		t.Fatalf("unexpected media urls: %v", status.MediaURLs)
	}

	// Duplicate Submit and Reconcile must reuse cached receipt without sending another POST.
	receipt2, err := adp.Submit(ctx, prepared)
	if err != nil || receipt2.UpstreamJobID != receipt.UpstreamJobID {
		t.Fatalf("duplicate Submit mismatch: receipt=%+v err=%v", receipt2, err)
	}
	recStatus, err := adp.Reconcile(ctx, "gem-1", "idem-001")
	if err != nil || recStatus.Phase != domain.PhaseSucceeded {
		t.Fatalf("Reconcile mismatch: status=%+v err=%v", recStatus, err)
	}
	if got := requestCounts.Load(); got != 1 {
		t.Fatalf("expected exactly 1 upstream POST, got %d", got)
	}
}

func TestGeminiResponseFormatVariants(t *testing.T) {
	outB64 := base64.StdEncoding.EncodeToString(testPNGBytes(t))

	cases := []struct {
		name     string
		body     string
		wantURL  string
		wantFail string
	}{
		{
			name:    "snake_case inline_data",
			body:    `{"candidates":[{"content":{"parts":[{"inline_data":{"mime_type":"image/png","data":"` + outB64 + `"}}]}}]}`,
			wantURL: "data:image/png;base64," + outB64,
		},
		{
			name:    "fileData http url",
			body:    `{"candidates":[{"content":{"parts":[{"fileData":{"mimeType":"image/png","fileUri":"https://cdn.example/out.png"}}]}}]}`,
			wantURL: "https://cdn.example/out.png",
		},
		{
			name:    "markdown data URI in text",
			body:    `{"candidates":[{"content":{"parts":[{"text":"Here is your image:\n![result](data:image/png;base64,` + outB64 + `)"}]}}]}`,
			wantURL: "data:image/png;base64," + outB64,
		},
		{
			name:     "promptFeedback safety block",
			body:     `{"promptFeedback":{"blockReason":"SAFETY","blockReasonMessage":"unsafe prompt"}}`,
			wantFail: "gemini_content_blocked",
		},
		{
			name:     "candidate finishReason IMAGE_SAFETY",
			body:     `{"candidates":[{"finishReason":"IMAGE_SAFETY"}]}`,
			wantFail: "gemini_content_blocked",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			v := newTestVault(t, map[string]string{"gemini/main": "secret-key"})
			adp := New(Config{
				Vault: v,
				Accounts: map[string]AccountConfig{
					"gem-1": {BaseURL: srv.URL + "/v1beta", VaultKey: "gemini/main"},
				},
				HTTPClient: srv.Client(),
			})
			defer func() { _ = adp.Close() }()

			prepared, err := adp.Prepare(context.Background(), "gem-1", domain.JobSpec{
				Kind:   domain.MediaImage,
				Model:  "auto",
				Prompt: "test prompt",
			})
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			receipt, err := adp.Submit(context.Background(), prepared)
			if err != nil {
				t.Fatalf("Submit: %v", err)
			}
			status, err := adp.Poll(context.Background(), receipt)
			if err != nil {
				t.Fatalf("Poll: %v", err)
			}
			if tc.wantFail != "" {
				if status.Phase != domain.PhaseFailed || status.ErrorCode != tc.wantFail {
					t.Fatalf("expected failed (%s), got %+v", tc.wantFail, status)
				}
				return
			}
			if status.Phase != domain.PhaseSucceeded || len(status.MediaURLs) != 1 || status.MediaURLs[0] != tc.wantURL {
				t.Fatalf("expected succeeded with %q, got %+v", tc.wantURL, status)
			}
		})
	}
}

func TestGeminiErrorClassificationAndSecretRedaction(t *testing.T) {
	secret := "AIzaSuperSecretLeakCheck987654321"
	cases := []struct {
		name           string
		statusCode     int
		body           string
		wantKind       error
		wantPreCommit  bool
		wantTerminal   bool
	}{
		{
			name:          "401 unauthorized triggers pre-commit failover",
			statusCode:    http.StatusUnauthorized,
			body:          `{"error":{"code":401,"status":"UNAUTHENTICATED","message":"invalid key ` + secret + `"}}`,
			wantKind:      ErrUnauthorized,
			wantPreCommit: true,
		},
		{
			name:          "429 rate limited triggers pre-commit failover",
			statusCode:    http.StatusTooManyRequests,
			body:          `{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"quota limit reached"}}`,
			wantKind:      ErrRateLimited,
			wantPreCommit: true,
		},
		{
			name:          "503 unavailable triggers pre-commit failover",
			statusCode:    http.StatusServiceUnavailable,
			body:          `{"error":{"code":503,"status":"UNAVAILABLE","message":"backend busy"}}`,
			wantKind:      ErrUpstreamTransient,
			wantPreCommit: true,
		},
		{
			name:         "400 safety block settles terminal failed without failover",
			statusCode:   http.StatusBadRequest,
			body:         `{"error":{"code":400,"status":"INVALID_ARGUMENT","message":"blocked by safety policy"}}`,
			wantTerminal: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			v := newTestVault(t, map[string]string{"gemini/main": secret})
			adp := New(Config{
				Vault: v,
				Accounts: map[string]AccountConfig{
					"gem-1": {BaseURL: srv.URL, VaultKey: "gemini/main"},
				},
				HTTPClient: srv.Client(),
			})
			defer func() { _ = adp.Close() }()

			prepared, err := adp.Prepare(context.Background(), "gem-1", domain.JobSpec{
				Kind:   domain.MediaImage,
				Prompt: "test",
			})
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			receipt, err := adp.Submit(context.Background(), prepared)
			if tc.wantTerminal {
				if err != nil {
					t.Fatalf("expected terminal cached failure via receipt, got err=%v", err)
				}
				status, pollErr := adp.Poll(context.Background(), receipt)
				if pollErr != nil || status.Phase != domain.PhaseFailed || status.ErrorCode != "gemini_content_blocked" {
					t.Fatalf("unexpected terminal status: %+v err=%v", status, pollErr)
				}
				return
			}
			if err == nil {
				t.Fatal("expected Submit error, got nil")
			}
			if !errors.Is(err, tc.wantKind) {
				t.Fatalf("expected error matching %v, got %v", tc.wantKind, err)
			}
			if tc.wantPreCommit && !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
				t.Fatalf("expected ErrSubmitRejectedBeforeCommit, got %v", err)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("secret leaked in error message: %q", err.Error())
			}
		})
	}
}

func TestGeminiSlowGenerationHandsOffToPollWithoutDoubleSubmit(t *testing.T) {
	outB64 := base64.StdEncoding.EncodeToString(testPNGBytes(t))
	release := make(chan struct{})
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		<-release
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"candidates": []map[string]any{
				{
					"finishReason": "STOP",
					"content": map[string]any{
						"parts": []map[string]any{
							{"inlineData": map[string]any{"mimeType": "image/png", "data": outB64}},
						},
					},
				},
			},
		})
	}))
	defer srv.Close()

	v := newTestVault(t, map[string]string{"gemini/main": "slow-key"})
	adp := New(Config{
		Vault: v,
		Accounts: map[string]AccountConfig{
			"gem-1": {BaseURL: srv.URL, VaultKey: "gemini/main", Timeout: 5 * time.Second},
		},
		HTTPClient: srv.Client(),
	})
	defer func() { _ = adp.Close() }()

	prepared, err := adp.Prepare(context.Background(), "gem-1", domain.JobSpec{
		IdempotencyKey: "slow-idem-1",
		Kind:           domain.MediaImage,
		Prompt:         "slow 4k poster",
		Resolution:     "4K",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	submitCtx, cancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer cancel()

	receipt, err := adp.Submit(submitCtx, prepared)
	if err != nil {
		t.Fatalf("Submit should hand off cleanly before SubmitTimeout, got err=%v", err)
	}

	// While upstream is still generating, Poll and Reconcile must report running.
	st1, err := adp.Poll(context.Background(), receipt)
	if err != nil || st1.Phase != domain.PhaseRunning {
		t.Fatalf("expected running phase during in-flight generation, got %+v err=%v", st1, err)
	}
	rec1, err := adp.Reconcile(context.Background(), "gem-1", "slow-idem-1")
	if err != nil || rec1.Phase != domain.PhaseRunning {
		t.Fatalf("expected running phase during reconcile, got %+v err=%v", rec1, err)
	}

	close(release)

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, pollErr := adp.Poll(context.Background(), receipt)
		if pollErr != nil {
			t.Fatalf("Poll: %v", pollErr)
		}
		if st.Phase == domain.PhaseSucceeded {
			if len(st.MediaURLs) != 1 || st.MediaURLs[0] != "data:image/png;base64,"+outB64 {
				t.Fatalf("unexpected media urls: %v", st.MediaURLs)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("expected exactly 1 upstream POST, got %d", got)
			}
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatal("timed out waiting for handed-off Gemini job to succeed")
}

func TestResolveGenerateContentURLValidation(t *testing.T) {
	u, err := resolveGenerateContentURL("", "models/gemini-3.1-flash-image-preview")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	want := DefaultBaseURL + "/v1beta/models/gemini-3.1-flash-image-preview:generateContent"
	if u != want {
		t.Fatalf("got %q, want %q", u, want)
	}

	u2, err := resolveGenerateContentURL(DefaultBaseURL+"/v1beta/", "gemini-3.1-flash-image")
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if u2 != DefaultBaseURL+"/v1beta/models/gemini-3.1-flash-image:generateContent" {
		t.Fatalf("unexpected normalized v1beta url: %q", u2)
	}

	for _, badModel := range []string{"../etc/passwd", "foo%2fbar", "foo:streamGenerateContent", "bad model"} {
		if _, err := resolveGenerateContentURL(DefaultBaseURL, badModel); !errors.Is(err, ErrInvalidParameter) {
			t.Fatalf("expected ErrInvalidParameter for %q, got %v", badModel, err)
		}
	}

	if _, err := resolveGenerateContentURL(DefaultBaseURL+"?key=AIzaShouldNeverBeInQuery12345", "gemini-3.1-flash-image"); !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected ErrInvalidParameter when base_url includes query parameters, got %v", err)
	}
}
