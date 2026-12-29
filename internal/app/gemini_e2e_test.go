package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func makeSmallPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 4, 4))
	img.Set(1, 1, color.RGBA{R: 12, G: 180, B: 240, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestBuildFromConfigGeminiEndToEndWithFailoverAndReference(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-data")
	refPNG := makeSmallPNG(t)
	outPNG := makeSmallPNG(t)
	outB64 := base64.StdEncoding.EncodeToString(outPNG)

	var (
		failHits atomic.Int32
		okHits   atomic.Int32
	)
	failingUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		failHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"code":429,"status":"RESOURCE_EXHAUSTED","message":"rate limit"}}`))
	}))
	defer failingUpstream.Close()

	healthyUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		okHits.Add(1)
		if r.URL.Path != "/v1beta/models/gemini-3.1-flash-image:generateContent" {
			t.Errorf("unexpected healthy upstream path: %q", r.URL.Path)
			http.Error(w, "wrong path", http.StatusNotFound)
			return
		}
		if r.Header.Get("x-goog-api-key") != "healthy-gemini-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "bad json", http.StatusBadRequest)
			return
		}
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
	defer healthyUpstream.Close()

	bypass := true
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"gemini": {
				Channel:      domain.ChannelOfficialAPI,
				BypassProxy:  &bypass,
				DefaultModel: "gemini-3.1-flash-image-preview",
				ModelMap: map[string]string{
					"gemini-3.1-flash-image-preview": "gemini-3.1-flash-image",
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "gem-primary",
						Enabled:        true,
						Priority:       1,
						MaxConcurrency: 2,
						BaseURL:        failingUpstream.URL,
						VaultKey:       "gemini/primary",
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
					{
						ID:             "gem-backup",
						Enabled:        true,
						Priority:       2,
						MaxConcurrency: 2,
						BaseURL:        healthyUpstream.URL,
						VaultKey:       "gemini/backup",
						CostPerImage:   0.04,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketPaygCash, Remaining: 10, KnownExact: true},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() {
		if err := rt.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	if err := rt.Vault.Set("gemini/primary", vault.NewSecretString("primary-gemini-key")); err != nil {
		t.Fatalf("vault set primary: %v", err)
	}
	if err := rt.Vault.Set("gemini/backup", vault.NewSecretString("healthy-gemini-key")); err != nil {
		t.Fatalf("vault set backup: %v", err)
	}

	ts := httptest.NewServer(rt.HTTPServer.Handler)
	defer ts.Close()

	// 1. Upload reference image via POST /v1/media/assets
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "ref.png")
	if err != nil {
		t.Fatalf("CreateFormFile: %v", err)
	}
	if _, err := fw.Write(refPNG); err != nil {
		t.Fatalf("Write ref png: %v", err)
	}
	_ = mw.Close()

	uploadResp, err := ts.Client().Post(ts.URL+"/v1/media/assets", mw.FormDataContentType(), &body)
	if err != nil {
		t.Fatalf("upload asset: %v", err)
	}
	defer func() { _ = uploadResp.Body.Close() }()
	if uploadResp.StatusCode != http.StatusCreated {
		raw, _ := io.ReadAll(uploadResp.Body)
		t.Fatalf("upload status=%d body=%s", uploadResp.StatusCode, string(raw))
	}
	var uploaded struct {
		AssetID string `json:"asset_id"`
	}
	if err := json.NewDecoder(uploadResp.Body).Decode(&uploaded); err != nil {
		t.Fatalf("decode uploaded asset: %v", err)
	}

	// 2. Submit async image job; primary 429s and engine fails over to backup seamlessly.
	jobReqBody := `{"kind":"image","model":"gemini-3.1-flash-image-preview","prompt":"studio product shot","aspect_ratio":"16:9","resolution":"2K","reference_ids":["` + uploaded.AssetID + `"],"route_mode":"order"}`
	req, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/v1/media/jobs", strings.NewReader(jobReqBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "gem-e2e-001")
	jobResp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}
	defer func() { _ = jobResp.Body.Close() }()
	if jobResp.StatusCode != http.StatusAccepted {
		raw, _ := io.ReadAll(jobResp.Body)
		t.Fatalf("submit status=%d body=%s", jobResp.StatusCode, string(raw))
	}
	var submitted struct {
		JobID string `json:"job_id"`
	}
	if err := json.NewDecoder(jobResp.Body).Decode(&submitted); err != nil {
		t.Fatalf("decode submit response: %v", err)
	}

	// 3. Poll job until succeeded and verify persisted asset is retrievable.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pollResp, err := ts.Client().Get(ts.URL + "/v1/media/jobs/" + submitted.JobID)
		if err != nil {
			t.Fatalf("poll job: %v", err)
		}
		var jobState struct {
			Phase     domain.JobPhase `json:"phase"`
			Provider  string          `json:"provider"`
			AccountID string          `json:"account_id"`
			MediaURLs []string        `json:"media_urls"`
			ErrorText string          `json:"error_text"`
		}
		_ = json.NewDecoder(pollResp.Body).Decode(&jobState)
		_ = pollResp.Body.Close()

		if jobState.Phase == domain.PhaseFailed {
			t.Fatalf("job failed unexpectedly: %+v", jobState)
		}
		if jobState.Phase == domain.PhaseSucceeded {
			if jobState.Provider != "gemini" || jobState.AccountID != "gem-backup" {
				t.Fatalf("expected failover to gem-backup, got %+v", jobState)
			}
			if failHits.Load() != 1 || okHits.Load() != 1 {
				t.Fatalf("expected 1 fail hit + 1 ok hit, got fail=%d ok=%d", failHits.Load(), okHits.Load())
			}
			if len(jobState.MediaURLs) != 1 || !strings.Contains(jobState.MediaURLs[0], "/v1/media/assets/") {
				t.Fatalf("expected persisted staging asset url, got %v", jobState.MediaURLs)
			}
			// Verify persisted output image bytes can be fetched directly.
			assetPath := jobState.MediaURLs[0]
			if idx := strings.Index(assetPath, "/v1/media/assets/"); idx >= 0 {
				assetPath = assetPath[idx:]
			}
			imgResp, err := ts.Client().Get(ts.URL + assetPath)
			if err != nil {
				t.Fatalf("fetch persisted asset: %v", err)
			}
			gotBytes, _ := io.ReadAll(imgResp.Body)
			_ = imgResp.Body.Close()
			if imgResp.StatusCode != http.StatusOK || !bytes.Equal(gotBytes, outPNG) {
				t.Fatalf("persisted asset mismatch: status=%d len=%d", imgResp.StatusCode, len(gotBytes))
			}
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("timed out waiting for Gemini job to succeed")
}
