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
	"slices"
	"strings"
	"sync"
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

func TestBuildFromConfigGeminiOpenAIImagesGenerationsEndToEnd(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-openai-e2e")
	outPNG := makeSmallPNG(t)
	outB64 := base64.StdEncoding.EncodeToString(outPNG)

	var (
		mu      sync.Mutex
		gotPath string
		gotKey  string
		gotBody map[string]any
	)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var decoded map[string]any
		_ = json.NewDecoder(r.Body).Decode(&decoded)
		mu.Lock()
		gotPath = r.URL.Path
		gotKey = r.Header.Get("x-goog-api-key")
		gotBody = decoded
		mu.Unlock()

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
	defer upstream.Close()

	bypass := true
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"gemini": {
				Channel:      domain.ChannelOfficialAPI,
				BypassProxy:  &bypass,
				Endpoint:     upstream.URL,
				DefaultModel: "gemini-3.1-flash-image-preview",
				ModelMap: map[string]string{
					"gemini-3.1-flash-image-preview": "gemini-3.1-flash-image",
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "gem-openai",
						Enabled:        true,
						Priority:       1,
						VaultKey:       "gemini/openai",
						DailySoftLimit: 20,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, DailySoftLimit: 20},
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
	defer func() { _ = rt.Close(ctx) }()

	if err := rt.Vault.Set("gemini/openai", vault.NewSecretString("openai-bridge-gemini-key")); err != nil {
		t.Fatalf("vault set: %v", err)
	}

	ts := httptest.NewServer(rt.HTTPServer.Handler)
	defer ts.Close()

	rt.PublicBaseURL = ts.URL

	reqBody := `{"model":"auto","prompt":"minimalist desk lamp","size":"1792x1024"}`
	resp, err := ts.Client().Post(ts.URL+"/v1/images/generations", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("POST /v1/images/generations: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("OpenAI status=%d body=%s", resp.StatusCode, string(raw))
	}

	var oaiResp struct {
		Created int64 `json:"created"`
		Data    []struct {
			URL string `json:"url"`
		} `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&oaiResp); err != nil {
		t.Fatalf("decode openai response: %v", err)
	}
	if len(oaiResp.Data) != 1 || !strings.HasPrefix(oaiResp.Data[0].URL, ts.URL+"/v1/media/assets/") {
		t.Fatalf("expected persisted asset URL under gateway, got %+v", oaiResp)
	}

	mu.Lock()
	pathSnap := gotPath
	keySnap := gotKey
	bodySnap := gotBody
	mu.Unlock()

	if pathSnap != "/v1beta/models/gemini-3.1-flash-image:generateContent" {
		t.Fatalf("unexpected upstream path: %q", pathSnap)
	}
	if keySnap != "openai-bridge-gemini-key" {
		t.Fatalf("unexpected x-goog-api-key: %q", keySnap)
	}
	genCfg, _ := bodySnap["generationConfig"].(map[string]any)
	imgCfg, _ := genCfg["imageConfig"].(map[string]any)
	if imgCfg["aspectRatio"] != "16:9" || imgCfg["imageSize"] != "1K" {
		t.Fatalf("expected size 1792x1024 mapped to aspectRatio=16:9 imageSize=1K, got %+v", imgCfg)
	}

	imgResp, err := ts.Client().Get(oaiResp.Data[0].URL)
	if err != nil {
		t.Fatalf("download persisted image: %v", err)
	}
	imgBytes, _ := io.ReadAll(imgResp.Body)
	_ = imgResp.Body.Close()
	if imgResp.StatusCode != http.StatusOK || !bytes.Equal(imgBytes, outPNG) {
		t.Fatalf("persisted image mismatch: status=%d len=%d", imgResp.StatusCode, len(imgBytes))
	}
}

func TestBuildFromConfigGeminiMCPGenerateImageEndToEnd(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-mcp-e2e")
	refPNG := makeSmallPNG(t)
	outPNG := makeSmallPNG(t)
	outB64 := base64.StdEncoding.EncodeToString(outPNG)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/models/gemini-3.1-flash-image-preview:generateContent" {
			http.Error(w, "unexpected path: "+r.URL.Path, http.StatusNotFound)
			return
		}
		if r.Header.Get("x-goog-api-key") != "mcp-gemini-key" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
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
	defer upstream.Close()

	bypass := true
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"gemini": {
				Channel:      domain.ChannelOfficialAPI,
				BypassProxy:  &bypass,
				Endpoint:     upstream.URL,
				DefaultModel: "gemini-3.1-flash-image-preview",
				Accounts: []config.AccountConfig{
					{
						ID:       "gem-mcp",
						Enabled:  true,
						VaultKey: "gemini/mcp",
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, DailySoftLimit: 10},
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
	defer func() { _ = rt.Close(ctx) }()

	if err := rt.Vault.Set("gemini/mcp", vault.NewSecretString("mcp-gemini-key")); err != nil {
		t.Fatalf("vault set: %v", err)
	}

	ts := httptest.NewServer(rt.HTTPServer.Handler)
	defer ts.Close()
	rt.PublicBaseURL = ts.URL

	// Stage reference image asset.
	meta, err := rt.AssetStore.Save(ctx, "ref.png", "image/png", refPNG)
	if err != nil {
		t.Fatalf("AssetStore.Save: %v", err)
	}

	mcpCall := `{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"generate_image","_meta":{"progressToken":"tok-gem-1"},"arguments":{"prompt":"architectural sketch","model":"auto","aspect_ratio":"16:9","resolution":"2K","reference_ids":["` + meta.AssetID + `"]}}}`
	mcpReq, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL+"/mcp", strings.NewReader(mcpCall))
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Accept", "application/json, text/event-stream")

	mcpResp, err := ts.Client().Do(mcpReq)
	if err != nil {
		t.Fatalf("POST /mcp: %v", err)
	}
	rawMCP, _ := io.ReadAll(mcpResp.Body)
	_ = mcpResp.Body.Close()
	if mcpResp.StatusCode != http.StatusOK {
		t.Fatalf("MCP status=%d body=%s", mcpResp.StatusCode, string(rawMCP))
	}

	// Extract final JSON-RPC response object (supports either direct JSON or SSE data lines).
	var rpcPayload []byte
	if strings.Contains(mcpResp.Header.Get("Content-Type"), "text/event-stream") {
		for _, line := range strings.Split(string(rawMCP), "\n") {
			trimmed := strings.TrimSpace(line)
			if after, ok := strings.CutPrefix(trimmed, "data:"); ok {
				candidate := strings.TrimSpace(after)
				if strings.Contains(candidate, `"id":42`) {
					rpcPayload = []byte(candidate)
				}
			}
		}
	} else {
		rpcPayload = rawMCP
	}
	if len(rpcPayload) == 0 {
		t.Fatalf("missing JSON-RPC id=42 response in MCP payload: %s", string(rawMCP))
	}

	var rpcResp struct {
		Result struct {
			IsError           bool `json:"isError"`
			StructuredContent struct {
				Provider  string          `json:"provider"`
				AccountID string          `json:"account_id"`
				Phase     domain.JobPhase `json:"phase"`
				MediaURLs []string        `json:"media_urls"`
				Assets    []struct {
					AssetID string `json:"asset_id"`
					URL     string `json:"url"`
				} `json:"assets"`
			} `json:"structuredContent"`
		} `json:"result"`
	}
	if err := json.Unmarshal(rpcPayload, &rpcResp); err != nil {
		t.Fatalf("decode MCP JSON-RPC result: %v (raw=%s)", err, string(rpcPayload))
	}
	sc := rpcResp.Result.StructuredContent
	if rpcResp.Result.IsError || sc.Phase != domain.PhaseSucceeded || sc.Provider != "gemini" || sc.AccountID != "gem-mcp" {
		t.Fatalf("unexpected MCP generate_image result: %+v", rpcResp.Result)
	}
	if len(sc.MediaURLs) != 1 || len(sc.Assets) != 1 || !strings.HasPrefix(sc.Assets[0].URL, ts.URL+"/v1/media/assets/") {
		t.Fatalf("expected persisted media asset in MCP output, got %+v", sc)
	}

	assetResp, err := ts.Client().Get(sc.Assets[0].URL)
	if err != nil {
		t.Fatalf("fetch MCP asset: %v", err)
	}
	assetBytes, _ := io.ReadAll(assetResp.Body)
	_ = assetResp.Body.Close()
	if assetResp.StatusCode != http.StatusOK || !bytes.Equal(assetBytes, outPNG) {
		t.Fatalf("persisted MCP asset bytes mismatch: status=%d len=%d", assetResp.StatusCode, len(assetBytes))
	}
}

func TestBuildFromConfigGeminiQuoteDryRunAndDoctorOfflineVsProbe(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-quote-probe")
	const secret = "AIzaDoctorProbeSecret9988776655"

	var upstreamHits atomic.Int32
	var probeStatus atomic.Int32
	probeStatus.Store(http.StatusOK)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.Method == http.MethodGet && r.URL.Path == "/v1beta/models" {
			code := int(probeStatus.Load())
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			if code == http.StatusOK {
				_, _ = w.Write([]byte(`{"models":[{"name":"models/gemini-3.1-flash-image-preview"},{"name":"models/gemini-2.5-flash-image"}]}`))
			} else {
				_, _ = w.Write([]byte(`{"error":{"code":401,"status":"UNAUTHENTICATED","message":"invalid key ` + secret + `"}}`))
			}
			return
		}
		http.Error(w, "unexpected request", http.StatusNotFound)
	}))
	defer upstream.Close()

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"gemini": {
				Channel:  domain.ChannelOfficialAPI,
				Endpoint: upstream.URL,
				Accounts: []config.AccountConfig{
					{
						ID:             "gem-sub",
						Enabled:        true,
						Priority:       1,
						VaultKey:       "gemini/sub",
						DailySoftLimit: 25,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, DailySoftLimit: 25},
						},
					},
					{
						ID:           "gem-payg",
						Enabled:      true,
						Priority:     2,
						VaultKey:     "gemini/payg",
						CostPerImage: 0.04,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketPaygCash, Remaining: 50, KnownExact: true},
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
	defer func() { _ = rt.Close(ctx) }()

	_ = rt.Vault.Set("gemini/sub", vault.NewSecretString(secret))
	_ = rt.Vault.Set("gemini/payg", vault.NewSecretString(secret))

	ts := httptest.NewServer(rt.HTTPServer.Handler)
	defer ts.Close()

	// 1. POST /v1/media/quote dry-run with 3 reference IDs (within default MaxReferences=14).
	quoteBody := `{"kind":"image","model":"auto","prompt":"poster concept","aspect_ratio":"16:9","resolution":"2K","reference_ids":["r1","r2","r3"],"route_mode":"smart_burn"}`
	qResp, err := ts.Client().Post(ts.URL+"/v1/media/quote", "application/json", strings.NewReader(quoteBody))
	if err != nil {
		t.Fatalf("POST /v1/media/quote: %v", err)
	}
	defer func() { _ = qResp.Body.Close() }()
	if qResp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(qResp.Body)
		t.Fatalf("quote status=%d body=%s", qResp.StatusCode, string(raw))
	}
	var quoted struct {
		Candidates []struct {
			Provider   string            `json:"provider"`
			AccountID  string            `json:"account_id"`
			BucketKind domain.BucketKind `json:"bucket_kind"`
		} `json:"candidates"`
	}
	if err := json.NewDecoder(qResp.Body).Decode(&quoted); err != nil {
		t.Fatalf("decode quote: %v", err)
	}
	if len(quoted.Candidates) != 2 ||
		quoted.Candidates[0].AccountID != "gem-sub" || quoted.Candidates[0].BucketKind != domain.BucketMonthlySub ||
		quoted.Candidates[1].AccountID != "gem-payg" || quoted.Candidates[1].BucketKind != domain.BucketPaygCash {
		t.Fatalf("unexpected dry-run quote ranking: %+v", quoted.Candidates)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("quote dry-run must make zero upstream requests, got %d", upstreamHits.Load())
	}

	// Verify default conservative MaxConcurrency=2 and zero credit deduction.
	quotaSnap, err := rt.Quota(ctx, false)
	if err != nil {
		t.Fatalf("Quota: %v", err)
	}
	for _, acc := range quotaSnap.Accounts {
		if acc.MaxConcurrency != 2 {
			t.Fatalf("expected default gemini MaxConcurrency=2 for %s, got %d", acc.ID, acc.MaxConcurrency)
		}
		if acc.ID == "gem-payg" && acc.Buckets[0].Remaining != 50 {
			t.Fatalf("quote dry-run mutated balance: %+v", acc.Buckets)
		}
	}

	// 2. Default Doctor(ctx) must remain strictly offline (zero upstream requests).
	docOffline, err := rt.Doctor(ctx)
	if err != nil || !docOffline.Ready || len(docOffline.Probes) != 0 {
		t.Fatalf("unexpected offline doctor: %+v err=%v", docOffline, err)
	}
	if upstreamHits.Load() != 0 {
		t.Fatalf("default offline Doctor made %d upstream call(s)", upstreamHits.Load())
	}

	// 3. Explicit DoctorWithOptions(Probe: true) probes GET /v1beta/models.
	docProbed, err := rt.DoctorWithOptions(ctx, DoctorOptions{Probe: true, AccountID: "gem-sub"})
	if err != nil || !docProbed.Ready || len(docProbed.Probes) != 1 {
		t.Fatalf("expected healthy probe report, got %+v err=%v", docProbed, err)
	}
	if docProbed.Probes[0].Status != "ok" || !slices.Equal(docProbed.Probes[0].Models, []string{"gemini-3.1-flash-image-preview", "gemini-2.5-flash-image"}) {
		t.Fatalf("unexpected probe models: %+v", docProbed.Probes[0])
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected 1 probe request, got %d", upstreamHits.Load())
	}

	// 4. Failing 401 probe marks Ready=false and redacts raw secret.
	probeStatus.Store(http.StatusUnauthorized)
	docFailed, err := rt.DoctorWithOptions(ctx, DoctorOptions{Probe: true, AccountID: "gem-sub"})
	if err == nil || docFailed.Ready || docFailed.Status != "degraded" {
		t.Fatalf("expected degraded probe failure, got %+v err=%v", docFailed, err)
	}
	rawJSON, _ := json.Marshal(docFailed)
	if strings.Contains(string(rawJSON), secret) || strings.Contains(err.Error(), secret) {
		t.Fatalf("probe failure leaked raw secret: json=%s err=%v", string(rawJSON), err)
	}
}
