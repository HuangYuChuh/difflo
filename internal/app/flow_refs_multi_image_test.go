package app

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"image/color"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

type fakeFlowCombinedBackend struct {
	srv               *httptest.Server
	projectUUID       string
	uploadedVideoUUID string
	mp4Bytes          []byte

	projectCalls     atomic.Int32
	imageUploadCalls atomic.Int32
	videoUploadCalls atomic.Int32
	imageGenCalls    atomic.Int32
	videoGenCalls    atomic.Int32

	mu           sync.Mutex
	pngByPath    map[string][]byte
	seenVideoRPC []string
}

func startFakeFlowCombinedServer(t *testing.T, mp4Bytes []byte) *fakeFlowCombinedBackend {
	t.Helper()
	var upsampleSeq atomic.Int32
	fb := &fakeFlowCombinedBackend{
		projectUUID:       uuid.NewString(),
		uploadedVideoUUID: uuid.NewString(),
		mp4Bytes:          mp4Bytes,
		pngByPath:         make(map[string][]byte),
	}

	fb.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			fb.mu.Lock()
			raw := fb.pngByPath[r.URL.Path]
			fb.mu.Unlock()
			if len(raw) == 0 {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", staging.MimePNG)
			_, _ = w.Write(raw)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/video/") {
			w.Header().Set("Content-Type", staging.MimeMP4)
			_, _ = w.Write(fb.mp4Bytes)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/upload/v1/flow/upload/video/") {
			switch r.Header.Get("X-Goog-Upload-Command") {
			case "start":
				w.Header().Set("X-Goog-Upload-URL", fb.srv.URL+r.URL.Path+"?upload_id=vid-25")
				w.WriteHeader(http.StatusOK)
				return
			case "upload, finalize":
				fb.videoUploadCalls.Add(1)
				_, _ = io.ReadAll(r.Body)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"mediaId": fb.uploadedVideoUUID,
					"media": map[string]any{
						"name": fb.uploadedVideoUUID,
						"mediaMetadata": map[string]any{
							"mediaStatus": map[string]any{
								"mediaGenerationStatus": "MEDIA_GENERATION_STATUS_READY",
							},
						},
					},
				})
				return
			default:
				http.Error(w, "bad upload command", http.StatusBadRequest)
				return
			}
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20261105.10_p0","FdrFJe":"662500","SNlM0e":"at-25","oPEP7c":"flow25@example.com"};</script></body></html>`))
			return
		}

		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		argStr, _ := envelope[0][0][1].(string)
		var arg []any
		_ = json.Unmarshal([]byte(argStr), &arg)

		switch rpcID {
		case "jHPbke":
			fb.projectCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{fb.projectUUID}))))

		case "maseQ":
			seq := fb.imageUploadCalls.Add(1)
			imgUUID := fmt.Sprintf("44444444-5555-4666-8777-%012d", seq)
			imgURL := fmt.Sprintf("%s/image/%s", fb.srv.URL, imgUUID)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("maseQ", []any{imgURL, fb.projectUUID}))))

		case "ogiZ0b":
			batchSeq := int(fb.imageGenCalls.Add(1))
			reqs, _ := arg[1].([]any)
			countFloat, _ := arg[2].(float64)
			count := int(countFloat)
			if count != len(reqs) || count < 1 {
				http.Error(w, "invalid ogiZ0b batch count", http.StatusBadRequest)
				return
			}
			items := make([]any, 0, count)
			for idx := 0; idx < count; idx++ {
				outUUID := uuid.NewString()
				relPath := fmt.Sprintf("/image/gen-%d-%d-%s.png", batchSeq, idx+1, outUUID)
				pngData := makeFlowTestPNG(t, color.RGBA{
					R: uint8((batchSeq*37 + idx*53) % 251),
					G: uint8((batchSeq*71 + idx*29) % 251),
					B: uint8((batchSeq*19 + idx*83) % 251),
					A: 255,
				})
				fb.mu.Lock()
				fb.pngByPath[relPath] = pngData
				fb.mu.Unlock()
				items = append(items, []any{outUUID, fb.srv.URL + relPath})
			}
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{items}))))

		case "SPrCad":
			upSeq := int(upsampleSeq.Add(1))
			outUUID := uuid.NewString()
			relPath := fmt.Sprintf("/image/upsampled-%d-%s.png", upSeq, outUUID)
			pngData := makeFlowTestPNG(t, color.RGBA{
				R: uint8((upSeq * 41) % 251),
				G: uint8((upSeq * 73) % 251),
				B: uint8((upSeq * 97) % 251),
				A: 255,
			})
			fb.mu.Lock()
			fb.pngByPath[relPath] = pngData
			fb.mu.Unlock()
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("SPrCad", []any{fb.srv.URL + relPath}))))

		case "eb1hJf", "nprQif", "MZZa6b", "fZytfe":
			vidSeq := fb.videoGenCalls.Add(1)
			fb.mu.Lock()
			fb.seenVideoRPC = append(fb.seenVideoRPC, rpcID)
			fb.mu.Unlock()
			vidURL := fmt.Sprintf("%s/video/vid-%d.mp4", fb.srv.URL, vidSeq)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame(rpcID, []any{vidURL}))))

		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(fb.srv.Close)
	return fb
}

func assertDistinctPersistedImageURLs(t *testing.T, rt *Runtime, urls []string, wantCount int) {
	t.Helper()
	if len(urls) != wantCount {
		t.Fatalf("len(urls) = %d, want %d (%v)", len(urls), wantCount, urls)
	}
	seen := make(map[string]struct{}, wantCount)
	for idx, u := range urls {
		if !strings.Contains(u, "/v1/media/assets/ast_") {
			t.Fatalf("urls[%d] = %q is not a persisted Difflo asset URL", idx, u)
		}
		if _, dup := seen[u]; dup {
			t.Fatalf("duplicate persisted asset URL %q in batch %v", u, urls)
		}
		seen[u] = struct{}{}

		req := httptest.NewRequest(http.MethodGet, u, nil)
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s returned %d: %s", u, rec.Code, rec.Body.String())
		}
		if ct := rec.Header().Get("Content-Type"); ct != staging.MimePNG {
			t.Fatalf("GET %s Content-Type = %q, want %q", u, ct, staging.MimePNG)
		}
		if rec.Body.Len() == 0 {
			t.Fatalf("GET %s returned empty payload", u)
		}
	}
}

func TestFlowRefsAndMultiImageEndToEndAllEntrypoints(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "flow25@example.com")

	outMP4 := makeFlowTestMP4("issue-25-video-output")
	srcMP4 := makeFlowTestMP4("issue-25-extend-source")
	fb := startFakeFlowCombinedServer(t, outMP4)
	captchaSrv, captchaCalls := startFakeYesCaptchaServer(t, "")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: fb.srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-issue25-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Tier:           "Ultra",
						Enabled:        true,
						MaxConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-issue25"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	ref1 := uploadAssetViaREST(t, rt, "ref1.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 210, G: 30, B: 40, A: 255}))
	ref2 := uploadAssetViaREST(t, rt, "ref2.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 30, G: 210, B: 60, A: 255}))
	ref3 := uploadAssetViaREST(t, rt, "ref3.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 40, G: 60, B: 210, A: 255}))
	srcVid := uploadAssetViaREST(t, rt, "src.mp4", staging.MimeMP4, srcMP4)

	// 1. REST /v1/media/jobs: single reference image + n=2 -> 2 persisted Difflo asset URLs.
	t.Run("rest_single_ref_and_n_2", func(t *testing.T) {
		rawBody, _ := json.Marshal(map[string]any{
			"idempotency_key": "e2e-25-rest-n2",
			"kind":            "image",
			"model":           "gemini-3.1-flash-image",
			"prompt":          "two studio variations of ref1",
			"n":               2,
			"reference_ids":   []string{ref1},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
		}
		var created gateway.JobRecord
		_ = json.Unmarshal(rec.Body.Bytes(), &created)

		done := waitAppJobTerminal(t, rt, created.JobID)
		if done.Phase != domain.PhaseSucceeded {
			t.Fatalf("expected succeeded job, got %+v (err=%+v)", done, done.Error)
		}
		assertDistinctPersistedImageURLs(t, rt, done.MediaURLs, 2)
		if len(done.Assets) != 2 {
			t.Fatalf("expected 2 MediaAssets, got %+v", done.Assets)
		}
	})

	// 2. REST /v1/media/jobs: multi-reference image-to-image + extra.image_count=3 -> 3 persisted Difflo asset URLs.
	t.Run("rest_multi_refs_and_extra_image_count_3", func(t *testing.T) {
		rawBody, _ := json.Marshal(map[string]any{
			"idempotency_key": "e2e-25-rest-extra3",
			"kind":            "image",
			"model":           "gemini-3.1-flash-image-2k",
			"prompt":          "blend all three references into three concepts",
			"reference_ids":   []string{ref1, ref2, ref3},
			"extra":           map[string]string{"image_count": "3"},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
		}
		var created gateway.JobRecord
		_ = json.Unmarshal(rec.Body.Bytes(), &created)

		done := waitAppJobTerminal(t, rt, created.JobID)
		if done.Phase != domain.PhaseSucceeded {
			t.Fatalf("expected succeeded job, got %+v (err=%+v)", done, done.Error)
		}
		assertDistinctPersistedImageURLs(t, rt, done.MediaURLs, 3)
	})

	// 3. OpenAI compatibility /v1/images/generations: n=3 + reference_ids -> 3 persisted Difflo asset URLs.
	t.Run("openai_images_generations_n_3_with_references", func(t *testing.T) {
		rawBody, _ := json.Marshal(map[string]any{
			"idempotency_key": "e2e-25-openai-n3",
			"model":           "gemini-3.1-flash-image",
			"prompt":          "three minimal product renders",
			"n":               3,
			"reference_ids":   []string{ref1, ref2},
		})
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(rawBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("POST /v1/images/generations got %d: %s", rec.Code, rec.Body.String())
		}
		var resp struct {
			Created int64 `json:"created"`
			Data    []struct {
				URL string `json:"url"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode openai response: %v", err)
		}
		urls := make([]string, 0, len(resp.Data))
		for _, item := range resp.Data {
			urls = append(urls, item.URL)
		}
		assertDistinctPersistedImageURLs(t, rt, urls, 3)
	})

	// 4. MCP generate_image: both n=2 and extra.image_count=3 with reference_ids.
	t.Run("mcp_generate_image_n_and_extra_image_count", func(t *testing.T) {
		for idx, args := range []struct {
			want int
			body map[string]any
		}{
			{
				want: 2,
				body: map[string]any{
					"idempotency_key": "e2e-25-mcp-n2",
					"model":           "gemini-3.1-flash-image",
					"prompt":          "two watercolor studies",
					"n":               2,
					"reference_ids":   []string{ref2, ref3},
				},
			},
			{
				want: 3,
				body: map[string]any{
					"idempotency_key": "e2e-25-mcp-extra3",
					"model":           "gemini-3.1-flash-image",
					"prompt":          "three ink sketches",
					"reference_ids":   []string{ref1},
					"extra":           map[string]string{"image_count": "3"},
				},
			},
		} {
			raw := callMCPToolJSON(t, rt, 500+idx, mcp.ToolGenerateImage, args.body)
			var mcpResp struct {
				Result struct {
					IsError           bool                    `json:"isError"`
					StructuredContent mcp.GenerateImageOutput `json:"structuredContent"`
				} `json:"result"`
			}
			if err := json.Unmarshal(raw, &mcpResp); err != nil {
				t.Fatalf("decode mcp response: %v (%s)", err, string(raw))
			}
			if mcpResp.Result.IsError || mcpResp.Result.StructuredContent.Phase != domain.PhaseSucceeded {
				t.Fatalf("unexpected mcp error: %s", string(raw))
			}
			assertDistinctPersistedImageURLs(t, rt, mcpResp.Result.StructuredContent.MediaURLs, args.want)
		}
	})

	// 5. Video reference generation: first frame, first/last frame, multi-reference (veo-3.1-lite & omni-1.2-flash), and omni-1.2-flash-extend non-regression.
	t.Run("video_first_first_last_multi_ref_and_extend_non_regression", func(t *testing.T) {
		videoSpecs := []struct {
			name string
			spec map[string]any
		}{
			{
				name: "veo_first_frame",
				spec: map[string]any{"idempotency_key": "e2e-25-vid-start", "kind": "video", "model": "veo-3.1-lite", "prompt": "push in from first frame", "duration_sec": 4, "reference_ids": []string{ref1}},
			},
			{
				name: "veo_first_last_frame",
				spec: map[string]any{"idempotency_key": "e2e-25-vid-fl", "kind": "video", "model": "veo-3.1-lite", "prompt": "interpolate first to last", "duration_sec": 6, "reference_ids": []string{ref1, ref2}},
			},
			{
				name: "veo_multi_reference",
				spec: map[string]any{"idempotency_key": "e2e-25-vid-r2v", "kind": "video", "model": "veo-3.1-lite", "prompt": "combine three references", "duration_sec": 8, "reference_ids": []string{ref1, ref2, ref3}},
			},
			{
				name: "omni_multi_reference",
				spec: map[string]any{"idempotency_key": "e2e-25-omni-r2v", "kind": "video", "model": "omni-1.2-flash", "prompt": "omni multi reference scene", "duration_sec": 8, "reference_ids": []string{ref1, ref2}},
			},
			{
				name: "omni_extend_source_video",
				spec: map[string]any{"idempotency_key": "e2e-25-omni-ext", "kind": "video", "model": "omni-1.2-flash-extend", "prompt": "continue smoothly", "duration_sec": 5, "reference_ids": []string{srcVid}},
			},
		}
		for _, tc := range videoSpecs {
			rawBody, _ := json.Marshal(tc.spec)
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(rawBody))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("%s POST /v1/media/jobs got %d: %s", tc.name, rec.Code, rec.Body.String())
			}
			var created gateway.JobRecord
			_ = json.Unmarshal(rec.Body.Bytes(), &created)
			done := waitAppJobTerminal(t, rt, created.JobID)
			if done.Phase != domain.PhaseSucceeded || len(done.MediaURLs) != 1 {
				t.Fatalf("%s failed: %+v (err=%+v)", tc.name, done, done.Error)
			}
			assertDiffloVideoAssetURL(t, rt, done.MediaURLs[0], outMP4)
		}

		fb.mu.Lock()
		gotVideoRPCs := slices.Clone(fb.seenVideoRPC)
		fb.mu.Unlock()
		wantVideoRPCs := []string{"eb1hJf", "nprQif", "MZZa6b", "MZZa6b", "fZytfe"}
		if !slices.Equal(gotVideoRPCs, wantVideoRPCs) {
			t.Fatalf("video RPC sequence = %v, want %v", gotVideoRPCs, wantVideoRPCs)
		}
	})

	// 6. Prepare-phase zero-charge & zero-upstream-call verification across REST, OpenAI compat, and MCP.
	t.Run("prepare_failures_incur_zero_upstream_calls_and_zero_ledger_charge", func(t *testing.T) {
		// Create an on-disk asset with valid SHA-256 metadata claiming image/png whose raw payload has GIF89a magic bytes.
		assetsDir := filepath.Join(dataDir, "assets")
		badPayload := []byte("GIF89a-not-supported-by-flow")
		badSum := sha256.Sum256(badPayload)
		badHex := hex.EncodeToString(badSum[:])
		corruptAssetID := "ast_" + badHex[:24]
		metaJSON := fmt.Sprintf(
			`{"asset_id":%q,"filename":"bad.png","mime_type":"image/png","size_bytes":%d,"sha256":%q,"created_at":"2026-12-30T00:00:00Z"}`,
			corruptAssetID, len(badPayload), badHex,
		)
		if err := os.WriteFile(filepath.Join(assetsDir, corruptAssetID+".png"), badPayload, 0o600); err != nil {
			t.Fatalf("write spoofed magic-byte blob: %v", err)
		}
		if err := os.WriteFile(filepath.Join(assetsDir, corruptAssetID+".meta.json"), []byte(metaJSON), 0o600); err != nil {
			t.Fatalf("write spoofed magic-byte meta: %v", err)
		}

		snapsBefore, err := rt.Ledger.Snapshot(ctx)
		if err != nil || len(snapsBefore) != 1 {
			t.Fatalf("Ledger.Snapshot before: snaps=%+v err=%v", snapsBefore, err)
		}
		balanceBefore := snapsBefore[0].Buckets[0].Remaining
		imgUploadsBefore := fb.imageUploadCalls.Load()
		vidUploadsBefore := fb.videoUploadCalls.Load()
		imgGenBefore := fb.imageGenCalls.Load()
		vidGenBefore := fb.videoGenCalls.Load()
		captchaBefore := captchaCalls.Load()

		invalidRESTBodies := []map[string]any{
			{
				"idempotency_key": "bad-25-missing-img-ref",
				"kind":            "image",
				"model":           "gemini-3.1-flash-image-4k",
				"prompt":          "missing ref on 4k",
				"reference_ids":   []string{"ast_000000000000000000000000"},
			},
			{
				"idempotency_key": "bad-25-mp4-on-image",
				"kind":            "image",
				"model":           "gemini-3.1-flash-image",
				"prompt":          "video passed to image gen",
				"reference_ids":   []string{srcVid},
			},
			{
				"idempotency_key": "bad-25-corrupt-magic-bytes",
				"kind":            "image",
				"model":           "gemini-3.1-flash-image",
				"prompt":          "corrupt magic bytes",
				"reference_ids":   []string{corruptAssetID},
			},
			{
				"idempotency_key": "bad-25-extra-count-0",
				"kind":            "image",
				"model":           "gemini-3.1-flash-image",
				"prompt":          "zero image_count",
				"extra":           map[string]string{"image_count": "0"},
			},
			{
				"idempotency_key": "bad-25-extra-count-5",
				"kind":            "image",
				"model":           "gemini-3.1-flash-image",
				"prompt":          "five image_count",
				"extra":           map[string]string{"image_count": "5"},
			},
			{
				"idempotency_key": "bad-25-missing-vid-ref",
				"kind":            "video",
				"model":           "veo-3.1-lite",
				"prompt":          "missing video ref",
				"reference_ids":   []string{"ast_000000000000000000000000"},
			},
			{
				"idempotency_key": "bad-25-too-many-vid-refs",
				"kind":            "video",
				"model":           "veo-3.1-lite",
				"prompt":          "four refs on veo",
				"reference_ids":   []string{ref1, ref2, ref3, ref1},
			},
			{
				"idempotency_key": "bad-25-png-on-extend",
				"kind":            "video",
				"model":           "omni-1.2-flash-extend",
				"prompt":          "png passed to extend",
				"reference_ids":   []string{ref1},
			},
		}

		for _, payload := range invalidRESTBodies {
			raw, _ := json.Marshal(payload)
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(raw))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("POST /v1/media/jobs (%v) got %d: %s", payload["idempotency_key"], rec.Code, rec.Body.String())
			}
			var created gateway.JobRecord
			_ = json.Unmarshal(rec.Body.Bytes(), &created)
			done := waitAppJobTerminal(t, rt, created.JobID)
			if done.Phase != domain.PhaseFailed || done.Error == nil || done.Error.Code != "invalid_parameter" {
				t.Fatalf("expected failed invalid_parameter for %v, got phase=%s err=%+v", payload["idempotency_key"], done.Phase, done.Error)
			}
		}

		// OpenAI compat n=5 (> Flow max 4) fails in Prepare with 400 invalid_request_error and zero charge.
		openAIBadReq := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"idempotency_key":"bad-25-openai-n5","model":"gemini-3.1-flash-image","prompt":"five","n":5}`))
		openAIBadReq.Header.Set("Content-Type", "application/json")
		openAIBadRec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(openAIBadRec, openAIBadReq)
		if openAIBadRec.Code != http.StatusBadRequest {
			t.Fatalf("OpenAI n=5 expected 400, got %d: %s", openAIBadRec.Code, openAIBadRec.Body.String())
		}

		// MCP generate_image with missing reference_id fails in Prepare with isError=true and zero charge.
		rawMCPBad := callMCPToolJSON(t, rt, 777, mcp.ToolGenerateImage, map[string]any{
			"idempotency_key": "bad-25-mcp-missing-ref",
			"model":           "gemini-3.1-flash-image",
			"prompt":          "missing ref",
			"reference_ids":   []string{"ast_000000000000000000000000"},
		})
		var mcpBadResp struct {
			Result struct {
				IsError           bool                    `json:"isError"`
				StructuredContent mcp.GenerateImageOutput `json:"structuredContent"`
			} `json:"result"`
		}
		if err := json.Unmarshal(rawMCPBad, &mcpBadResp); err != nil {
			t.Fatalf("decode mcp bad response: %v", err)
		}
		if !mcpBadResp.Result.IsError || mcpBadResp.Result.StructuredContent.Phase != domain.PhaseFailed {
			t.Fatalf("expected MCP generate_image failure on missing ref, got %s", string(rawMCPBad))
		}

		if fb.imageUploadCalls.Load() != imgUploadsBefore ||
			fb.videoUploadCalls.Load() != vidUploadsBefore ||
			fb.imageGenCalls.Load() != imgGenBefore ||
			fb.videoGenCalls.Load() != vidGenBefore {
			t.Fatalf("Prepare failures triggered upstream calls: imgUp=%d->%d vidUp=%d->%d imgGen=%d->%d vidGen=%d->%d",
				imgUploadsBefore, fb.imageUploadCalls.Load(),
				vidUploadsBefore, fb.videoUploadCalls.Load(),
				imgGenBefore, fb.imageGenCalls.Load(),
				vidGenBefore, fb.videoGenCalls.Load(),
			)
		}
		if captchaCalls.Load() != captchaBefore {
			t.Fatalf("Prepare failures triggered captcha calls: %d -> %d", captchaBefore, captchaCalls.Load())
		}

		snapsAfter, err := rt.Ledger.Snapshot(ctx)
		if err != nil || len(snapsAfter) != 1 {
			t.Fatalf("Ledger.Snapshot after: snaps=%+v err=%v", snapsAfter, err)
		}
		afterAcc := snapsAfter[0]
		if afterAcc.Buckets[0].Remaining != balanceBefore {
			t.Fatalf("Prepare failures deducted ledger credits: remaining=%v, want %v", afterAcc.Buckets[0].Remaining, balanceBefore)
		}
		if !afterAcc.Enabled || afterAcc.ConsecutiveFailures != 0 || afterAcc.ActiveSlots != 0 || afterAcc.Health.CooldownUntil != nil {
			t.Fatalf("Prepare validation failures must not penalize healthy account: %+v", afterAcc)
		}
	})
}

func TestMultiAccountInvalidSpecShortCircuitsWithoutClobberingOrPenalizing(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	// Intentionally seed neither flow-1 nor flow-2: Prepare must still validate spec first
	// and short-circuit remaining Flow accounts on ErrInvalidSpec without clobbering invalid_parameter.
	fb := startFakeFlowCombinedServer(t, makeFlowTestMP4("unused"))
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: fb.srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-multi-acc",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Tier:           "Plus",
						Enabled:        true,
						MaxConcurrency: 2,
						Buckets:        []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
					},
					{
						ID:             "flow-2",
						Tier:           "Ultra",
						Enabled:        true,
						MaxConcurrency: 2,
						Buckets:        []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-multi-acc"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	raw, _ := json.Marshal(map[string]any{
		"idempotency_key": "multi-acc-invalid-n5",
		"kind":            "image",
		"model":           "gemini-3.1-flash-image",
		"prompt":          "five variants",
		"n":               5,
	})
	req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
	}
	var created gateway.JobRecord
	_ = json.Unmarshal(rec.Body.Bytes(), &created)

	done := waitAppJobTerminal(t, rt, created.JobID)
	if done.Phase != domain.PhaseFailed || done.Error == nil || done.Error.Code != "invalid_parameter" {
		t.Fatalf("expected invalid_parameter, got phase=%s err=%+v", done.Phase, done.Error)
	}

	engJob, err := rt.Engine.Get(created.JobID)
	if err != nil {
		t.Fatalf("Engine.Get: %v", err)
	}
	if len(engJob.Attempts) != 1 {
		t.Fatalf("expected same-provider ErrInvalidSpec to short-circuit after 1 attempt, got %d attempts: %+v", len(engJob.Attempts), engJob.Attempts)
	}

	snaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Ledger.Snapshot: %v", err)
	}
	for _, acc := range snaps {
		if acc.ConsecutiveFailures != 0 || acc.Health.CooldownUntil != nil || acc.Buckets[0].Remaining != 100 {
			t.Fatalf("account %s unexpectedly penalized or charged: %+v", acc.ID, acc)
		}
	}
}
