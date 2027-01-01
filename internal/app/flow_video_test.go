package app

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image/color"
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
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func makeFlowTestMP4(tag string) []byte {
	hdr := []byte{
		0x00, 0x00, 0x00, 0x18,
		'f', 't', 'y', 'p',
		'i', 's', 'o', 'm',
		0x00, 0x00, 0x02, 0x00,
		'i', 's', 'o', 'm',
		'm', 'p', '4', '2',
	}
	return append(hdr, []byte(tag)...)
}

type fakeFlowVideoBackend struct {
	srv                *httptest.Server
	mp4Bytes           []byte
	projectUUID        string
	uploadedVideoUUID  string
	projectCalls       atomic.Int32
	imageUploadCalls   atomic.Int32
	videoUploadCalls   atomic.Int32
	videoGenCalls      atomic.Int32
	mu                 sync.Mutex
	seenRPCs           []string
	seenModels         []string
	boundExtendSources []string
}

func startFakeFlowVideoServer(t *testing.T, mp4Bytes []byte) *fakeFlowVideoBackend {
	t.Helper()
	fb := &fakeFlowVideoBackend{
		mp4Bytes:          mp4Bytes,
		projectUUID:       uuid.NewString(),
		uploadedVideoUUID: uuid.NewString(),
	}
	opUUID := uuid.NewString()
	mediaNameUUID := uuid.NewString()

	fb.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/video/") {
			w.Header().Set("Content-Type", staging.MimeMP4)
			_, _ = w.Write(fb.mp4Bytes)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/upload/v1/flow/upload/video/") {
			switch r.Header.Get("X-Goog-Upload-Command") {
			case "start":
				w.Header().Set("X-Goog-Upload-URL", fb.srv.URL+r.URL.Path+"?upload_id=vid-up-1")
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
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"777111","SNlM0e":"at-vid-1","oPEP7c":"flowvid@example.com"};</script></body></html>`))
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
			imgUUID := fmt.Sprintf("22222222-3333-4444-8555-%012d", seq)
			imgURL := fmt.Sprintf("%s/image/%s", fb.srv.URL, imgUUID)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("maseQ", []any{imgURL, fb.projectUUID}))))

		case "YhhmEf", "eb1hJf", "nprQif", "MZZa6b", "fZytfe":
			callNum := fb.videoGenCalls.Add(1)
			reqs, _ := arg[0].([]any)
			req0, _ := reqs[0].([]any)
			var modelKey string
			switch rpcID {
			case "MZZa6b", "fZytfe":
				modelKey, _ = req0[2].(string)
			default:
				modelKey, _ = req0[1].(string)
			}
			fb.mu.Lock()
			fb.seenRPCs = append(fb.seenRPCs, rpcID)
			fb.seenModels = append(fb.seenModels, modelKey)
			if rpcID == "fZytfe" {
				if srcBox, ok := req0[0].([]any); ok && len(srcBox) == 2 {
					srcID, _ := srcBox[1].(string)
					fb.boundExtendSources = append(fb.boundExtendSources, srcID)
				}
			}
			fb.mu.Unlock()

			if callNum == 1 {
				// First job exercises async jwpduf polling end-to-end.
				meta := make([]any, 9)
				meta[8] = []any{1}
				rec := []any{opUUID, fb.projectUUID, mediaNameUUID, nil, nil, meta}
				_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame(rpcID, []any{[]any{rec}}))))
				return
			}
			vidURL := fmt.Sprintf("%s/video/out-%d.mp4", fb.srv.URL, callNum)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame(rpcID, []any{vidURL}))))

		case "jwpduf":
			vidURL := fmt.Sprintf("%s/video/polled-%s.mp4", fb.srv.URL, opUUID)
			meta := make([]any, 9)
			meta[8] = []any{3}
			rec := []any{opUUID, fb.projectUUID, mediaNameUUID, nil, nil, meta, vidURL}
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jwpduf", []any{[]any{rec}}))))

		default:
			http.Error(w, "unknown rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(fb.srv.Close)
	return fb
}

func uploadAssetViaREST(t *testing.T, rt *Runtime, filename, contentType string, raw []byte) string {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"filename":     filename,
		"content_type": contentType,
		"data_base64":  base64.StdEncoding.EncodeToString(raw),
	})
	if err != nil {
		t.Fatalf("marshal upload payload: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/media/assets", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/media/assets %s got %d: %s", filename, rec.Code, rec.Body.String())
	}
	var uploaded gateway.AssetUploadResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &uploaded); err != nil {
		t.Fatalf("decode upload response: %v", err)
	}
	return uploaded.AssetID
}

func callMCPToolJSON(t *testing.T, rt *Runtime, reqID int, toolName string, args map[string]any) []byte {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      reqID,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      toolName,
			"arguments": args,
		},
	})
	if err != nil {
		t.Fatalf("marshal mcp tool call: %v", err)
	}
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /mcp (%s) got %d: %s", toolName, rec.Code, rec.Body.String())
	}
	var lastDataLine string
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		if data, ok := strings.CutPrefix(strings.TrimSpace(line), "data:"); ok {
			if trimmed := strings.TrimSpace(data); trimmed != "" {
				lastDataLine = trimmed
			}
		}
	}
	if lastDataLine == "" {
		lastDataLine = strings.TrimSpace(rec.Body.String())
	}
	return []byte(lastDataLine)
}

func assertDiffloVideoAssetURL(t *testing.T, rt *Runtime, assetURL string, wantBytes []byte) {
	t.Helper()
	if !strings.Contains(assetURL, "/v1/media/assets/ast_") {
		t.Fatalf("expected stable Difflo asset URL, got %q", assetURL)
	}
	req := httptest.NewRequest(http.MethodGet, assetURL, nil)
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET %s got %d: %s", assetURL, rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != staging.MimeMP4 {
		t.Fatalf("GET %s Content-Type = %q, want %q", assetURL, ct, staging.MimeMP4)
	}
	if !bytes.Equal(rec.Body.Bytes(), wantBytes) {
		t.Fatalf("GET %s bytes mismatch: got %d bytes, want %d", assetURL, rec.Body.Len(), len(wantBytes))
	}
}

func TestFlowVideoEndToEndRESTAndMCP(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "flowvid@example.com")

	outputMP4 := makeFlowTestMP4("generated-flow-video-payload")
	sourceMP4 := makeFlowTestMP4("source-clip-for-extend")
	fb := startFakeFlowVideoServer(t, outputMP4)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: fb.srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-video-e2e-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Tier:           "Plus",
						Enabled:        true,
						MaxConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 200, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	// Stage reference images and source video via REST POST /v1/media/assets.
	refImg1 := uploadAssetViaREST(t, rt, "ref1.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 220, G: 40, B: 40, A: 255}))
	refImg2 := uploadAssetViaREST(t, rt, "ref2.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 40, G: 220, B: 80, A: 255}))
	refImg3 := uploadAssetViaREST(t, rt, "ref3.png", staging.MimePNG, makeFlowTestPNG(t, color.RGBA{R: 40, G: 90, B: 220, A: 255}))
	srcVidID := uploadAssetViaREST(t, rt, "src.mp4", staging.MimeMP4, sourceMP4)

	// Verify /v1/media/quote routes Flow video models.
	quoteReq := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"video","model":"omni-1.2-flash","prompt":"waves","duration_sec":15,"aspect_ratio":"landscape","resolution":"360p"}`))
	quoteReq.Header.Set("Content-Type", "application/json")
	quoteRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(quoteRec, quoteReq)
	if quoteRec.Code != http.StatusOK || !strings.Contains(quoteRec.Body.String(), `"flow-1"`) {
		t.Fatalf("POST /v1/media/quote expected flow-1 candidate, got %d: %s", quoteRec.Code, quoteRec.Body.String())
	}

	// 1. REST video submissions across omni-1.2-flash, veo-3.1-lite (T2V, first/last, multi-ref), and omni-1.2-flash-extend.
	restCases := []struct {
		name string
		spec map[string]any
	}{
		{
			name: "rest_omni_3s_landscape_720p_polled",
			spec: map[string]any{"idempotency_key": "rest-vid-omni-3s", "kind": "video", "model": "omni-1.2-flash", "prompt": "waves crashing against cliffs", "duration_sec": 3, "aspect_ratio": "landscape", "resolution": "720p"},
		},
		{
			name: "rest_omni_15s_portrait_360p",
			spec: map[string]any{"idempotency_key": "rest-vid-omni-15s", "kind": "video", "model": "omni-1.2-flash", "prompt": "vertical city timelapse", "duration_sec": 15, "aspect_ratio": "portrait", "resolution": "360p"},
		},
		{
			name: "rest_veo_lite_t2v",
			spec: map[string]any{"idempotency_key": "rest-vid-veo-t2v", "kind": "video", "model": "veo-3.1-lite", "prompt": "misty pine forest", "duration_sec": 6, "aspect_ratio": "16:9"},
		},
		{
			name: "rest_veo_lite_first_last_frame",
			spec: map[string]any{"idempotency_key": "rest-vid-veo-fl", "kind": "video", "model": "veo-3.1-lite", "prompt": "day to night transition", "duration_sec": 8, "reference_ids": []string{refImg1, refImg2}},
		},
		{
			name: "rest_veo_lite_multi_reference",
			spec: map[string]any{"idempotency_key": "rest-vid-veo-r2v", "kind": "video", "model": "veo-3.1-lite", "prompt": "three elements converging", "duration_sec": 8, "reference_ids": []string{refImg1, refImg2, refImg3}},
		},
		{
			name: "rest_omni_extend_source_video",
			spec: map[string]any{"idempotency_key": "rest-vid-omni-extend", "kind": "video", "model": "omni-1.2-flash-extend", "prompt": "continue camera flight forward", "duration_sec": 5, "aspect_ratio": "16:9", "reference_ids": []string{srcVidID}},
		},
	}

	for _, tc := range restCases {
		t.Run(tc.name, func(t *testing.T) {
			rawSpec, _ := json.Marshal(tc.spec)
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", bytes.NewReader(rawSpec))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
			}
			var created gateway.JobRecord
			if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
				t.Fatalf("decode created job: %v", err)
			}

			finalRec := waitAppJobTerminal(t, rt, created.JobID)
			if finalRec.Phase != domain.PhaseSucceeded {
				t.Fatalf("expected succeeded video job, got %+v (err=%+v)", finalRec, finalRec.Error)
			}

			getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
			getRec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(getRec, getReq)
			if getRec.Code != http.StatusOK {
				t.Fatalf("GET /v1/media/jobs/%s got %d", created.JobID, getRec.Code)
			}
			var fetched gateway.JobRecord
			if err := json.Unmarshal(getRec.Body.Bytes(), &fetched); err != nil {
				t.Fatalf("decode fetched job: %v", err)
			}
			if len(fetched.MediaURLs) != 1 {
				t.Fatalf("expected 1 media URL, got %+v", fetched.MediaURLs)
			}
			assertDiffloVideoAssetURL(t, rt, fetched.MediaURLs[0], outputMP4)
		})
	}

	// Negative REST checks: missing extend source video reference and out-of-range duration must fail without upstream generation calls.
	genBeforeNeg := fb.videoGenCalls.Load()
	for _, badBody := range []string{
		`{"idempotency_key":"rest-bad-extend-noref","kind":"video","model":"omni-1.2-flash-extend","prompt":"continue"}`,
		`{"idempotency_key":"rest-bad-omni-2s","kind":"video","model":"omni-1.2-flash","prompt":"too short","duration_sec":2}`,
	} {
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(badBody))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		rt.Gateway.Handler().ServeHTTP(rec, req)
		if rec.Code == http.StatusAccepted {
			var created gateway.JobRecord
			_ = json.Unmarshal(rec.Body.Bytes(), &created)
			finalRec := waitAppJobTerminal(t, rt, created.JobID)
			if finalRec.Phase != domain.PhaseFailed {
				t.Fatalf("expected failed phase for invalid video spec %s, got %+v", badBody, finalRec)
			}
		} else if rec.Code < http.StatusBadRequest {
			t.Fatalf("expected failure for %s, got %d", badBody, rec.Code)
		}
	}
	if fb.videoGenCalls.Load() != genBeforeNeg {
		t.Fatalf("expected 0 upstream video generation calls for rejected specs, got %d -> %d", genBeforeNeg, fb.videoGenCalls.Load())
	}

	// 2. MCP submit_video_job + get_media_job across omni-1.2-flash, veo-3.1-lite (start frame), and omni-1.2-flash-extend.
	mcpCases := []struct {
		name string
		args map[string]any
	}{
		{
			name: "mcp_omni_flash",
			args: map[string]any{
				"idempotency_key": "mcp-vid-omni-10s",
				"model":           "omni-1.2-flash",
				"prompt":          "lanterns drifting across river",
				"duration_sec":    10,
				"aspect_ratio":    "9:16",
				"resolution":      "720p",
			},
		},
		{
			name: "mcp_veo_lite_first_frame",
			args: map[string]any{
				"idempotency_key": "mcp-vid-veo-start",
				"model":           "veo-3.1-lite",
				"prompt":          "gentle zoom in",
				"duration_sec":    4,
				"reference_ids":   []string{refImg1},
			},
		},
		{
			name: "mcp_omni_extend",
			args: map[string]any{
				"idempotency_key": "mcp-vid-omni-extend",
				"model":           "omni-1.2-flash-extend",
				"prompt":          "extend scene smoothly",
				"duration_sec":    4,
				"reference_ids":   []string{srcVidID},
			},
		},
	}

	for idx, tc := range mcpCases {
		t.Run(tc.name, func(t *testing.T) {
			rawSubmit := callMCPToolJSON(t, rt, 100+idx, mcp.ToolSubmitVideoJob, tc.args)
			var submitResp struct {
				Result struct {
					IsError           bool                  `json:"isError"`
					StructuredContent mcp.SubmitVideoOutput `json:"structuredContent"`
				} `json:"result"`
			}
			if err := json.Unmarshal(rawSubmit, &submitResp); err != nil {
				t.Fatalf("decode submit_video_job response: %v (%s)", err, string(rawSubmit))
			}
			if submitResp.Result.IsError || submitResp.Result.StructuredContent.JobID == "" {
				t.Fatalf("submit_video_job failed: %s", string(rawSubmit))
			}
			jobID := submitResp.Result.StructuredContent.JobID
			waitAppJobTerminal(t, rt, jobID)

			rawGet := callMCPToolJSON(t, rt, 200+idx, mcp.ToolGetMediaJob, map[string]any{"job_id": jobID})
			var getResp struct {
				Result struct {
					IsError           bool              `json:"isError"`
					StructuredContent gateway.JobRecord `json:"structuredContent"`
				} `json:"result"`
			}
			if err := json.Unmarshal(rawGet, &getResp); err != nil {
				t.Fatalf("decode get_media_job response: %v (%s)", err, string(rawGet))
			}
			if getResp.Result.IsError || getResp.Result.StructuredContent.Phase != domain.PhaseSucceeded {
				t.Fatalf("unexpected get_media_job result: %s", string(rawGet))
			}
			if len(getResp.Result.StructuredContent.MediaURLs) != 1 {
				t.Fatalf("expected 1 media URL from get_media_job, got %+v", getResp.Result.StructuredContent.MediaURLs)
			}
			assertDiffloVideoAssetURL(t, rt, getResp.Result.StructuredContent.MediaURLs[0], outputMP4)
		})
	}

	if fb.projectCalls.Load() != 1 {
		t.Fatalf("expected Flow project jHPbke created once and reused across all video jobs, got %d", fb.projectCalls.Load())
	}
	if fb.videoUploadCalls.Load() != 2 {
		t.Fatalf("expected 2 resumable source video uploads (REST + MCP extend), got %d", fb.videoUploadCalls.Load())
	}
	fb.mu.Lock()
	boundSources := append([]string(nil), fb.boundExtendSources...)
	fb.mu.Unlock()
	if len(boundSources) != 2 || boundSources[0] != fb.uploadedVideoUUID || boundSources[1] != fb.uploadedVideoUUID {
		t.Fatalf("expected extend jobs to bind uploaded source video UUID %q, got %v", fb.uploadedVideoUUID, boundSources)
	}
}

func TestFlowVideoTimeoutSubmitUncertainNeverFailsOverAcrossAccounts(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)

	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 21)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, acc := range []struct{ id, email string }{
		{"flow-1", "v1@example.com"},
		{"flow-2", "v2@example.com"},
	} {
		_, _, err := flow.SaveSession(v, flow.SessionRecord{
			Email:     acc.email,
			AccountID: acc.id,
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "osid-" + acc.id + "-secret", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
				{Name: "SID", Value: "sid-" + acc.id + "-secret", Domain: ".google.com", Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
			},
		}, now)
		if err != nil {
			t.Fatal(err)
		}
	}

	var acc1VideoCalls atomic.Int32
	var acc2Calls atomic.Int32
	releaseHang := make(chan struct{})
	projectUUID := uuid.NewString()

	flowSrv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"901","SNlM0e":"at-v1","oPEP7c":"v1@example.com"};</script></body></html>`))
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		if rpcID == "jHPbke" {
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
			return
		}
		acc1VideoCalls.Add(1)
		select {
		case <-r.Context().Done():
		case <-releaseHang:
		}
	}))
	defer func() {
		close(releaseHang)
		flowSrv1.Close()
	}()

	flowSrv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acc2Calls.Add(1)
		http.Error(w, "account 2 must never be touched on video timeout", http.StatusInternalServerError)
	}))
	defer flowSrv2.Close()

	captchaSrv, _ := startFakeYesCaptchaServer(t, "")
	flowAdp, err := flow.New(ctx, flow.Config{
		Vault:              v,
		JournalPath:        dbPath,
		VideoSubmitTimeout: 100 * time.Millisecond,
		VideoPollInterval:  15 * time.Millisecond,
		Accounts: map[string]flow.AccountConfig{
			"flow-1": {BaseURL: flowSrv1.URL},
			"flow-2": {BaseURL: flowSrv2.URL},
		},
		CaptchaConfig: &flow.YesCaptchaConfig{
			BaseURL:      captchaSrv.URL,
			APIKey:       "yc-vid-timeout",
			PollInterval: time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = flowAdp.Close() }()

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	caps := flowAdp.Capabilities()
	for idx, id := range []string{"flow-1", "flow-2"} {
		if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       flow.ProviderName,
			Alias:          id,
			Channel:        domain.ChannelWebSession,
			Enabled:        true,
			Priority:       idx + 1,
			MaxConcurrency: 1,
			Capabilities:   caps,
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	rt, err := Build(Config{
		Version:  "0.2.0-test",
		DBPath:   dbPath,
		Ledger:   sqlLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: flowAdp},
		EngineConfig: engine.Config{
			PollInterval: 5 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	submitted, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-video-no-failover",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash",
		Prompt:         "storm over desert canyon",
		DurationSec:    8,
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	finalRec := waitAppJobTerminal(t, rt, submitted.JobID)
	if finalRec.Phase != domain.PhaseFailed {
		t.Fatalf("expected failed phase, got %+v", finalRec)
	}
	if finalRec.Error == nil || finalRec.Error.Code != "submit_uncertain" {
		t.Fatalf("expected submit_uncertain error code, got %+v", finalRec.Error)
	}
	if acc1VideoCalls.Load() != 1 {
		t.Fatalf("expected account 1 to receive 1 video generation call, got %d", acc1VideoCalls.Load())
	}
	if acc2Calls.Load() != 0 {
		t.Fatalf("account 2 must receive 0 upstream calls after video timeout, got %d", acc2Calls.Load())
	}
}

func TestFlowVideoRestartRecoveryPersistsStableAssetURLWithoutUpstreamCalls(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)
	seedFlowVaultSession(t, dataDir, "flow-1", "vidrecover@example.com")

	mp4Bytes := makeFlowTestMP4("recovered-flow-video-clip")
	var rpcCalls atomic.Int32
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/video/") {
			w.Header().Set("Content-Type", staging.MimeMP4)
			_, _ = w.Write(mp4Bytes)
			return
		}
		rpcCalls.Add(1)
		http.Error(w, "upstream flow RPC must not be called during video restart recovery", http.StatusInternalServerError)
	}))
	defer mediaSrv.Close()

	captchaSrv, captchaCalls := startFakeYesCaptchaServer(t, "")

	j, err := flow.OpenJournal(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	idemKey := "idem-video-restart-recover-1"
	if err := j.ClaimInFlight(ctx, "flow-1", idemKey, "flow_vid_prev", uuid.NewString(), "veo-3.1-lite"); err != nil {
		t.Fatalf("ClaimInFlight: %v", err)
	}
	if err := j.MarkCompleted(ctx, idemKey, "flow_vid_prev", []string{mediaSrv.URL + "/video/recovered.mp4"}); err != nil {
		t.Fatalf("MarkCompleted: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("j.Close: %v", err)
	}

	jobStore, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	now := time.Now().UTC()
	persistedJob := engine.Job{
		ID: "job_flow_video_restart_1",
		Spec: domain.JobSpec{
			IdempotencyKey: idemKey,
			Kind:           domain.MediaVideo,
			Model:          "veo-3.1-lite",
			Prompt:         "recover this video",
			DurationSec:    8,
		},
		Phase:           domain.PhaseReconciling,
		Provider:        flow.ProviderName,
		AccountID:       "flow-1",
		BucketKind:      domain.BucketMonthlySub,
		SubmitAttempted: true,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := jobStore.Save(ctx, persistedJob); err != nil {
		t.Fatalf("jobStore.Save: %v", err)
	}
	if err := jobStore.Close(); err != nil {
		t.Fatalf("jobStore.Close: %v", err)
	}

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: mediaSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-vid-recover-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Enabled:        true,
						MaxConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	finalRec := waitAppJobTerminal(t, rt, persistedJob.ID)
	if finalRec.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected recovered video job to succeed, got %+v", finalRec)
	}
	if len(finalRec.MediaURLs) != 1 {
		t.Fatalf("expected 1 recovered video URL, got %+v", finalRec.MediaURLs)
	}
	assertDiffloVideoAssetURL(t, rt, finalRec.MediaURLs[0], mp4Bytes)
	if rpcCalls.Load() != 0 {
		t.Fatalf("expected 0 Flow RPC calls during restart recovery, got %d", rpcCalls.Load())
	}
	if captchaCalls.Load() != 0 {
		t.Fatalf("expected 0 YesCaptcha calls during restart recovery, got %d", captchaCalls.Load())
	}
}
