package flow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func samplePNGBytes(tag string) []byte {
	hdr := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0, 0, 0, 13, 'I', 'H', 'D', 'R'}
	return append(hdr, []byte(tag)...)
}

func sampleMP4Bytes(tag string) []byte {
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

func videoStatusRecordPayload(opID, projectID, mediaName string, statusCode int, videoURL, errCode string) []any {
	meta := make([]any, 9)
	if statusCode > 0 {
		meta[8] = []any{statusCode}
	}
	rec := []any{opID, projectID, mediaName, nil, nil, meta}
	if videoURL != "" {
		rec = append(rec, videoURL)
	}
	if errCode != "" {
		rec = append(rec, errCode)
	}
	return []any{[]any{rec}}
}

func TestVideoAdapterCapabilitiesAndDefaultHTTPClientTimeout(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "alice@example.com")

	adp, err := New(ctx, Config{
		Vault:    v,
		Accounts: map[string]AccountConfig{"flow-1": {}},
		Captcha:  &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	caps := adp.Capabilities()
	if !slices.Contains(caps.MediaKinds, domain.MediaImage) || !slices.Contains(caps.MediaKinds, domain.MediaVideo) {
		t.Fatalf("expected MediaImage and MediaVideo in Capabilities, got %+v", caps.MediaKinds)
	}
	for _, wantModel := range []string{"gemini-3.1-flash-image", "omni-1.2-flash", "omni-1.2-flash-extend", "veo-3.1-lite"} {
		if !slices.Contains(caps.Models, wantModel) {
			t.Fatalf("expected model %q in Capabilities.Models", wantModel)
		}
	}
	for _, wantAspect := range []string{"16:9", "9:16", "landscape", "portrait"} {
		if !slices.Contains(caps.AspectRatios, wantAspect) {
			t.Fatalf("expected aspect ratio %q in Capabilities.AspectRatios", wantAspect)
		}
	}
	for _, wantRes := range []string{"1k", "2k", "360p", "720p"} {
		if !slices.Contains(caps.Resolutions, wantRes) {
			t.Fatalf("expected resolution %q in Capabilities.Resolutions", wantRes)
		}
	}
	if caps.MaxDurationSec != 15 {
		t.Fatalf("expected MaxDurationSec=15, got %d", caps.MaxDurationSec)
	}
	if caps.MaxReferences != MaxImageReferences {
		t.Fatalf("expected MaxReferences=%d, got %d", MaxImageReferences, caps.MaxReferences)
	}

	acc, err := adp.account("flow-1")
	if err != nil {
		t.Fatalf("account lookup: %v", err)
	}
	wantTimeout := DefaultVideoSubmitTimeout + 30*time.Second
	if acc.httpClient.Timeout != wantTimeout {
		t.Fatalf("expected default account httpClient.Timeout=%s (>=1530s), got %s", wantTimeout, acc.httpClient.Timeout)
	}

	adpShortVid, err := New(ctx, Config{
		Vault:              v,
		ImageSubmitTimeout: 400 * time.Second,
		VideoSubmitTimeout: 50 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {}},
		Captcha:            &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New short video: %v", err)
	}
	defer func() { _ = adpShortVid.Close() }()
	accShort, _ := adpShortVid.account("flow-1")
	if accShort.httpClient.Timeout != 430*time.Second {
		t.Fatalf("expected max(image,video)+30s = 430s, got %s", accShort.httpClient.Timeout)
	}
}

func TestOmniFlashTextToVideoAndDurationBounds(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "omni@example.com")

	projectUUID := uuid.NewString()
	opUUID := uuid.NewString()
	mediaNameUUID := uuid.NewString()

	var mu sync.Mutex
	var seenCaptchaActions []string
	var seenModelKeys []string
	var seenAspectEnums []float64
	var pollCount atomic.Int32
	var rpcCalls atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "101", "at-omni")))
			return
		}
		rpcCalls.Add(1)
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateVideoText:
			reqs, _ := arg[0].([]any)
			req0, _ := reqs[0].([]any)
			modelKey, _ := req0[1].(string)
			aspectEnum, _ := req0[2].(float64)
			mu.Lock()
			seenModelKeys = append(seenModelKeys, modelKey)
			seenAspectEnums = append(seenAspectEnums, aspectEnum)
			mu.Unlock()
			pollCount.Store(0)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoText, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusProcessing, "", "")))))
		case rpcCheckVideoStatus:
			n := pollCount.Add(1)
			if n == 1 {
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusProcessing, "", "")))))
				return
			}
			finalURL := fmt.Sprintf("%s/video/%s.mp4", srv.URL, opUUID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusReady, finalURL, "")))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{
		fn: func(_ context.Context, req CaptchaRequest) (CaptchaSolution, error) {
			mu.Lock()
			seenCaptchaActions = append(seenCaptchaActions, req.PageAction)
			mu.Unlock()
			return CaptchaSolution{Token: "cap-omni-" + req.PageAction, UserAgent: "FlowTestUA/1.0"}, nil
		},
	}

	adp, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		VideoSubmitTimeout: 5 * time.Second,
		VideoPollInterval:  10 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierPlus}},
		Captcha:            solver,
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	for _, badDur := range []int{2, 16, -1} {
		_, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: fmt.Sprintf("idem-bad-%d", badDur),
			Kind:           domain.MediaVideo,
			Model:          "omni-1.2-flash",
			Prompt:         "ocean waves",
			DurationSec:    badDur,
		})
		if !errors.Is(err, ErrInvalidParameter) {
			t.Fatalf("duration %d: expected ErrInvalidParameter, got %v", badDur, err)
		}
	}
	if rpcCalls.Load() != 0 || solver.calls.Load() != 0 {
		t.Fatalf("expected 0 upstream/captcha calls on invalid duration, got rpc=%d captcha=%d", rpcCalls.Load(), solver.calls.Load())
	}

	runs := []struct {
		idem   string
		dur    int
		aspect string
		res    string
	}{
		{idem: "idem-omni-3s", dur: 3, aspect: "landscape", res: "720p"},
		{idem: "idem-omni-15s", dur: 15, aspect: "portrait", res: "360p"},
	}
	for _, run := range runs {
		prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: run.idem,
			Kind:           domain.MediaVideo,
			Model:          "omni-1.2-flash",
			Prompt:         "aerial coastline",
			DurationSec:    run.dur,
			AspectRatio:    run.aspect,
			Resolution:     run.res,
		})
		if err != nil {
			t.Fatalf("Prepare %s: %v", run.idem, err)
		}
		receipt, err := adp.Submit(ctx, prep)
		if err != nil {
			t.Fatalf("Submit %s: %v", run.idem, err)
		}
		st, err := adp.Poll(ctx, receipt)
		if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
			t.Fatalf("Poll %s unexpected: status=%+v err=%v", run.idem, st, err)
		}
		if !strings.HasSuffix(st.MediaURLs[0], "/video/"+opUUID+".mp4") {
			t.Fatalf("unexpected video URL %q", st.MediaURLs[0])
		}
	}

	if !slices.Equal(seenModelKeys, []string{"macaron_cookie_t2v_3s", "macaron_cookie_t2v_15s_360p"}) {
		t.Fatalf("unexpected upstream model keys: %v", seenModelKeys)
	}
	if !slices.Equal(seenAspectEnums, []float64{2, 1}) {
		t.Fatalf("unexpected video aspect enums: %v", seenAspectEnums)
	}
	if !slices.Equal(seenCaptchaActions, []string{VideoGenerationAction, VideoGenerationAction}) {
		t.Fatalf("unexpected captcha actions: %v", seenCaptchaActions)
	}
}

func TestVeoLiteModesImageUploadsAndAs29sFallback(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "veo@example.com")

	store := staging.NewMemoryAssetStore()
	savePNG := func(name string) (staging.AssetMeta, []byte) {
		raw := samplePNGBytes(name)
		meta, err := store.Save(ctx, name+".png", staging.MimePNG, raw)
		if err != nil {
			t.Fatalf("store.Save %s: %v", name, err)
		}
		return meta, raw
	}
	img1, raw1 := savePNG("frame-first")
	img2, _ := savePNG("frame-last")
	img3, _ := savePNG("ref-third")

	projectUUID := uuid.NewString()
	opUUID := uuid.NewString()
	mediaNameUUID := uuid.NewString()

	var mu sync.Mutex
	var uploadSeq int
	var uploadedPayloads [][]byte
	var recordedRPCs []string
	var recordedModels []string
	var recordedRefShapes []int
	var resolveSourcePath string
	var resolveArgOpID string
	var captchaActions []string

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "202", "at-veo")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))

		case rpcUploadImage:
			if len(arg) != 12 {
				t.Errorf("maseQ arg len = %d, want 12", len(arg))
			}
			if slot3, _ := arg[3].(float64); slot3 != 1 {
				t.Errorf("maseQ arg[3] = %v, want 1", arg[3])
			}
			b64, _ := arg[1].(string)
			decoded, err := base64.StdEncoding.DecodeString(b64)
			if err != nil {
				t.Errorf("decode maseQ base64: %v", err)
			}
			mu.Lock()
			uploadSeq++
			uploadedPayloads = append(uploadedPayloads, decoded)
			imgUUID := fmt.Sprintf("11111111-2222-4333-8444-%012d", uploadSeq)
			mu.Unlock()
			imgURL := fmt.Sprintf("%s/image/%s", srv.URL, imgUUID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{imgURL, projectUUID}))))

		case rpcGenerateVideoText, rpcGenerateVideoStart, rpcGenerateVideoStartEnd, rpcGenerateVideoReferences:
			reqs, _ := arg[0].([]any)
			req0, _ := reqs[0].([]any)
			var modelKey string
			var refCount int
			switch rpcID {
			case rpcGenerateVideoText:
				modelKey, _ = req0[1].(string)
			case rpcGenerateVideoStart:
				modelKey, _ = req0[1].(string)
				if box, ok := req0[4].([]any); ok && len(box) == 2 && box[1] != "" {
					refCount = 1
				}
			case rpcGenerateVideoStartEnd:
				modelKey, _ = req0[1].(string)
				box1, ok1 := req0[4].([]any)
				box2, ok2 := req0[5].([]any)
				if ok1 && ok2 && len(box1) == 2 && len(box2) == 2 {
					refCount = 2
				}
			case rpcGenerateVideoReferences:
				if refs, ok := req0[1].([]any); ok {
					refCount = len(refs)
				}
				modelKey, _ = req0[2].(string)
			}
			mu.Lock()
			recordedRPCs = append(recordedRPCs, rpcID)
			recordedModels = append(recordedModels, modelKey)
			recordedRefShapes = append(recordedRefShapes, refCount)
			mu.Unlock()

			if rpcID == rpcGenerateVideoReferences {
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcID, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusProcessing, "", "")))))
				return
			}
			directURL := fmt.Sprintf("%s/video/%s-%s.mp4", srv.URL, rpcID, modelKey)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcID, []any{directURL}))))

		case rpcCheckVideoStatus:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusReady, "", "")))))

		case rpcResolveMedia:
			mu.Lock()
			resolveSourcePath = r.URL.Query().Get("source-path")
			if len(arg) > 0 {
				resolveArgOpID, _ = arg[0].(string)
			}
			mu.Unlock()
			resolvedURL := fmt.Sprintf("%s/video/resolved-%s.mp4", srv.URL, opUUID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{opUUID, resolvedURL}))))

		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{
		fn: func(_ context.Context, req CaptchaRequest) (CaptchaSolution, error) {
			mu.Lock()
			captchaActions = append(captchaActions, req.PageAction)
			mu.Unlock()
			return CaptchaSolution{Token: "tok-" + req.PageAction}, nil
		},
	}

	adp, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		AssetStore:         store,
		VideoSubmitTimeout: 5 * time.Second,
		VideoPollInterval:  10 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {}},
		Captcha:            solver,
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	specs := []domain.JobSpec{
		{IdempotencyKey: "veo-t2v", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "neon rain", DurationSec: 6, AspectRatio: "16:9"},
		{IdempotencyKey: "veo-i2v-1", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "camera pan", DurationSec: 4, ReferenceIDs: []string{img1.AssetID}},
		{IdempotencyKey: "veo-fl-2", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "morph transition", DurationSec: 8, ReferenceIDs: []string{img1.AssetID, img2.AssetID}},
		{IdempotencyKey: "veo-r2v-3", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "character consistent scene", DurationSec: 8, ReferenceIDs: []string{img1.AssetID, img2.AssetID, img3.AssetID}},
	}

	for _, spec := range specs {
		prep, err := adp.Prepare(ctx, "flow-1", spec)
		if err != nil {
			t.Fatalf("Prepare %s: %v", spec.IdempotencyKey, err)
		}
		receipt, err := adp.Submit(ctx, prep)
		if err != nil {
			t.Fatalf("Submit %s: %v", spec.IdempotencyKey, err)
		}
		st, err := adp.Poll(ctx, receipt)
		if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
			t.Fatalf("Poll %s failed: status=%+v err=%v", spec.IdempotencyKey, st, err)
		}
	}

	wantRPCs := []string{rpcGenerateVideoText, rpcGenerateVideoStart, rpcGenerateVideoStartEnd, rpcGenerateVideoReferences}
	if !slices.Equal(recordedRPCs, wantRPCs) {
		t.Fatalf("recorded RPCs = %v, want %v", recordedRPCs, wantRPCs)
	}
	wantModels := []string{"veo_3_1_t2v_lite_6s", "veo_3_1_i2v_s_lite_4s", "veo_3_1_interpolation_lite", "veo_3_1_r2v_lite"}
	if !slices.Equal(recordedModels, wantModels) {
		t.Fatalf("recorded upstream models = %v, want %v", recordedModels, wantModels)
	}
	if !slices.Equal(recordedRefShapes, []int{0, 1, 2, 3}) {
		t.Fatalf("recorded reference counts = %v, want [0 1 2 3]", recordedRefShapes)
	}
	if len(uploadedPayloads) != 3 || !bytes.Equal(uploadedPayloads[0], raw1) {
		t.Fatalf("expected 3 cached maseQ image uploads with intact bytes, got %d", len(uploadedPayloads))
	}
	if resolveArgOpID != opUUID {
		t.Fatalf("as29s fallback must pass operationID %q, got %q", opUUID, resolveArgOpID)
	}
	wantResolvePath := "/project/" + projectUUID + "/edit/" + mediaNameUUID
	if resolveSourcePath != wantResolvePath {
		t.Fatalf("as29s source-path = %q, want %q", resolveSourcePath, wantResolvePath)
	}
	var upSolves, vidSolves int
	for _, act := range captchaActions {
		switch act {
		case UploadImageAction:
			upSolves++
		case VideoGenerationAction:
			vidSolves++
		}
	}
	if upSolves != 3 || vidSolves != 4 {
		t.Fatalf("expected 3 cached UPLOAD_IMAGE and 4 VIDEO_GENERATION captcha solves, got upload=%d video=%d", upSolves, vidSolves)
	}
}

func TestOmniFlashExtendResumableVideoUploadAndValidation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "extend@example.com")

	store := staging.NewMemoryAssetStore()
	srcMP4 := sampleMP4Bytes("source-video-clip-001")
	vidMeta, err := store.Save(ctx, "source.mp4", staging.MimeMP4, srcMP4)
	if err != nil {
		t.Fatalf("save mp4: %v", err)
	}
	pngMeta, err := store.Save(ctx, "not-video.png", staging.MimePNG, samplePNGBytes("png"))
	if err != nil {
		t.Fatalf("save png: %v", err)
	}

	projectUUID := uuid.NewString()
	uploadedSourceUUID := uuid.NewString()
	extendOpUUID := uuid.NewString()
	extendMediaUUID := uuid.NewString()

	var uploadStartCalled atomic.Int32
	var uploadFinalizeBytes []byte
	var as29sReadyChecks atomic.Int32
	var boundSourceVideoID string
	var extendModelKey string
	var mu sync.Mutex

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "303", "at-ext")))
			return
		}
		if strings.HasPrefix(r.URL.Path, flowVideoUploadPathPrefix) {
			cmd := r.Header.Get("X-Goog-Upload-Command")
			switch cmd {
			case "start":
				uploadStartCalled.Add(1)
				if r.URL.Path != flowVideoUploadPathPrefix+projectUUID {
					http.Error(w, "unexpected project upload path "+r.URL.Path, http.StatusBadRequest)
					return
				}
				if r.Header.Get("X-Goog-Upload-Protocol") != "resumable" {
					http.Error(w, "missing resumable protocol header", http.StatusBadRequest)
					return
				}
				w.Header().Set("X-Goog-Upload-URL", srv.URL+flowVideoUploadPathPrefix+projectUUID+"?upload_id=up-123")
				w.WriteHeader(http.StatusOK)
				return
			case "upload, finalize":
				raw, _ := io.ReadAll(r.Body)
				mu.Lock()
				uploadFinalizeBytes = raw
				mu.Unlock()
				resp := map[string]any{
					"mediaId": uploadedSourceUUID,
					"media": map[string]any{
						"name": uploadedSourceUUID,
						"mediaMetadata": map[string]any{
							"mediaStatus": map[string]any{
								"mediaGenerationStatus": "MEDIA_GENERATION_STATUS_ACTIVE",
							},
						},
					},
				}
				_ = json.NewEncoder(w).Encode(resp)
				return
			default:
				http.Error(w, "unexpected upload command "+cmd, http.StatusBadRequest)
				return
			}
		}

		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcResolveMedia:
			n := as29sReadyChecks.Add(1)
			status := flowMediaStatusProcessing
			if n >= 2 {
				status = flowMediaStatusReady
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, videoStatusRecordPayload(uploadedSourceUUID, projectUUID, uploadedSourceUUID, status, "", "")))))
		case rpcExtendVideo:
			reqs, _ := arg[0].([]any)
			req0, _ := reqs[0].([]any)
			if srcBox, ok := req0[0].([]any); ok && len(srcBox) == 2 {
				mu.Lock()
				boundSourceVideoID, _ = srcBox[1].(string)
				extendModelKey, _ = req0[2].(string)
				mu.Unlock()
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcExtendVideo, videoStatusRecordPayload(extendOpUUID, projectUUID, extendMediaUUID, flowMediaStatusProcessing, "", "")))))
		case rpcCheckVideoStatus:
			outURL := fmt.Sprintf("%s/video/extended-%s.mp4", srv.URL, extendOpUUID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(extendOpUUID, projectUUID, extendMediaUUID, flowMediaStatusReady, outURL, "")))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		AssetStore:         store,
		VideoSubmitTimeout: 5 * time.Second,
		VideoPollInterval:  10 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {}},
		Captcha:            &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	invalidSpecs := []domain.JobSpec{
		{IdempotencyKey: "ext-missing-ref", Kind: domain.MediaVideo, Model: "omni-1.2-flash-extend", Prompt: "continue walking"},
		{IdempotencyKey: "ext-notfound-ref", Kind: domain.MediaVideo, Model: "omni-1.2-flash-extend", Prompt: "continue walking", ReferenceIDs: []string{"ast_000000000000000000000000"}},
		{IdempotencyKey: "ext-image-ref", Kind: domain.MediaVideo, Model: "omni-1.2-flash-extend", Prompt: "continue walking", ReferenceIDs: []string{pngMeta.AssetID}},
	}
	for _, bad := range invalidSpecs {
		if _, err := adp.Prepare(ctx, "flow-1", bad); !errors.Is(err, ErrInvalidParameter) {
			t.Fatalf("%s: expected ErrInvalidParameter, got %v", bad.IdempotencyKey, err)
		}
	}
	if uploadStartCalled.Load() != 0 {
		t.Fatalf("expected 0 upload calls for rejected Prepare specs, got %d", uploadStartCalled.Load())
	}

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "ext-ok-5s",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash-extend",
		Prompt:         "camera pulls back to reveal the valley",
		DurationSec:    5,
		AspectRatio:    "16:9",
		Resolution:     "360p",
		ReferenceIDs:   []string{vidMeta.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare valid extend: %v", err)
	}
	receipt, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit valid extend: %v", err)
	}
	st, err := adp.Poll(ctx, receipt)
	if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
		t.Fatalf("Poll valid extend failed: status=%+v err=%v", st, err)
	}

	if uploadStartCalled.Load() != 1 {
		t.Fatalf("expected 1 resumable upload start call, got %d", uploadStartCalled.Load())
	}
	if !bytes.Equal(uploadFinalizeBytes, srcMP4) {
		t.Fatalf("uploaded video bytes mismatch: got %d bytes, want %d", len(uploadFinalizeBytes), len(srcMP4))
	}
	if as29sReadyChecks.Load() != 2 {
		t.Fatalf("expected 2 as29s upload status polls (processing -> ready), got %d", as29sReadyChecks.Load())
	}
	if boundSourceVideoID != uploadedSourceUUID {
		t.Fatalf("fZytfe bound source video ID = %q, want %q", boundSourceVideoID, uploadedSourceUUID)
	}
	if extendModelKey != "macaron_cookie_extend_5s_360p" {
		t.Fatalf("fZytfe model key = %q, want macaron_cookie_extend_5s_360p", extendModelKey)
	}
}
