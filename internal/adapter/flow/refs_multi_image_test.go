package flow

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func sampleJPEGBytes(tag string) []byte {
	hdr := []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01}
	out := append(hdr, []byte(tag)...)
	return append(out, 0xFF, 0xD9)
}

func sampleWebPBytes(tag string) []byte {
	payload := append([]byte("VP8 "), make([]byte, 4)...)
	payload = append(payload, []byte(tag)...)
	buf := make([]byte, 12, 12+len(payload))
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(4+len(payload)))
	copy(buf[8:12], "WEBP")
	return append(buf, payload...)
}

type spoofedAssetStore struct {
	base    staging.AssetStore
	entries map[string]staging.AssetData
}

func (s *spoofedAssetStore) Save(ctx context.Context, filename, ct string, data []byte) (staging.AssetMeta, error) {
	return s.base.Save(ctx, filename, ct, data)
}

func (s *spoofedAssetStore) Load(ctx context.Context, assetID string) (staging.AssetData, error) {
	if entry, ok := s.entries[assetID]; ok {
		return entry, nil
	}
	return s.base.Load(ctx, assetID)
}

func (s *spoofedAssetStore) Stat(ctx context.Context, assetID string) (staging.AssetMeta, error) {
	if entry, ok := s.entries[assetID]; ok {
		return entry.Meta, nil
	}
	return s.base.Stat(ctx, assetID)
}

func TestImageReferenceUploadSingleAndMultiRefs1KAnd2K(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "imgrefs@example.com")

	store := staging.NewMemoryAssetStore()
	pngRaw := samplePNGBytes("ref-png-1")
	jpgRaw := sampleJPEGBytes("ref-jpg-2")
	webpRaw := sampleWebPBytes("ref-webp-3")

	pngMeta, err := store.Save(ctx, "hero.png", staging.MimePNG, pngRaw)
	if err != nil {
		t.Fatalf("save png: %v", err)
	}
	jpgMeta, err := store.Save(ctx, "style.jpg", staging.MimeJPEG, jpgRaw)
	if err != nil {
		t.Fatalf("save jpg: %v", err)
	}
	webpMeta, err := store.Save(ctx, "palette.webp", staging.MimeWebP, webpRaw)
	if err != nil {
		t.Fatalf("save webp: %v", err)
	}

	projectUUID := uuid.NewString()
	var mu sync.Mutex
	var uploadSeq int
	var uploadedBytes [][]byte
	var uploadedMimes []string
	var captchaActions []string
	var capturedItems [][]any

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20261105.10_p0", "8811", "at-imgref")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))

		case rpcUploadImage:
			b64, _ := arg[1].(string)
			mimeType, _ := arg[2].(string)
			raw, decErr := base64.StdEncoding.DecodeString(b64)
			if decErr != nil {
				t.Errorf("decode maseQ base64: %v", decErr)
			}
			mu.Lock()
			uploadSeq++
			uploadedBytes = append(uploadedBytes, raw)
			uploadedMimes = append(uploadedMimes, mimeType)
			refUUID := fmt.Sprintf("aaaaaaaa-bbbb-4ccc-8ddd-%012d", uploadSeq)
			mu.Unlock()
			refURL := fmt.Sprintf("%s/image/%s", srv.URL, refUUID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{refURL, projectUUID}))))

		case rpcGenerateImage:
			reqs, _ := arg[1].([]any)
			firstItem, _ := reqs[0].([]any)
			mu.Lock()
			capturedItems = append(capturedItems, firstItem)
			callIdx := len(capturedItems)
			mu.Unlock()

			outUUID := uuid.NewString()
			outURL := fmt.Sprintf("%s/image/%s-gen-%d.png", srv.URL, outUUID, callIdx)
			echoedRefID := "aaaaaaaa-bbbb-4ccc-8ddd-000000000001"
			echoedRefURL := fmt.Sprintf("%s/image/%s", srv.URL, echoedRefID)
			payload := []any{[]any{[]any{outUUID, []any{echoedRefID, echoedRefURL}, outURL}}}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, payload))))

		case rpcUpsampleImage2K4K:
			mediaID, _ := arg[0].(string)
			upURL := fmt.Sprintf("%s/image/%s-2k.png", srv.URL, mediaID)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaID, upURL}))))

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
			return CaptchaSolution{Token: "cap-" + req.PageAction, UserAgent: "RefTestUA/1.0"}, nil
		},
	}

	adp, err := New(ctx, Config{
		BaseURL:    srv.URL,
		Vault:      v,
		AssetStore: store,
		Accounts:   map[string]AccountConfig{"flow-1": {}},
		Captcha:    solver,
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep1, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "img-ref-single-1k",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "restyle hero portrait in oil paint",
		ReferenceIDs:   []string{pngMeta.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare single ref: %v", err)
	}
	rec1, err := adp.Submit(ctx, prep1)
	if err != nil {
		t.Fatalf("Submit single ref: %v", err)
	}
	st1, err := adp.Poll(ctx, rec1)
	if err != nil || st1.Phase != domain.PhaseSucceeded || len(st1.MediaURLs) != 1 {
		t.Fatalf("Poll single ref unexpected: status=%+v err=%v", st1, err)
	}
	if strings.Contains(st1.MediaURLs[0], "aaaaaaaa-bbbb-4ccc-8ddd") {
		t.Fatalf("output MediaURLs must exclude echoed reference image URL, got %v", st1.MediaURLs)
	}

	prep2, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "img-ref-multi-2k",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-2k",
		Prompt:         "combine hero, style, and palette",
		AspectRatio:    "1:1",
		ReferenceIDs:   []string{pngMeta.AssetID, jpgMeta.AssetID, webpMeta.AssetID, pngMeta.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare multi ref: %v", err)
	}
	rec2, err := adp.Submit(ctx, prep2)
	if err != nil {
		t.Fatalf("Submit multi ref: %v", err)
	}
	st2, err := adp.Poll(ctx, rec2)
	if err != nil || st2.Phase != domain.PhaseSucceeded || len(st2.MediaURLs) != 1 {
		t.Fatalf("Poll multi ref unexpected: status=%+v err=%v", st2, err)
	}

	if len(uploadedBytes) != 3 {
		t.Fatalf("expected 3 maseQ uploads (cross-job SHA256 cache reuses png), got %d", len(uploadedBytes))
	}
	if !bytes.Equal(uploadedBytes[0], pngRaw) || uploadedMimes[0] != staging.MimePNG {
		t.Fatalf("expected first single-ref upload to be png, got mime=%q", uploadedMimes[0])
	}
	// prep2 uploads jpg and webp concurrently, so arrival order on the server may be either order.
	gotPair := []string{uploadedMimes[1], uploadedMimes[2]}
	slices.Sort(gotPair)
	wantPair := []string{staging.MimeJPEG, staging.MimeWebP}
	if !slices.Equal(gotPair, wantPair) {
		t.Fatalf("concurrent multi-ref uploaded mimes = %v, want set %v", uploadedMimes[1:], wantPair)
	}
	matchedJPG := bytes.Equal(uploadedBytes[1], jpgRaw) || bytes.Equal(uploadedBytes[2], jpgRaw)
	matchedWebP := bytes.Equal(uploadedBytes[1], webpRaw) || bytes.Equal(uploadedBytes[2], webpRaw)
	if !matchedJPG || !matchedWebP {
		t.Fatalf("concurrent multi-ref uploaded bytes did not match jpg and webp staged assets")
	}

	item1 := capturedItems[0]
	if len(item1) != 15 {
		t.Fatalf("1K image-to-image reqItem len = %d, want 15", len(item1))
	}
	if think1, _ := item1[14].(float64); think1 != 4 {
		t.Fatalf("1K image-to-image reqItem[14] = %v, want 4", item1[14])
	}
	refs1, ok := item1[2].([]any)
	if !ok || len(refs1) != 1 {
		t.Fatalf("expected 1 formatted reference in reqItem[2], got %#v", item1[2])
	}
	refEntry0, _ := refs1[0].([]any)
	if len(refEntry0) != 5 || refEntry0[0] != "aaaaaaaa-bbbb-4ccc-8ddd-000000000001" || refEntry0[4] != float64(1) {
		t.Fatalf("unexpected formatted reference shape: %#v", refEntry0)
	}

	item2 := capturedItems[1]
	if len(item2) != 18 {
		t.Fatalf("2K image-to-image reqItem len = %d, want 18", len(item2))
	}
	if think2, _ := item2[14].(float64); think2 != 4 {
		t.Fatalf("2K image-to-image reqItem[14] = %v, want 4", item2[14])
	}
	if res2, _ := item2[17].(float64); res2 != 2 {
		t.Fatalf("2K image-to-image reqItem[17] = %v, want 2", item2[17])
	}
	refs2, ok := item2[2].([]any)
	if !ok || len(refs2) != 4 {
		t.Fatalf("expected 4 ordered references in reqItem[2], got %#v", item2[2])
	}
	firstRefID := refs2[0].([]any)[0].(string)
	fourthRefID := refs2[3].([]any)[0].(string)
	if firstRefID != fourthRefID {
		t.Fatalf("duplicate reference_id should reuse same uploaded mediaId: %q vs %q", firstRefID, fourthRefID)
	}

	wantCaptchaActions := []string{
		UploadImageAction, ImageGenerationAction,
		UploadImageAction, UploadImageAction, ImageGenerationAction, ImageGenerationAction,
	}
	if !slices.Equal(captchaActions, wantCaptchaActions) {
		t.Fatalf("captcha actions = %v, want %v", captchaActions, wantCaptchaActions)
	}
}

func TestMultiImageGenerationViaNAndExtraImageCount(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "multi-image.db")
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "multi@example.com")

	store := staging.NewMemoryAssetStore()
	refMeta, err := store.Save(ctx, "seed.png", staging.MimePNG, samplePNGBytes("seed-ref"))
	if err != nil {
		t.Fatalf("save ref: %v", err)
	}

	projectUUID := uuid.NewString()
	unresolvedUUID := uuid.NewString()
	var as29sCalls atomic.Int32
	var mu sync.Mutex
	var seenCounts []int
	var seenReqLens []int

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20261105.10_p0", "9922", "at-multi")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))

		case rpcUploadImage:
			refURL := fmt.Sprintf("%s/image/%s", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{refURL, projectUUID}))))

		case rpcGenerateImage:
			reqs, _ := arg[1].([]any)
			countFloat, _ := arg[2].(float64)
			count := int(countFloat)

			seenReqUUIDs := make(map[string]struct{}, len(reqs))
			var sharedSession string
			for idx, rawReq := range reqs {
				item := rawReq.([]any)
				sess, _ := item[12].(string)
				reqUID, _ := item[13].(string)
				if idx == 0 {
					sharedSession = sess
				} else if sess != sharedSession {
					t.Errorf("batch item %d sessionID=%q != %q", idx, sess, sharedSession)
				}
				if _, dup := seenReqUUIDs[reqUID]; dup {
					t.Errorf("duplicate requestUUID %q in multi-image batch", reqUID)
				}
				seenReqUUIDs[reqUID] = struct{}{}
			}

			mu.Lock()
			seenCounts = append(seenCounts, count)
			seenReqLens = append(seenReqLens, len(reqs))
			batchNum := len(seenCounts)
			mu.Unlock()

			items := make([]any, 0, count)
			for i := 0; i < count; i++ {
				if batchNum == 1 && i == 1 {
					items = append(items, []any{unresolvedUUID, srv.URL + "/thumb/preview"})
					continue
				}
				u := fmt.Sprintf("%s/image/batch%d-item%d.png", srv.URL, batchNum, i+1)
				items = append(items, []any{uuid.NewString(), u})
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{items}))))

		case rpcResolveMedia:
			as29sCalls.Add(1)
			resolvedURL := fmt.Sprintf("%s/image/batch1-item2-resolved.png", srv.URL)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{unresolvedUUID, resolvedURL}))))

		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:     srv.URL,
		Vault:       v,
		AssetStore:  store,
		JournalPath: dbPath,
		Accounts:    map[string]AccountConfig{"flow-1": {}},
		Captcha:     &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}

	prepA, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "multi-via-n-3",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "three architectural sketches",
		N:              3,
	})
	if err != nil {
		t.Fatalf("Prepare N=3: %v", err)
	}
	recA, err := adp.Submit(ctx, prepA)
	if err != nil {
		t.Fatalf("Submit N=3: %v", err)
	}
	stA, err := adp.Poll(ctx, recA)
	if err != nil || stA.Phase != domain.PhaseSucceeded {
		t.Fatalf("Poll N=3 failed: status=%+v err=%v", stA, err)
	}
	wantURLsA := []string{
		srv.URL + "/image/batch1-item1.png",
		srv.URL + "/image/batch1-item2-resolved.png",
		srv.URL + "/image/batch1-item3.png",
	}
	if !slices.Equal(stA.MediaURLs, wantURLsA) {
		t.Fatalf("N=3 MediaURLs = %v, want %v", stA.MediaURLs, wantURLsA)
	}
	if as29sCalls.Load() != 1 {
		t.Fatalf("expected 1 as29s call for unresolved item 2, got %d", as29sCalls.Load())
	}

	prepB, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "multi-via-extra-4",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "four variations of reference object",
		ReferenceIDs:   []string{refMeta.AssetID},
		Extra:          map[string]string{"image_count": "4"},
	})
	if err != nil {
		t.Fatalf("Prepare extra.image_count=4: %v", err)
	}
	recB, err := adp.Submit(ctx, prepB)
	if err != nil {
		t.Fatalf("Submit extra.image_count=4: %v", err)
	}
	stB, err := adp.Poll(ctx, recB)
	if err != nil || stB.Phase != domain.PhaseSucceeded || len(stB.MediaURLs) != 4 {
		t.Fatalf("Poll extra.image_count=4 failed: status=%+v err=%v", stB, err)
	}

	if !slices.Equal(seenCounts, []int{3, 4}) || !slices.Equal(seenReqLens, []int{3, 4}) {
		t.Fatalf("unexpected ogiZ0b counts=%v reqLens=%v", seenCounts, seenReqLens)
	}

	if err := adp.Close(); err != nil {
		t.Fatalf("adp.Close: %v", err)
	}
	adp2, err := New(ctx, Config{
		BaseURL:     srv.URL,
		Vault:       v,
		AssetStore:  store,
		JournalPath: dbPath,
		Accounts:    map[string]AccountConfig{"flow-1": {}},
		Captcha:     &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New restart: %v", err)
	}
	defer func() { _ = adp2.Close() }()

	recoveredB, err := adp2.Reconcile(ctx, "flow-1", "multi-via-extra-4")
	if err != nil || recoveredB.Phase != domain.PhaseSucceeded || len(recoveredB.MediaURLs) != 4 {
		t.Fatalf("Reconcile multi-image after restart failed: status=%+v err=%v", recoveredB, err)
	}
}

func TestOmniVideoMultiReferenceUploadAndGeneration(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "omniref@example.com")

	store := staging.NewMemoryAssetStore()
	ref1, _ := store.Save(ctx, "r1.png", staging.MimePNG, samplePNGBytes("omni-r1"))
	ref2, _ := store.Save(ctx, "r2.jpg", staging.MimeJPEG, sampleJPEGBytes("omni-r2"))
	ref3, _ := store.Save(ctx, "r3.webp", staging.MimeWebP, sampleWebPBytes("omni-r3"))

	projectUUID := uuid.NewString()
	var uploadCalls atomic.Int32
	var gotModel string
	var gotRefCount int
	var mu sync.Mutex

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20261105.10_p0", "7711", "at-omniref")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcUploadImage:
			seq := uploadCalls.Add(1)
			u := fmt.Sprintf("%s/image/33333333-4444-4555-8666-%012d", srv.URL, seq)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{u, projectUUID}))))
		case rpcGenerateVideoReferences:
			reqs, _ := arg[0].([]any)
			req0, _ := reqs[0].([]any)
			refs, _ := req0[1].([]any)
			modelKey, _ := req0[2].(string)
			mu.Lock()
			gotRefCount = len(refs)
			gotModel = modelKey
			mu.Unlock()
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoReferences, []any{srv.URL + "/video/omni-r2v.mp4"}))))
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
		VideoPollInterval:  5 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierPlus}},
		Captcha:            &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "omni-r2v-3refs",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash",
		Prompt:         "three ingredients animate smoothly",
		DurationSec:    10,
		AspectRatio:    "16:9",
		Resolution:     "720p",
		ReferenceIDs:   []string{ref1.AssetID, ref2.AssetID, ref3.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare omni r2v: %v", err)
	}
	rec, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit omni r2v: %v", err)
	}
	st, err := adp.Poll(ctx, rec)
	if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
		t.Fatalf("Poll omni r2v failed: status=%+v err=%v", st, err)
	}
	if uploadCalls.Load() != 3 || gotRefCount != 3 || gotModel != "macaron_cookie_r2v_10s" {
		t.Fatalf("unexpected omni r2v calls: uploads=%d refs=%d model=%q", uploadCalls.Load(), gotRefCount, gotModel)
	}
}

func TestPrepareRejectsMissingOrUnsupportedReferencesAndInvalidCountWithZeroUpstreamCalls(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "prepguard@example.com")

	baseStore := staging.NewMemoryAssetStore()
	validImg, err := baseStore.Save(ctx, "ok.png", staging.MimePNG, samplePNGBytes("ok"))
	if err != nil {
		t.Fatalf("save png: %v", err)
	}
	validMP4, err := baseStore.Save(ctx, "clip.mp4", staging.MimeMP4, sampleMP4Bytes("clip"))
	if err != nil {
		t.Fatalf("save mp4: %v", err)
	}

	spoofGIFID := "ast_deadbeefdeadbeefdeadbeef"
	spoofMismatchID := "ast_cafebabecafebabecafebabe"
	store := &spoofedAssetStore{
		base: baseStore,
		entries: map[string]staging.AssetData{
			spoofGIFID: {
				Meta: staging.AssetMeta{AssetID: spoofGIFID, MimeType: "image/gif", SizeBytes: 14},
				Data: []byte("GIF89a\x01\x00\x01\x00\x80\x00\x00;"),
			},
			spoofMismatchID: {
				Meta: staging.AssetMeta{AssetID: spoofMismatchID, MimeType: staging.MimePNG, SizeBytes: int64(len(sampleMP4Bytes("spoof")))},
				Data: sampleMP4Bytes("spoof"),
			},
		},
	}

	var upstreamHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		upstreamHits.Add(1)
		http.Error(w, "upstream must not be called when Prepare fails", http.StatusInternalServerError)
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{}
	adp, err := New(ctx, Config{
		BaseURL:    srv.URL,
		Vault:      v,
		AssetStore: store,
		Accounts:   map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierUltra}},
		Captcha:    solver,
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	tooManyImageRefs := make([]string, MaxImageReferences+1)
	for i := range tooManyImageRefs {
		tooManyImageRefs[i] = validImg.AssetID
	}

	cases := []struct {
		name string
		spec domain.JobSpec
	}{
		{
			name: "image_missing_reference_id",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{"ast_000000000000000000000000"}},
		},
		{
			name: "image_malformed_reference_id",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{"not-valid-id"}},
		},
		{
			name: "image_empty_reference_id",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{"  "}},
		},
		{
			name: "image_rejects_mp4_video_reference",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{validMP4.AssetID}},
		},
		{
			name: "image_rejects_gif_magic_bytes",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{spoofGIFID}},
		},
		{
			name: "image_rejects_declared_png_with_mp4_magic_bytes",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: []string{spoofMismatchID}},
		},
		{
			name: "image_exceeds_max_references",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", ReferenceIDs: tooManyImageRefs},
		},
		{
			name: "image_negative_n",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", N: -1},
		},
		{
			name: "image_n_exceeds_4",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", N: 5},
		},
		{
			name: "image_extra_image_count_zero",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", Extra: map[string]string{"image_count": "0"}},
		},
		{
			name: "image_extra_image_count_exceeds_4",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", Extra: map[string]string{"image_count": "5"}},
		},
		{
			name: "image_extra_image_count_non_integer",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", Extra: map[string]string{"image_count": "three"}},
		},
		{
			name: "image_conflicting_n_and_extra_image_count",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", N: 2, Extra: map[string]string{"image_count": "3"}},
		},
		{
			name: "video_missing_reference_id",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "pan", ReferenceIDs: []string{"ast_000000000000000000000000"}},
		},
		{
			name: "video_rejects_gif_magic_bytes",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "pan", ReferenceIDs: []string{spoofGIFID}},
		},
		{
			name: "video_rejects_mp4_on_veo_lite",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "pan", ReferenceIDs: []string{validMP4.AssetID}},
		},
		{
			name: "video_extend_rejects_png_reference",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash-extend", Prompt: "extend", ReferenceIDs: []string{validImg.AssetID}},
		},
		{
			name: "video_rejects_multi_output_n",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "pan", N: 2},
		},
		{
			name: "video_rejects_extra_image_count",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "pan", Extra: map[string]string{"image_count": "2"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, prepErr := adp.Prepare(ctx, "flow-1", tc.spec)
			if prepErr == nil {
				t.Fatalf("expected Prepare error for %s, got nil", tc.name)
			}
			if !errors.Is(prepErr, ErrInvalidParameter) {
				t.Fatalf("expected ErrInvalidParameter, got %v", prepErr)
			}
			if !errors.Is(prepErr, adapter.ErrCandidateIneligible) {
				t.Fatalf("expected adapter.ErrCandidateIneligible, got %v", prepErr)
			}
			if !errors.Is(prepErr, adapter.ErrInvalidSpec) {
				t.Fatalf("expected adapter.ErrInvalidSpec, got %v", prepErr)
			}
		})
	}

	adpNoStore, err := New(ctx, Config{
		BaseURL:  srv.URL,
		Vault:    v,
		Accounts: map[string]AccountConfig{"flow-1": {}},
		Captcha:  solver,
	})
	if err != nil {
		t.Fatalf("flow.New no store: %v", err)
	}
	defer func() { _ = adpNoStore.Close() }()
	if _, err := adpNoStore.Prepare(ctx, "flow-1", domain.JobSpec{
		Kind:         domain.MediaImage,
		Model:        "gemini-3.1-flash-image",
		Prompt:       "cat",
		ReferenceIDs: []string{validImg.AssetID},
	}); !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected ErrInvalidParameter when AssetStore is nil, got %v", err)
	}

	if upstreamHits.Load() != 0 || solver.calls.Load() != 0 {
		t.Fatalf("expected 0 upstream hits and 0 captcha solves on failed Prepare, got upstream=%d captcha=%d", upstreamHits.Load(), solver.calls.Load())
	}
}

func TestExtractGeneratedMediaPairsTwoLevelNestedAndDeduplication(t *testing.T) {
	t.Parallel()

	refID := "aaaaaaaa-bbbb-4ccc-8ddd-000000000001"
	genID1 := "11111111-2222-4333-8444-555555555551"
	genID2 := "11111111-2222-4333-8444-555555555552"
	scheme := "https"
	refURL := fmt.Sprintf("%s://media.example.test/image/%s", scheme, refID)
	genURL1 := fmt.Sprintf("%s://media.example.test/image/%s-final.png", scheme, genID1)
	genURL2 := fmt.Sprintf("%s://media.example.test/image/%s-final.png", scheme, genID2)
	thumbURL1 := fmt.Sprintf("%s://media.example.test/thumb/preview", scheme)

	exclude := map[string]struct{}{
		strings.ToLower(refID): {},
	}

	// Case 1: 2-level single record where top[0][0] is UUID and top[0][1] is nested metadata slice.
	twoLevelSingle := []any{
		[]any{
			genID1,
			[]any{refID, refURL},
			genURL1,
		},
	}
	singlePairs := extractGeneratedMediaPairs(twoLevelSingle, exclude)
	if len(singlePairs) != 1 || singlePairs[0].mediaID != genID1 || singlePairs[0].imageURL != genURL1 {
		t.Fatalf("2-level single record pairs = %+v, want [{%s %s}]", singlePairs, genID1, genURL1)
	}

	// Case 2: 3-level record list with case-insensitive duplicate mediaID (first unresolved, second resolved) + echoed ref.
	threeLevelDedup := []any{
		[]any{
			[]any{genID1, thumbURL1},
			[]any{strings.ToUpper(genID1), []any{refID, refURL}, genURL1},
			[]any{genID2, []any{"meta", refID}, genURL2},
		},
	}
	dedupPairs := extractGeneratedMediaPairs(threeLevelDedup, exclude)
	if len(dedupPairs) != 2 {
		t.Fatalf("expected 2 deduplicated pairs excluding refID, got %+v", dedupPairs)
	}
	if dedupPairs[0].mediaID != genID1 || dedupPairs[0].imageURL != genURL1 {
		t.Fatalf("dedupPairs[0] = %+v, want mediaID=%q imageURL=%q", dedupPairs[0], genID1, genURL1)
	}
	if dedupPairs[1].mediaID != genID2 || dedupPairs[1].imageURL != genURL2 {
		t.Fatalf("dedupPairs[1] = %+v, want mediaID=%q imageURL=%q", dedupPairs[1], genID2, genURL2)
	}
}

func TestWrapPreCommitRejectErrorRedactsSecretsAndPreservesSentinels(t *testing.T) {
	t.Parallel()

	proxySecret := "ProxyPassSecret8899"
	captchaSecret := "cap-upload-token-secret-7766"
	rawCause := fmt.Errorf("proxy dial failed for user:%s and token=%s: %w", proxySecret, captchaSecret, ErrRateLimited)

	wrapped := wrapPreCommitRejectError(rawCause, proxySecret, captchaSecret)
	if !errors.Is(wrapped, adapter.ErrSubmitRejectedBeforeCommit) || !errors.Is(wrapped, ErrRateLimited) {
		t.Fatalf("expected sentinels preserved, got %v", wrapped)
	}
	for _, leaked := range []string{proxySecret, captchaSecret} {
		if strings.Contains(wrapped.Error(), leaked) {
			t.Fatalf("wrapped error leaked secret %q: %s", leaked, wrapped.Error())
		}
	}
	if normalizeMimeAlias(" IMAGE/JPG ") != staging.MimeJPEG {
		t.Fatalf("expected image/jpg normalized to %q", staging.MimeJPEG)
	}
}

