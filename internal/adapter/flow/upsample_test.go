package flow

import (
	"bytes"
	"encoding/base64"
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

func TestUpsample2KAnd4KURLAndBase64AssetPersistence(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "upsample@example.com")

	store := staging.NewMemoryAssetStore()
	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	raw4KPNG := samplePNGBytes("real-4k-upsampled-pixels")
	raw4KBase64 := base64.StdEncoding.EncodeToString(raw4KPNG)
	raw2KPNG := samplePNGBytes("real-2k-data-uri-pixels")
	raw2KDataURI := "data:image/png;base64," + base64.StdEncoding.EncodeToString(raw2KPNG)

	var mu sync.Mutex
	var upsampleArgs []struct {
		rpcID   string
		mediaID string
		resEnum float64
		srcPath string
	}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "111", "at-up")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			// Return 1K inline URL AND mediaID; upsample must keep mediaID and NOT return 1K URL.
			oneKURL := srv.URL + "/image/" + mediaUUID + "-1k.png"
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, oneKURL}}}))))
		case rpcUpsampleImage2K4K:
			mid, _ := arg[0].(string)
			resEnum, _ := arg[1].(float64)
			mu.Lock()
			upsampleArgs = append(upsampleArgs, struct {
				rpcID   string
				mediaID string
				resEnum float64
				srcPath string
			}{rpcID: rpcID, mediaID: mid, resEnum: resEnum, srcPath: r.URL.Query().Get("source-path")})
			callNum := len(upsampleArgs)
			mu.Unlock()
			switch callNum {
			case 1: // 2K URL
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mid, srv.URL + "/image/" + mid + "-2k.png"}))))
			case 2: // 2K data URI base64
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mid, raw2KDataURI}))))
			default: // 4K raw base64 with whitespace/newlines
				wrapped := raw4KBase64[:12] + "\n " + raw4KBase64[12:]
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mid, wrapped}))))
			}
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:    srv.URL,
		Vault:      v,
		AssetStore: store,
		Accounts:   map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierUlt}},
		Captcha:    &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	// 1) 2K URL
	prep1, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-2k-url", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-2k", Prompt: "studio vase",
	})
	if err != nil {
		t.Fatalf("Prepare 2K URL: %v", err)
	}
	rec1, err := adp.Submit(ctx, prep1)
	if err != nil {
		t.Fatalf("Submit 2K URL: %v", err)
	}
	st1, err := adp.Poll(ctx, rec1)
	if err != nil || st1.Phase != domain.PhaseSucceeded {
		t.Fatalf("Poll 2K URL: st=%+v err=%v", st1, err)
	}
	if len(st1.MediaURLs) != 1 || !strings.HasSuffix(st1.MediaURLs[0], "-2k.png") {
		t.Fatalf("expected 2K URL, got %v", st1.MediaURLs)
	}

	// 2) 2K data URI Base64 saved directly to AssetStore
	prep2, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-2k-data-uri", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-2k", Prompt: "ceramic bowl",
	})
	if err != nil {
		t.Fatalf("Prepare 2K data URI: %v", err)
	}
	rec2, err := adp.Submit(ctx, prep2)
	if err != nil {
		t.Fatalf("Submit 2K data URI: %v", err)
	}
	st2, err := adp.Poll(ctx, rec2)
	if err != nil || st2.Phase != domain.PhaseSucceeded || len(st2.MediaURLs) != 1 {
		t.Fatalf("Poll 2K data URI: st=%+v err=%v", st2, err)
	}
	assetID2 := strings.TrimPrefix(st2.MediaURLs[0], stagedAssetURLPathPrefix)
	loaded2, err := store.Load(ctx, assetID2)
	if err != nil || !bytes.Equal(loaded2.Data, raw2KPNG) {
		t.Fatalf("stored 2K asset mismatch: err=%v len=%d", err, len(loaded2.Data))
	}

	// 3) 4K raw Base64 with whitespace saved directly to AssetStore
	prep3, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-4k-b64", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-4k", Prompt: "mountain dawn",
	})
	if err != nil {
		t.Fatalf("Prepare 4K b64: %v", err)
	}
	rec3, err := adp.Submit(ctx, prep3)
	if err != nil {
		t.Fatalf("Submit 4K b64: %v", err)
	}
	st3, err := adp.Poll(ctx, rec3)
	if err != nil || st3.Phase != domain.PhaseSucceeded || len(st3.MediaURLs) != 1 {
		t.Fatalf("Poll 4K b64: st=%+v err=%v", st3, err)
	}
	if !strings.HasPrefix(st3.MediaURLs[0], stagedAssetURLPathPrefix) {
		t.Fatalf("expected staged asset path for 4K base64, got %q", st3.MediaURLs[0])
	}
	assetID3 := strings.TrimPrefix(st3.MediaURLs[0], stagedAssetURLPathPrefix)
	loaded3, err := store.Load(ctx, assetID3)
	if err != nil || !bytes.Equal(loaded3.Data, raw4KPNG) {
		t.Fatalf("stored 4K asset mismatch: err=%v len=%d", err, len(loaded3.Data))
	}

	// Verify RPC arguments & source-path
	wantPath := "/project/" + projectUUID
	if len(upsampleArgs) != 3 ||
		upsampleArgs[0].resEnum != 1 || upsampleArgs[0].mediaID != mediaUUID || upsampleArgs[0].srcPath != wantPath ||
		upsampleArgs[1].resEnum != 1 || upsampleArgs[1].mediaID != mediaUUID || upsampleArgs[1].srcPath != wantPath ||
		upsampleArgs[2].resEnum != 2 || upsampleArgs[2].mediaID != mediaUUID || upsampleArgs[2].srcPath != wantPath {
		t.Fatalf("unexpected upsample RPC args: %+v", upsampleArgs)
	}
}

func TestUpsampleBase64WithoutAssetStoreReturnsDataURI(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "noasset@example.com")

	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	rawPNG := samplePNGBytes("no-store-4k")
	rawB64NoPad := strings.TrimRight(base64.StdEncoding.EncodeToString(rawPNG), "=")

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "222", "at-ns")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, nil}}}))))
		case rpcUpsampleImage2K4K:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaUUID, rawB64NoPad}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:  srv.URL,
		Vault:    v,
		Accounts: map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierUlt}},
		Captcha:  &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-4k-no-store", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-4k", Prompt: "lake",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	rec, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	st, err := adp.Poll(ctx, rec)
	if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
		t.Fatalf("Poll unexpected: st=%+v err=%v", st, err)
	}
	wantURI := "data:image/png;base64," + base64.StdEncoding.EncodeToString(rawPNG)
	if st.MediaURLs[0] != wantURI {
		t.Fatalf("expected standard data URI %q, got %q", wantURI, st.MediaURLs[0])
	}
}

func TestUpsampleFailsLoudlyNeverFallsBackTo1K(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	projectUUID := uuid.NewString()

	cases := []struct {
		name     string
		genBody  func(baseURL, mediaID string) []any
		upStatus int
		upBody   func(mediaID string) string
		wantRPCs int
	}{
		{
			name: "missing_media_id",
			genBody: func(baseURL, _ string) []any {
				// Return URL only without any UUID.
				return []any{baseURL + "/image/only-1k-no-uuid.png"}
			},
			wantRPCs: 0,
		},
		{
			name: "empty_upsample_payload",
			genBody: func(baseURL, mediaID string) []any {
				return []any{[]any{[]any{mediaID, baseURL + "/image/" + mediaID + "-1k.png"}}}
			},
			upStatus: http.StatusOK,
			upBody:   func(string) string { return batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{nil})) },
			wantRPCs: 1,
		},
		{
			name: "upsample_rpc_error",
			genBody: func(baseURL, mediaID string) []any {
				return []any{[]any{[]any{mediaID, baseURL + "/image/" + mediaID + "-1k.png"}}}
			},
			upStatus: http.StatusOK,
			upBody: func(string) string {
				return batchExecuteBody([]any{"wrb.fr", rpcUpsampleImage2K4K, nil, nil, nil, []any{3, "PUBLIC_ERROR_UPSAMPLE_FAILED"}, "generic"})
			},
			wantRPCs: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := newTestVault(t)
			seedFlowSession(t, v, "flow-1", "failup@example.com")
			mediaUUID := uuid.NewString()
			var upCalls atomic.Int32

			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "333", "at-fail")))
					return
				}
				rpcID, _, _ := decodeBatchExecuteArg(t, r)
				switch rpcID {
				case rpcCreateProject:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
				case rpcGenerateImage:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, tc.genBody(srv.URL, mediaUUID)))))
				case rpcUpsampleImage2K4K:
					upCalls.Add(1)
					w.WriteHeader(tc.upStatus)
					_, _ = w.Write([]byte(tc.upBody(mediaUUID)))
				default:
					http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
				}
			}))
			defer srv.Close()

			adp, err := New(ctx, Config{
				BaseURL:  srv.URL,
				Vault:    v,
				Accounts: map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierUlt}},
				Captcha:  &stubCaptchaSolver{},
			})
			if err != nil {
				t.Fatalf("flow.New: %v", err)
			}
			defer func() { _ = adp.Close() }()

			prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
				IdempotencyKey: "fail-up-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image-4k",
				Prompt:         "must fail loudly",
			})
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			if _, err := adp.Submit(ctx, prep); err == nil {
				t.Fatalf("expected loud error when upsample fails, got nil")
			}
			if int(upCalls.Load()) != tc.wantRPCs {
				t.Fatalf("upsample RPC calls = %d, want %d", upCalls.Load(), tc.wantRPCs)
			}
		})
	}
}

func TestUpsampleMultiImagePreservesOrder(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "multiup@example.com")

	projectUUID := uuid.NewString()
	ids := []string{uuid.NewString(), uuid.NewString(), uuid.NewString()}

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "444", "at-mo")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			items := make([]any, 0, len(ids))
			for _, id := range ids {
				items = append(items, []any{id, srv.URL + "/image/" + id + "-1k.png"})
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{items}))))
		case rpcUpsampleImage2K4K:
			mid, _ := arg[0].(string)
			// Delay earlier images more than later ones to prove ordering does not depend on completion order.
			if mid == ids[0] {
				time.Sleep(40 * time.Millisecond)
			} else if mid == ids[1] {
				time.Sleep(20 * time.Millisecond)
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mid, srv.URL + "/image/" + mid + "-2k.png"}))))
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

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "multi-up-order",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-2k",
		Prompt:         "three ordered posters",
		N:              3,
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	rec, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	st, err := adp.Poll(ctx, rec)
	if err != nil || st.Phase != domain.PhaseSucceeded {
		t.Fatalf("Poll: st=%+v err=%v", st, err)
	}
	want := []string{
		srv.URL + "/image/" + ids[0] + "-2k.png",
		srv.URL + "/image/" + ids[1] + "-2k.png",
		srv.URL + "/image/" + ids[2] + "-2k.png",
	}
	if !slices.Equal(st.MediaURLs, want) {
		t.Fatalf("upsampled MediaURLs order mismatch:\ngot:  %v\nwant: %v", st.MediaURLs, want)
	}
}

func TestUpsample8KDirectAndAsyncAs29sPolling(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "ultra8k@example.com")

	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	asyncOpUUID := uuid.NewString()
	var lcCalls atomic.Int32
	var as29sCalls atomic.Int32
	var gotResEnums []float64
	var mu sync.Mutex

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "555", "at-8k")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, srv.URL + "/image/" + mediaUUID + "-1k.png"}}}))))
		case rpcUpsampleImage8K:
			n := lcCalls.Add(1)
			resEnum, _ := arg[1].(float64)
			mu.Lock()
			gotResEnums = append(gotResEnums, resEnum)
			mu.Unlock()
			if n == 1 {
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage8K, []any{mediaUUID, srv.URL + "/image/" + mediaUUID + "-8k-direct.png"}))))
				return
			}
			// Second call returns async UUID without immediate image URL/data.
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage8K, []any{asyncOpUUID}))))
		case rpcResolveMedia:
			n := as29sCalls.Add(1)
			if n == 1 {
				// Still processing
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{asyncOpUUID}))))
				return
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{asyncOpUUID, srv.URL + "/image/" + asyncOpUUID + "-8k-async.png"}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:  srv.URL,
		Vault:    v,
		Accounts: map[string]AccountConfig{"flow-1": {Tier: domain.FlowTierUltra}},
		Captcha:  &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	adp.upsamplePollInterval = 5 * time.Millisecond
	defer func() { _ = adp.Close() }()

	// Direct 8K
	prep1, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-8k-direct", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-8k", Prompt: "epic vista",
	})
	if err != nil {
		t.Fatalf("Prepare 8K direct: %v", err)
	}
	rec1, err := adp.Submit(ctx, prep1)
	if err != nil {
		t.Fatalf("Submit 8K direct: %v", err)
	}
	st1, err := adp.Poll(ctx, rec1)
	if err != nil || len(st1.MediaURLs) != 1 || !strings.HasSuffix(st1.MediaURLs[0], "-8k-direct.png") {
		t.Fatalf("8K direct unexpected: st=%+v err=%v", st1, err)
	}

	// Async 8K polled via as29s
	prep2, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "up-8k-async", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-8k", Prompt: "deep cosmos",
	})
	if err != nil {
		t.Fatalf("Prepare 8K async: %v", err)
	}
	rec2, err := adp.Submit(ctx, prep2)
	if err != nil {
		t.Fatalf("Submit 8K async: %v", err)
	}
	st2, err := adp.Poll(ctx, rec2)
	if err != nil || len(st2.MediaURLs) != 1 || !strings.HasSuffix(st2.MediaURLs[0], "-8k-async.png") {
		t.Fatalf("8K async unexpected: st=%+v err=%v", st2, err)
	}
	if !slices.Equal(gotResEnums, []float64{3, 3}) {
		t.Fatalf("LcEY2c res enums = %v, want [3 3]", gotResEnums)
	}
	if as29sCalls.Load() != 2 {
		t.Fatalf("expected 2 as29s polls for async 8K, got %d", as29sCalls.Load())
	}
}
