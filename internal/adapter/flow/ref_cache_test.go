package flow

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func TestConcurrentRefUploadsBoundedAndOrdered(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "refs14@example.com")
	store := staging.NewMemoryAssetStore()

	const totalRefs = 14
	assetIDs := make([]string, totalRefs)
	for i := 0; i < totalRefs; i++ {
		meta, err := store.Save(ctx, fmt.Sprintf("ref-%02d.png", i), staging.MimePNG, samplePNGBytes(fmt.Sprintf("unique-ref-%02d", i)))
		if err != nil {
			t.Fatalf("save ref %d: %v", i, err)
		}
		assetIDs[i] = meta.AssetID
	}

	projectUUID := uuid.NewString()
	var (
		active        atomic.Int32
		maxActive     atomic.Int32
		uploadCalls   atomic.Int32
		mu            sync.Mutex
		mediaByIdx    = make(map[string]string)
		uploadedRefs  []string
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "1", "at-refs")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcUploadImage:
			cur := active.Add(1)
			for {
				prev := maxActive.Load()
				if cur <= prev || maxActive.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(25 * time.Millisecond)
			active.Add(-1)

			uploadCalls.Add(1)
			fname, _ := arg[8].(string)
			mid := uuid.NewString()
			mu.Lock()
			mediaByIdx[fname] = mid
			mu.Unlock()
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{srv.URL + "/image/" + mid, projectUUID}))))
		case rpcGenerateImage:
			reqs, _ := arg[1].([]any)
			req0, _ := reqs[0].([]any)
			refs, _ := req0[2].([]any)
			mu.Lock()
			uploadedRefs = uploadedRefs[:0]
			for _, rawRef := range refs {
				entry, _ := rawRef.([]any)
				id, _ := entry[0].(string)
				uploadedRefs = append(uploadedRefs, id)
			}
			mu.Unlock()
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), srv.URL + "/image/done.png"}}}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL: srv.URL, Vault: v, AssetStore: store,
		Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "concurrent-14-refs", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "combine all 14 refs", ReferenceIDs: assetIDs,
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if _, err := adp.Submit(ctx, prep); err != nil {
		t.Fatalf("Submit: %v", err)
	}

	if uploadCalls.Load() != totalRefs {
		t.Fatalf("expected %d maseQ uploads, got %d", totalRefs, uploadCalls.Load())
	}
	peak := maxActive.Load()
	if peak <= 1 || peak > int32(defaultRefUploadConcurrency) {
		t.Fatalf("expected bounded concurrency in (1, %d], got %d", defaultRefUploadConcurrency, peak)
	}

	wantOrder := make([]string, totalRefs)
	for i := 0; i < totalRefs; i++ {
		wantOrder[i] = mediaByIdx[fmt.Sprintf("ref-%02d.png", i)]
	}
	if !slices.Equal(uploadedRefs, wantOrder) {
		t.Fatalf("ogiZ0b received refs out of order:\ngot:  %v\nwant: %v", uploadedRefs, wantOrder)
	}
}

func TestConcurrentRefUploadFailureCancelsPeers(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "refcancel@example.com")
	store := staging.NewMemoryAssetStore()

	assetIDs := make([]string, 6)
	for i := range assetIDs {
		meta, _ := store.Save(ctx, fmt.Sprintf("c-%d.png", i), staging.MimePNG, samplePNGBytes(fmt.Sprintf("cancel-ref-%d", i)))
		assetIDs[i] = meta.AssetID
	}

	projectUUID := uuid.NewString()
	var canceledPeers atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "2", "at-cancel")))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcUploadImage:
			fname, _ := arg[8].(string)
			if fname == "c-0.png" {
				http.Error(w, "PUBLIC_ERROR_INVALID_IMAGE", http.StatusBadRequest)
				return
			}
			select {
			case <-r.Context().Done():
				canceledPeers.Add(1)
			case <-time.After(3 * time.Second):
			}
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL: srv.URL, Vault: v, AssetStore: store,
		Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cancel-refs-test", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "fail fast", ReferenceIDs: assetIDs,
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	start := time.Now()
	if _, err := adp.Submit(ctx, prep); err == nil {
		t.Fatal("expected error when one reference upload fails")
	}
	if time.Since(start) > 2*time.Second {
		t.Fatalf("expected sibling uploads to cancel promptly, took %s", time.Since(start))
	}
}

func TestRefMediaCacheMemoryAndSQLiteRestart(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "ref-cache.db")
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "refcache@example.com")
	store := staging.NewMemoryAssetStore()

	ref1, _ := store.Save(ctx, "shared-1.png", staging.MimePNG, samplePNGBytes("shared-designer-ref-1"))
	ref2, _ := store.Save(ctx, "shared-2.png", staging.MimePNG, samplePNGBytes("shared-designer-ref-2"))

	projectUUID := uuid.NewString()
	var maseQCalls atomic.Int32
	var captchaUploadCalls atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "3", "at-cache")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcUploadImage:
			maseQCalls.Add(1)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{srv.URL + "/image/" + uuid.NewString(), projectUUID}))))
		case rpcGenerateImage:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), srv.URL + "/image/out.png"}}}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{
		fn: func(_ context.Context, req CaptchaRequest) (CaptchaSolution, error) {
			if req.PageAction == UploadImageAction {
				captchaUploadCalls.Add(1)
			}
			return CaptchaSolution{Token: "tok-cache"}, nil
		},
	}

	newAdp := func() *Adapter {
		t.Helper()
		adp, err := New(ctx, Config{
			BaseURL: srv.URL, Vault: v, AssetStore: store, JournalPath: dbPath,
			Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: solver,
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		return adp
	}

	adp1 := newAdp()
	// Job 1: cold cache -> 2 uploads, 2 upload captchas.
	p1, _ := adp1.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cache-job-1", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "first", ReferenceIDs: []string{ref1.AssetID, ref2.AssetID},
	})
	if _, err := adp1.Submit(ctx, p1); err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	if maseQCalls.Load() != 2 || captchaUploadCalls.Load() != 2 {
		t.Fatalf("job 1 cold cache expected 2 uploads/captchas, got uploads=%d captchas=%d", maseQCalls.Load(), captchaUploadCalls.Load())
	}

	// Job 2: memory cache hit -> 0 additional uploads/captchas.
	p2, _ := adp1.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cache-job-2", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "second", ReferenceIDs: []string{ref2.AssetID, ref1.AssetID},
	})
	if _, err := adp1.Submit(ctx, p2); err != nil {
		t.Fatalf("Submit 2: %v", err)
	}
	if maseQCalls.Load() != 2 || captchaUploadCalls.Load() != 2 {
		t.Fatalf("job 2 memory cache hit expected 0 new uploads/captchas, got uploads=%d captchas=%d", maseQCalls.Load(), captchaUploadCalls.Load())
	}
	if err := adp1.Close(); err != nil {
		t.Fatalf("adp1.Close: %v", err)
	}

	// Restart adapter on the same SQLite DB -> disk cache hit -> 0 additional uploads/captchas.
	adp2 := newAdp()
	defer func() { _ = adp2.Close() }()
	p3, _ := adp2.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cache-job-3", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "third after restart", ReferenceIDs: []string{ref1.AssetID, ref2.AssetID},
	})
	if _, err := adp2.Submit(ctx, p3); err != nil {
		t.Fatalf("Submit 3 after restart: %v", err)
	}
	if maseQCalls.Load() != 2 || captchaUploadCalls.Load() != 2 {
		t.Fatalf("job 3 SQLite cache hit expected 0 new uploads/captchas, got uploads=%d captchas=%d", maseQCalls.Load(), captchaUploadCalls.Load())
	}
}
