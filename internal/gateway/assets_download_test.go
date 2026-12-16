package gateway

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/staging"
)

func sampleValidPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 4, 4))
	img.Set(0, 0, color.RGBA{R: 255, G: 120, B: 40, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func TestDownloadAssetEndpoint(t *testing.T) {
	t.Parallel()

	pngBytes := sampleValidPNG(t)
	store := staging.NewMemoryAssetStore()
	meta, err := store.Save(context.Background(), "sample.png", "image/png", pngBytes)
	if err != nil {
		t.Fatalf("store.Save: %v", err)
	}

	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithAssetStore(store))

	// GET returns exact bytes and immutable cache headers.
	req := httptest.NewRequest(http.MethodGet, "/v1/media/assets/"+meta.AssetID, nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET status = %d, want 200 (body=%s)", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); ct != staging.MimePNG {
		t.Fatalf("Content-Type = %q, want %q", ct, staging.MimePNG)
	}
	if !bytes.Equal(rec.Body.Bytes(), pngBytes) {
		t.Fatalf("downloaded bytes mismatch: got %d want %d", rec.Body.Len(), len(pngBytes))
	}
	etag := rec.Header().Get("ETag")
	if etag == "" {
		t.Fatalf("expected non-empty ETag header")
	}

	// If-None-Match returns 304 Not Modified with empty body.
	req304 := httptest.NewRequest(http.MethodGet, "/v1/media/assets/"+meta.AssetID, nil)
	req304.Header.Set("If-None-Match", etag)
	rec304 := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("If-None-Match got status=%d bodyLen=%d, want 304/0", rec304.Code, rec304.Body.Len())
	}

	// HEAD returns headers without body.
	reqHead := httptest.NewRequest(http.MethodHead, "/v1/media/assets/"+meta.AssetID, nil)
	recHead := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recHead, reqHead)
	if recHead.Code != http.StatusOK || recHead.Body.Len() != 0 {
		t.Fatalf("HEAD got status=%d bodyLen=%d, want 200/0", recHead.Code, recHead.Body.Len())
	}

	// Invalid ID returns 400; missing valid ID returns 404.
	recBad := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, "/v1/media/assets/not-a-valid-id", nil))
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("invalid id status = %d, want 400", recBad.Code)
	}

	recMissing := httptest.NewRecorder()
	srv.Handler().ServeHTTP(recMissing, httptest.NewRequest(http.MethodGet, "/v1/media/assets/ast_0123456789abcdef01234567", nil))
	if recMissing.Code != http.StatusNotFound {
		t.Fatalf("missing id status = %d, want 404", recMissing.Code)
	}

	// Unconfigured store returns 503.
	noStoreSrv := NewServer("127.0.0.1:0", "0.1.0-test")
	rec503 := httptest.NewRecorder()
	noStoreSrv.Handler().ServeHTTP(rec503, httptest.NewRequest(http.MethodGet, "/v1/media/assets/"+meta.AssetID, nil))
	if rec503.Code != http.StatusServiceUnavailable {
		t.Fatalf("unconfigured store status = %d, want 503", rec503.Code)
	}
}
