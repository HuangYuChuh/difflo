package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func testJPEGBytes(tag byte) []byte {
	return []byte{0xFF, 0xD8, 0xFF, 0xE0, 0x00, 0x10, 'J', 'F', 'I', 'F', 0x00, 0x01, tag, 0xFF, 0xD9}
}

func testPNGBytes(tag byte) []byte {
	return []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 0x00, 0x00, 0x00, 0x0D, 'I', 'H', 'D', 'R', tag}
}

func testWebPBytes(tag byte) []byte {
	return []byte{'R', 'I', 'F', 'F', 0x18, 0x00, 0x00, 0x00, 'W', 'E', 'B', 'P', 'V', 'P', '8', ' ', tag, 0x01, 0x02, 0x03}
}

func testMP4Bytes(major string, tag byte) []byte {
	buf := make([]byte, 24)
	binary.BigEndian.PutUint32(buf[0:4], 24)
	copy(buf[4:8], "ftyp")
	copy(buf[8:12], major)
	binary.BigEndian.PutUint32(buf[12:16], 0x00000200)
	copy(buf[16:20], major)
	copy(buf[20:24], "mp41")
	return append(buf, 0x00, 0x00, 0x00, 0x09, 'm', 'd', 'a', 't', tag)
}

func newMultipartUploadRequest(t *testing.T, fieldName, filename, partContentType string, payload []byte) *http.Request {
	t.Helper()
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)

	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name=%q; filename=%q`, fieldName, filename))
	if partContentType != "" {
		h.Set("Content-Type", partContentType)
	}
	part, err := mw.CreatePart(h)
	if err != nil {
		t.Fatalf("CreatePart: %v", err)
	}
	if _, err := part.Write(payload); err != nil {
		t.Fatalf("Write part: %v", err)
	}
	if err := mw.Close(); err != nil {
		t.Fatalf("Close multipart writer: %v", err)
	}

	req := httptest.NewRequest(http.MethodPost, "/v1/media/assets", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return req
}

func TestAssetsAndQuoteUnconfiguredReturn503(t *testing.T) {
	srv := NewServer("127.0.0.1:0", "0.1.0-test")

	assetReq := httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(`{"data_base64":"AA=="}`))
	assetReq.Header.Set("Content-Type", "application/json")
	assetRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(assetRec, assetReq)
	if assetRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/media/assets without store: expected 503, got %d (%s)", assetRec.Code, assetRec.Body.String())
	}

	quoteReq := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"seedream-3.0","prompt":"hi"}`))
	quoteRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(quoteRec, quoteReq)
	if quoteRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/media/quote without service: expected 503, got %d (%s)", quoteRec.Code, quoteRec.Body.String())
	}

	var nilFn QuoteServiceFunc
	srvNilFn := NewServer("127.0.0.1:0", "0.1.0-test", WithQuoteService(nilFn))
	nilRec := httptest.NewRecorder()
	srvNilFn.Handler().ServeHTTP(nilRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"seedream-3.0","prompt":"hi"}`)))
	if nilRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("POST /v1/media/quote with nil QuoteServiceFunc: expected 503, got %d", nilRec.Code)
	}
}

func TestUploadAssetsMultipartAndBase64JSONDedupAndPersistence(t *testing.T) {
	store, err := staging.NewFileAssetStore(filepath.Join(t.TempDir(), "staged"))
	if err != nil {
		t.Fatalf("NewFileAssetStore: %v", err)
	}
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithAssetStore(store))

	formats := []struct {
		name     string
		filename string
		mimeType string
		data     []byte
	}{
		{"jpeg", "ref.jpg", staging.MimeJPEG, testJPEGBytes(1)},
		{"png", "ref.png", staging.MimePNG, testPNGBytes(2)},
		{"webp", "ref.webp", staging.MimeWebP, testWebPBytes(3)},
		{"mp4", "ref.mp4", staging.MimeMP4, testMP4Bytes("isom", 4)},
	}

	for _, tc := range formats {
		t.Run("multipart_"+tc.name, func(t *testing.T) {
			req := newMultipartUploadRequest(t, "file", tc.filename, tc.mimeType, tc.data)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)

			if rec.Code != http.StatusCreated {
				t.Fatalf("expected 201 Created, got %d: %s", rec.Code, rec.Body.String())
			}
			var got AssetUploadResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
				t.Fatalf("unmarshal response: %v", err)
			}

			sum := sha256.Sum256(tc.data)
			wantSHA := hex.EncodeToString(sum[:])
			wantID := "ast_" + wantSHA[:24]
			if got.AssetID != wantID || got.SHA256 != wantSHA || got.MimeType != tc.mimeType || got.SizeBytes != int64(len(tc.data)) {
				t.Fatalf("unexpected upload response: %+v", got)
			}

			loaded, err := store.Load(context.Background(), got.AssetID)
			if err != nil {
				t.Fatalf("store.Load(%s): %v", got.AssetID, err)
			}
			if !bytes.Equal(loaded.Data, tc.data) {
				t.Fatalf("stored bytes mismatch")
			}
		})
	}

	t.Run("json_base64_deduplicates_with_multipart_and_sanitizes_traversal_filename", func(t *testing.T) {
		sharedPNG := testPNGBytes(2)
		rawB64 := base64.RawStdEncoding.EncodeToString(sharedPNG)
		payload := fmt.Sprintf(`{"filename":"../../etc/shadow","content_type":"application/octet-stream","data_base64":%q}`, rawB64)

		req := httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(payload))
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusCreated {
			t.Fatalf("expected 201 Created, got %d: %s", rec.Code, rec.Body.String())
		}
		var got AssetUploadResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		sum := sha256.Sum256(sharedPNG)
		wantSHA := hex.EncodeToString(sum[:])
		if got.AssetID != "ast_"+wantSHA[:24] || got.MimeType != staging.MimePNG {
			t.Fatalf("expected deduplicated PNG asset_id, got %+v", got)
		}
		if got.Filename != "shadow.png" {
			t.Fatalf("expected sanitized & canonicalized caller filename shadow.png, got %q", got.Filename)
		}
	})
}

func TestUploadAssetsRejectsForgedInvalidAndOversizedPayloads(t *testing.T) {
	store := staging.NewMemoryAssetStore()
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithAssetStore(store))

	t.Run("forged_extensions_and_malformed_requests_return_400", func(t *testing.T) {
		multipartBad := []struct {
			name      string
			fieldName string
			filename  string
			mimeType  string
			data      []byte
		}{
			{"empty_file", "file", "empty.png", "image/png", nil},
			{"missing_file_field", "wrong_field", "ok.png", "image/png", testPNGBytes(1)},
			{"html_as_jpeg", "file", "fake.jpg", "image/jpeg", []byte("<!doctype html><html></html>")},
			{"gif_as_png", "file", "fake.png", "image/png", []byte("GIF89a\x01\x00\x01\x00")},
			{"wav_as_webp", "file", "fake.webp", "image/webp", []byte("RIFF\x24\x00\x00\x00WAVEfmt ")},
			{"mov_as_mp4", "file", "fake.mp4", "video/mp4", []byte{0, 0, 0, 20, 'f', 't', 'y', 'p', 'q', 't', ' ', ' ', 0, 0, 0, 0, 'q', 't', ' ', ' '}},
		}
		for _, tc := range multipartBad {
			req := newMultipartUploadRequest(t, tc.fieldName, tc.filename, tc.mimeType, tc.data)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400, got %d (%s)", tc.name, rec.Code, rec.Body.String())
			}
		}

		var bigFieldBody bytes.Buffer
		bigFieldMW := multipart.NewWriter(&bigFieldBody)
		_ = bigFieldMW.WriteField("meta", strings.Repeat("x", int(maxMultipartFieldBytes)+10))
		fw, _ := bigFieldMW.CreateFormFile("file", "ok.png")
		_, _ = fw.Write(testPNGBytes(3))
		_ = bigFieldMW.Close()
		bigFieldReq := httptest.NewRequest(http.MethodPost, "/v1/media/assets", &bigFieldBody)
		bigFieldReq.Header.Set("Content-Type", bigFieldMW.FormDataContentType())
		bigFieldRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(bigFieldRec, bigFieldReq)
		if bigFieldRec.Code != http.StatusBadRequest {
			t.Fatalf("oversized non-file multipart field: expected 400, got %d", bigFieldRec.Code)
		}

		var manyPartsBody bytes.Buffer
		manyMW := multipart.NewWriter(&manyPartsBody)
		for i := 0; i <= maxMultipartParts; i++ {
			_ = manyMW.WriteField(fmt.Sprintf("f%d", i), "v")
		}
		_ = manyMW.Close()
		manyReq := httptest.NewRequest(http.MethodPost, "/v1/media/assets", &manyPartsBody)
		manyReq.Header.Set("Content-Type", manyMW.FormDataContentType())
		manyRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(manyRec, manyReq)
		if manyRec.Code != http.StatusBadRequest {
			t.Fatalf("excessive multipart parts: expected 400, got %d", manyRec.Code)
		}

		jsonBad := []struct {
			name        string
			contentType string
			body        string
		}{
			{"unsupported_content_type", "text/plain", "raw"},
			{"empty_base64", "application/json", `{"filename":"a.png","data_base64":""}`},
			{"corrupt_base64", "application/json", `{"filename":"a.png","data_base64":"!!!not-base64!!!"}`},
			{"unknown_json_field", "application/json", `{"filename":"a.png","data_base64":"AA==","extra":true}`},
			{"forged_exe_as_png_json", "application/json", fmt.Sprintf(`{"filename":"evil.png","content_type":"image/png","data_base64":%q}`, base64.StdEncoding.EncodeToString([]byte("MZ\x90\x00executable")))},
		}
		for _, tc := range jsonBad {
			req := httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", tc.contentType)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("%s: expected 400, got %d (%s)", tc.name, rec.Code, rec.Body.String())
			}
		}
	})

	t.Run("oversize_image_returns_413_while_25mib_video_succeeds_and_oversize_video_returns_413", func(t *testing.T) {
		overImg := make([]byte, staging.MaxImageBytes+1)
		copy(overImg, testPNGBytes(7))

		mpReq := newMultipartUploadRequest(t, "file", "huge.png", "image/png", overImg)
		mpRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(mpRec, mpReq)
		if mpRec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("multipart >20MiB PNG: expected 413, got %d (%s)", mpRec.Code, mpRec.Body.String())
		}

		jsonImgBody := fmt.Sprintf(`{"filename":"huge.png","content_type":"image/png","data_base64":%q}`, base64.StdEncoding.EncodeToString(overImg))
		jsonReq := httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(jsonImgBody))
		jsonReq.Header.Set("Content-Type", "application/json")
		jsonRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(jsonRec, jsonReq)
		if jsonRec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("JSON >20MiB PNG: expected 413, got %d (%s)", jsonRec.Code, jsonRec.Body.String())
		}

		valid21MiBVideo := make([]byte, 21<<20)
		copy(valid21MiBVideo, testMP4Bytes("isom", 5))
		vidJSONBody := fmt.Sprintf(`{"filename":"clip.mp4","content_type":"video/mp4","data_base64":%q}`, base64.StdEncoding.EncodeToString(valid21MiBVideo))
		vidReq := httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(vidJSONBody))
		vidReq.Header.Set("Content-Type", "application/json")
		vidRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(vidRec, vidReq)
		if vidRec.Code != http.StatusCreated {
			t.Fatalf("JSON 21MiB MP4: expected 201 Created, got %d (%s)", vidRec.Code, vidRec.Body.String())
		}

		overVideo := make([]byte, staging.MaxVideoBytes+1)
		copy(overVideo, testMP4Bytes("mp42", 6))
		overVidReq := newMultipartUploadRequest(t, "file", "too_big.mp4", "video/mp4", overVideo)
		overVidRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(overVidRec, overVidReq)
		if overVidRec.Code != http.StatusRequestEntityTooLarge {
			t.Fatalf("multipart >100MiB MP4: expected 413, got %d (%s)", overVidRec.Code, overVidRec.Body.String())
		}
	})
}

func TestQuoteMultiAccountRankingAndLedgerAdaptation(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)
	resetSoon := now.Add(2 * time.Hour)
	resetLater := now.Add(48 * time.Hour)

	memLedger := ledger.NewMemoryLedger()
	accounts := []domain.AccountState{
		{
			ID:             "acc-daily",
			Provider:       "dreamina",
			Channel:        domain.ChannelOfficialCLI,
			Enabled:        true,
			Priority:       20,
			MaxConcurrency: 2,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				Models:     []string{"seedream-3.0"},
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketDailyFree, Remaining: 15, KnownExact: true, ResetsAt: &resetSoon},
			},
			Health: domain.HealthSnapshot{SuccessRate: 0.90, EWMALatency: 20 * time.Second},
		},
		{
			ID:             "acc-sub-urgent",
			Provider:       "libtv",
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			Priority:       10,
			MaxConcurrency: 4,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaImage},
				Models:     []string{"seedream-3.0"},
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketMonthlySub, Remaining: 400, KnownExact: true, ResetsAt: &resetSoon},
			},
			Health: domain.HealthSnapshot{SuccessRate: 0.99, EWMALatency: 6 * time.Second},
		},
		{
			ID:             "acc-sub-calm",
			Provider:       "libtv",
			Channel:        domain.ChannelOfficialMCP,
			Enabled:        true,
			Priority:       5,
			MaxConcurrency: 4,
			Capabilities: domain.CapabilitySet{
				MediaKinds:    []domain.MediaKind{domain.MediaImage},
				Models:        []string{"seedream-3.0"},
				SupportsRelax: true,
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketMonthlySub, Remaining: 40, KnownExact: true, ResetsAt: &resetLater},
				{Kind: domain.BucketRelaxFree, KnownExact: false},
			},
			Health: domain.HealthSnapshot{SuccessRate: 0.95, EWMALatency: 12 * time.Second},
		},
		{
			ID:             "acc-payg",
			Provider:       "payg",
			Channel:        domain.ChannelOfficialAPI,
			Enabled:        true,
			Priority:       100,
			MaxConcurrency: 10,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				Models:     []string{"seedream-3.0"},
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketPaygCash, Remaining: 50, KnownExact: true},
			},
			Health: domain.HealthSnapshot{SuccessRate: 0.98, EWMALatency: 8 * time.Second},
		},
	}
	for _, acc := range accounts {
		if err := memLedger.UpsertAccount(ctx, acc); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", acc.ID, err)
		}
	}

	srv := NewServer(
		"127.0.0.1:0",
		"0.1.0-test",
		WithQuoteService(QuoteServiceFunc(memLedger.Snapshot)),
		WithClock(func() time.Time { return now }),
	)

	t.Run("smart_burn_ranks_daily_then_urgent_monthly_then_calm_monthly_then_payg", func(t *testing.T) {
		body := `{"kind":"image","model":"seedream-3.0","prompt":"cyberpunk alley"}`
		req := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		var out QuoteResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal quote response: %v", err)
		}
		if out.RouteMode != domain.RouteSmartBurn || len(out.Candidates) != 4 {
			t.Fatalf("unexpected quote response: %+v", out)
		}

		wantOrder := []string{"acc-daily", "acc-sub-urgent", "acc-sub-calm", "acc-payg"}
		wantBuckets := []domain.BucketKind{domain.BucketDailyFree, domain.BucketMonthlySub, domain.BucketMonthlySub, domain.BucketPaygCash}
		for i, cand := range out.Candidates {
			if cand.AccountID != wantOrder[i] || cand.BucketKind != wantBuckets[i] {
				t.Fatalf("index %d: expected (%s, %s), got %+v", i, wantOrder[i], wantBuckets[i], cand)
			}
			if cand.Provider == "" || cand.Reason == "" || cand.Score <= 0 {
				t.Fatalf("index %d missing required candidate fields: %+v", i, cand)
			}
			if i > 0 && out.Candidates[i-1].Score < cand.Score {
				t.Fatalf("candidates not sorted descending by score: %+v", out.Candidates)
			}
		}
	})

	t.Run("smart_value_with_allow_relax_ranks_relax_bucket_first", func(t *testing.T) {
		body := `{"kind":"image","model":"seedream-3.0","prompt":"background render","route_mode":"smart_value","allow_relax":true}`
		req := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		var out QuoteResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal quote response: %v", err)
		}
		if !out.AllowRelax || len(out.Candidates) == 0 {
			t.Fatalf("unexpected quote response: %+v", out)
		}
		top := out.Candidates[0]
		if top.AccountID != "acc-sub-calm" || top.BucketKind != domain.BucketRelaxFree || !top.UseRelax {
			t.Fatalf("expected relax_free candidate at top, got %+v", top)
		}
	})

	t.Run("quote_is_pure_dry_run_without_mutating_ledger", func(t *testing.T) {
		snap, err := memLedger.Snapshot(ctx)
		if err != nil {
			t.Fatalf("Snapshot: %v", err)
		}
		for _, acc := range snap {
			if acc.ActiveSlots != 0 {
				t.Fatalf("expected dry-run quote to leave active_slots=0 on %s, got %d", acc.ID, acc.ActiveSlots)
			}
		}
	})
}

func TestQuoteNoEligibleAccountsReturns422AndValidationErrors(t *testing.T) {
	now := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)
	cooldownUntil := now.Add(10 * time.Minute)

	accounts := []domain.AccountState{
		{
			ID:       "acc-disabled",
			Provider: "dreamina",
			Enabled:  false,
		},
		{
			ID:             "acc-full",
			Provider:       "libtv",
			Enabled:        true,
			ActiveSlots:    2,
			MaxConcurrency: 2,
		},
		{
			ID:       "acc-cooldown",
			Provider: "kling",
			Enabled:  true,
			Health:   domain.HealthSnapshot{CooldownUntil: &cooldownUntil},
		},
		{
			ID:       "acc-wrong-model",
			Provider: "libtv",
			Enabled:  true,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaImage},
				Models:     []string{"other-model"},
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketDailyFree, Remaining: 10, KnownExact: true}},
		},
		{
			ID:       "acc-empty-quota",
			Provider: "payg",
			Enabled:  true,
			Capabilities: domain.CapabilitySet{
				MediaKinds: []domain.MediaKind{domain.MediaVideo},
				Models:     []string{"kling-2.0"},
			},
			Buckets: []domain.CreditBucket{{Kind: domain.BucketPaygCash, Remaining: 0, KnownExact: true}},
		},
		{
			ID:       "acc-relax-only",
			Provider: "vidu",
			Enabled:  true,
			Capabilities: domain.CapabilitySet{
				MediaKinds:    []domain.MediaKind{domain.MediaVideo},
				Models:        []string{"kling-2.0"},
				SupportsRelax: true,
			},
			Buckets: []domain.CreditBucket{
				{Kind: domain.BucketDailyFree, Remaining: 0, KnownExact: true},
				{Kind: domain.BucketRelaxFree},
			},
		},
	}

	srv := NewServer(
		"127.0.0.1:0",
		"0.1.0-test",
		WithQuoteService(QuoteServiceFunc(func(context.Context) ([]domain.AccountState, error) {
			return accounts, nil
		})),
		WithClock(func() time.Time { return now }),
	)

	req := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"video","model":"kling-2.0","prompt":"ocean storm","duration_sec":5}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 Unprocessable Entity, got %d: %s", rec.Code, rec.Body.String())
	}
	var out QuoteUnprocessableResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("unmarshal 422 response: %v", err)
	}
	if out.Error != "no_eligible_account" || len(out.Rejections) != len(accounts) {
		t.Fatalf("unexpected 422 payload: %+v", out)
	}

	wantReasons := map[string]string{
		"acc-disabled":    "account_disabled",
		"acc-full":        "concurrency_exhausted",
		"acc-cooldown":    "account_in_cooldown",
		"acc-wrong-model": "unsupported_media_kind",
		"acc-empty-quota": "insufficient_quota",
		"acc-relax-only":  "relax_not_allowed",
	}
	for _, rej := range out.Rejections {
		if wantReasons[rej.AccountID] != rej.Reason {
			t.Fatalf("account %s: expected reason %q, got %+v", rej.AccountID, wantReasons[rej.AccountID], rej)
		}
	}

	badQuotePayloads := []string{
		`{"kind":"unknown","model":"m","prompt":"p"}`,
		`{"kind":"audio","model":"kling-audio-v1_0","prompt":"rain","extra":{"mode":"invalid"}}`,
		`{"kind":"image","model":"","prompt":"p"}`,
		`{"kind":"image","model":"m","prompt":"  "}`,
		`{"kind":"video","model":"m","prompt":"p","duration_sec":-1}`,
		`{"kind":"image","model":"m","prompt":"p","route_mode":"bogus"}`,
		`{"kind":"image","model":"m","prompt":"p","unknown":1}`,
	}
	for _, payload := range badQuotePayloads {
		badRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(payload)))
		if badRec.Code != http.StatusBadRequest {
			t.Fatalf("payload %s: expected 400, got %d (%s)", payload, badRec.Code, badRec.Body.String())
		}
	}

	errSrv := NewServer("127.0.0.1:0", "0.1.0-test", WithQuoteService(QuoteServiceFunc(func(context.Context) ([]domain.AccountState, error) {
		return nil, errors.New("ledger auth failed with sk-secretkey1234567890")
	})))
	errRec := httptest.NewRecorder()
	errSrv.Handler().ServeHTTP(errRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"m","prompt":"p"}`)))
	if errRec.Code != http.StatusInternalServerError || strings.Contains(errRec.Body.String(), "secretkey1234567890") {
		t.Fatalf("expected sanitized 500 response, got %d: %s", errRec.Code, errRec.Body.String())
	}
}

func TestConcurrentAssetsAndQuoteEndpoints(t *testing.T) {
	store, err := staging.NewFileAssetStore(filepath.Join(t.TempDir(), "concurrent"))
	if err != nil {
		t.Fatalf("NewFileAssetStore: %v", err)
	}
	memLedger := ledger.NewMemoryLedger()
	if err := memLedger.UpsertAccount(context.Background(), domain.AccountState{
		ID:             "acc-1",
		Provider:       "libtv",
		Channel:        domain.ChannelOfficialMCP,
		Enabled:        true,
		MaxConcurrency: 4,
		Capabilities: domain.CapabilitySet{
			MediaKinds: []domain.MediaKind{domain.MediaImage},
			Models:     []string{"seedream-3.0"},
		},
		Buckets: []domain.CreditBucket{{Kind: domain.BucketDailyFree, Remaining: 100, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	srv := NewServer(
		"127.0.0.1:0",
		"0.1.0-test",
		WithAssetStore(store),
		WithQuoteService(QuoteServiceFunc(memLedger.Snapshot)),
	)

	const workers = 24
	var wg sync.WaitGroup
	errCh := make(chan error, workers*2)

	for i := 0; i < workers; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			img := testJPEGBytes(byte(idx % 4))
			var req *http.Request
			if idx%2 == 0 {
				req = newMultipartUploadRequest(t, "file", fmt.Sprintf("img-%d.jpg", idx), "image/jpeg", img)
			} else {
				body := fmt.Sprintf(`{"filename":"img-%d.jpg","content_type":"image/jpeg","data_base64":%q}`, idx, base64.StdEncoding.EncodeToString(img))
				req = httptest.NewRequest(http.MethodPost, "/v1/media/assets", strings.NewReader(body))
				req.Header.Set("Content-Type", "application/json")
			}
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusCreated {
				errCh <- fmt.Errorf("upload worker %d: status %d (%s)", idx, rec.Code, rec.Body.String())
			}
		}(i)

		go func(idx int) {
			defer wg.Done()
			model := "seedream-3.0"
			wantCode := http.StatusOK
			if idx%3 == 0 {
				model = "nonexistent-model"
				wantCode = http.StatusUnprocessableEntity
			}
			body := fmt.Sprintf(`{"kind":"image","model":%q,"prompt":"hello %d"}`, model, idx)
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(body)))
			if rec.Code != wantCode {
				errCh <- fmt.Errorf("quote worker %d: expected %d, got %d (%s)", idx, wantCode, rec.Code, rec.Body.String())
			}
		}(i)
	}

	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatal(err)
	}
}
