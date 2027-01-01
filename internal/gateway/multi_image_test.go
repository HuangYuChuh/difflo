package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestRESTMediaJobsMultiImageViaNAndExtraImageCount(t *testing.T) {
	t.Parallel()

	t.Run("top_level_n_and_reference_ids_return_multiple_assets", func(t *testing.T) {
		svc := newFakeJobService()
		srv := NewServer("127.0.0.1:0", "0.2.0-test", WithJobService(svc))

		body := `{"idempotency_key":"rest-multi-n","kind":"image","model":"gemini-3.1-flash-image","prompt":"three ceramic cups","n":3,"reference_ids":["ast_111111111111111111111111"]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}
		var created JobRecord
		if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
			t.Fatalf("decode created job: %v", err)
		}

		spec := svc.LastSpec()
		if spec.N != 3 || !slices.Equal(spec.ReferenceIDs, []string{"ast_111111111111111111111111"}) {
			t.Fatalf("unexpected mapped JobSpec: %+v", spec)
		}

		persistedURLs := []string{
			"/v1/media/assets/ast_aaaaaaaaaaaaaaaaaaaaaaaa",
			"/v1/media/assets/ast_bbbbbbbbbbbbbbbbbbbbbbbb",
			"/v1/media/assets/ast_cccccccccccccccccccccccc",
		}
		svc.PushUpdate(created.JobID, domain.PhaseSucceeded, 100, "succeeded", persistedURLs, []MediaAsset{
			{URL: persistedURLs[0], MimeType: "image/png"},
			{URL: persistedURLs[1], MimeType: "image/png"},
			{URL: persistedURLs[2], MimeType: "image/png"},
		}, nil)

		getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
		getRec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(getRec, getReq)
		if getRec.Code != http.StatusOK {
			t.Fatalf("GET job got %d: %s", getRec.Code, getRec.Body.String())
		}
		var fetched JobRecord
		if err := json.Unmarshal(getRec.Body.Bytes(), &fetched); err != nil {
			t.Fatalf("decode fetched job: %v", err)
		}
		if !slices.Equal(fetched.MediaURLs, persistedURLs) || len(fetched.Assets) != 3 {
			t.Fatalf("expected 3 persisted image assets, got urls=%v assets=%+v", fetched.MediaURLs, fetched.Assets)
		}
	})

	t.Run("extra_image_count_propagates_to_spec", func(t *testing.T) {
		svc := newFakeJobService()
		srv := NewServer("127.0.0.1:0", "0.2.0-test", WithJobService(svc))

		body := `{"kind":"image","model":"gemini-3.1-flash-image","prompt":"four posters","extra":{"image_count":"4"}}`
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d: %s", rec.Code, rec.Body.String())
		}
		spec := svc.LastSpec()
		if spec.Extra["image_count"] != "4" {
			t.Fatalf("expected extra.image_count=4, got %+v", spec.Extra)
		}
	})

	t.Run("non_positive_n_rejected_with_400", func(t *testing.T) {
		svc := newFakeJobService()
		srv := NewServer("127.0.0.1:0", "0.2.0-test", WithJobService(svc))

		for _, bad := range []string{
			`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"p","n":0}`,
			`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"p","n":-2}`,
		} {
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(bad))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("payload %s: expected 400, got %d (%s)", bad, rec.Code, rec.Body.String())
			}
		}
	})
}

func TestOpenAIImagesGenerationsMultiImageAndInvalidParameterMapping(t *testing.T) {
	t.Parallel()

	t.Run("n_greater_than_1_returns_multiple_data_entries", func(t *testing.T) {
		persistedURLs := []string{
			"/v1/media/assets/ast_101010101010101010101010",
			"/v1/media/assets/ast_202020202020202020202020",
			"/v1/media/assets/ast_303030303030303030303030",
		}
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			f.PushUpdate(rec.JobID, domain.PhaseSucceeded, 100, "succeeded", persistedURLs, nil, nil)
		}

		srv := NewServer("127.0.0.1:0", "0.2.0-test", WithJobService(svc))
		body := `{"model":"gemini-3.1-flash-image","prompt":"three sketches","n":3,"reference_ids":["ast_999999999999999999999999"]}`
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		spec := svc.LastSpec()
		if spec.N != 3 || spec.Extra != nil || !slices.Equal(spec.ReferenceIDs, []string{"ast_999999999999999999999999"}) {
			t.Fatalf("unexpected mapped JobSpec: %+v", spec)
		}

		var out openAIImageResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("decode openai response: %v", err)
		}
		if len(out.Data) != 3 {
			t.Fatalf("expected 3 image data entries, got %+v", out.Data)
		}
		for idx, wantURL := range persistedURLs {
			if out.Data[idx].URL != wantURL {
				t.Fatalf("data[%d].url = %q, want %q", idx, out.Data[idx].URL, wantURL)
			}
		}
	})

	t.Run("prepare_invalid_parameter_maps_to_400_invalid_request_error", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			f.PushUpdate(rec.JobID, domain.PhaseFailed, 0, "failed", nil, nil, &JobError{
				Code:      "invalid_parameter",
				Message:   "flow: invalid parameter: image count must be between 1 and 4, got 5",
				Retryable: false,
			})
		}

		srv := NewServer("127.0.0.1:0", "0.2.0-test", WithJobService(svc))
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"model":"gemini-3.1-flash-image","prompt":"five images","n":5}`))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d: %s", rec.Code, rec.Body.String())
		}
		var errResp openAIErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("decode error: %v", err)
		}
		if errResp.Error.Type != "invalid_request_error" || errResp.Error.Code != "invalid_parameter" {
			t.Fatalf("unexpected openai error payload: %+v", errResp)
		}
	})
}

func TestQuoteDistinguishesImageAndVideoMaxReferences(t *testing.T) {
	t.Parallel()

	quotes := QuoteServiceFunc(func(context.Context) ([]domain.AccountState, error) {
		return []domain.AccountState{
			{
				ID:       "flow-1",
				Provider: "flow",
				Tier:     domain.FlowTierUltra,
				Enabled:  true,
				Capabilities: domain.CapabilitySet{
					MediaKinds:         []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
					Models:             []string{"gemini-3.1-flash-image", "veo-3.1-lite"},
					MaxReferences:      14,
					MaxImageReferences: 14,
					MaxVideoReferences: 3,
				},
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
				},
			},
		}, nil
	})
	srv := NewServer("127.0.0.1:0", "0.2.0-test", WithQuoteService(quotes))

	imgBody := `{"kind":"image","model":"gemini-3.1-flash-image","prompt":"four refs","reference_ids":["a1","a2","a3","a4"]}`
	imgReq := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(imgBody))
	imgRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(imgRec, imgReq)
	if imgRec.Code != http.StatusOK {
		t.Fatalf("image quote with 4 refs expected 200, got %d: %s", imgRec.Code, imgRec.Body.String())
	}

	vidBody := `{"kind":"video","model":"veo-3.1-lite","prompt":"four refs","reference_ids":["a1","a2","a3","a4"]}`
	vidReq := httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(vidBody))
	vidRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(vidRec, vidReq)
	if vidRec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("video quote with 4 refs expected 422, got %d: %s", vidRec.Code, vidRec.Body.String())
	}
	var unproc QuoteUnprocessableResponse
	if err := json.Unmarshal(vidRec.Body.Bytes(), &unproc); err != nil {
		t.Fatalf("decode 422 quote: %v", err)
	}
	if len(unproc.Rejections) != 1 || unproc.Rejections[0].Reason != "too_many_references" {
		t.Fatalf("expected too_many_references rejection, got %+v", unproc.Rejections)
	}
}
