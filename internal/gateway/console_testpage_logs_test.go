package gateway

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type fakeTestPageSvc struct {
	models FlowTestModelsCatalog
	job    FlowTestJobView
	lastIn FlowTestGenerateInput
	err    error
}

func (f *fakeTestPageSvc) ListTestModels(context.Context) FlowTestModelsCatalog {
	return f.models
}

func (f *fakeTestPageSvc) StartTestGeneration(_ context.Context, in FlowTestGenerateInput) (FlowTestJobView, error) {
	f.lastIn = in
	if f.err != nil {
		return FlowTestJobView{}, f.err
	}
	return f.job, nil
}

func (f *fakeTestPageSvc) GetTestJob(_ context.Context, jobID string) (FlowTestJobView, error) {
	if f.err != nil {
		return FlowTestJobView{}, f.err
	}
	if f.job.JobID != jobID {
		return FlowTestJobView{}, ErrFlowTestJobNotFound
	}
	return f.job, nil
}

func (f *fakeTestPageSvc) ListTestJobs(context.Context) ([]FlowTestJobView, error) {
	if f.err != nil {
		return nil, f.err
	}
	return []FlowTestJobView{f.job}, nil
}

type fakeRequestLogSvc struct {
	logs       []FlowRequestLogView
	total      int
	lastFilter FlowRequestLogFilter
}

func (f *fakeRequestLogSvc) ListRequestLogs(_ context.Context, filter FlowRequestLogFilter) ([]FlowRequestLogView, int, error) {
	f.lastFilter = filter
	return f.logs, f.total, nil
}

func TestConsoleMetaAndRoutesForTestPageAndLogs(t *testing.T) {
	tp := &fakeTestPageSvc{
		models: FlowTestModelsCatalog{
			ImageModels:       []string{"gemini-3.1-flash-image"},
			VideoModels:       []string{"veo-3.1-lite"},
			ImageAspectRatios: []string{"16:9", "1:1"},
			VideoAspectRatios: []string{"16:9", "9:16"},
			ImageResolutions:  []string{"1k", "2k"},
			VideoResolutions:  []string{"720p"},
			VideoDurationsSec: []int{4, 6, 8},
		},
		job: FlowTestJobView{
			JobID:     "ftest_123",
			AccountID: "bob@example.com",
			Kind:      domain.MediaImage,
			Model:     "gemini-3.1-flash-image",
			Prompt:    "sunrise",
			Status:    "queued",
			Progress:  5,
			CreatedAt: time.Now().UTC(),
			UpdatedAt: time.Now().UTC(),
		},
	}
	logsSvc := &fakeRequestLogSvc{
		logs: []FlowRequestLogView{
			{
				ID:         1,
				Model:      "gemini-3.1-flash-image",
				Account:    "bob@example.com",
				Status:     "failed",
				DurationMS: 42,
				Error:      "Cookie: secretCookieValue12345 failed",
				CreatedAt:  time.Now().UTC(),
			},
		},
		total: 1,
	}

	srv := NewServer("127.0.0.1:0", "0.2.0-test",
		WithAPIToken("tok-test-29"),
		WithFlowTestPageService(tp),
		WithFlowRequestLogService(logsSvc),
	)
	h := srv.Handler()

	// Unauthenticated requests are blocked by wrapAuth.
	for _, target := range []string{
		"/console/api/flow/test-models",
		"/console/api/flow/test-jobs",
		"/console/api/flow/request-logs",
		"/console/assets/testpage.js",
		"/console/assets/logs.js",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 without token on %s, got %d", target, rec.Code)
		}
	}

	authHeader := "Bearer tok-test-29"

	// Meta reports playground and logs available.
	metaReq := httptest.NewRequest(http.MethodGet, "/console/api/meta", nil)
	metaReq.Header.Set("Authorization", authHeader)
	metaRec := httptest.NewRecorder()
	h.ServeHTTP(metaRec, metaReq)
	if metaRec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/meta got %d", metaRec.Code)
	}
	var meta struct {
		Sections []consoleNavSection `json:"sections"`
	}
	if err := json.Unmarshal(metaRec.Body.Bytes(), &meta); err != nil {
		t.Fatalf("unmarshal meta: %v", err)
	}
	for _, sec := range meta.Sections {
		if !sec.Available {
			t.Fatalf("expected section %q to be available, got %+v", sec.ID, meta.Sections)
		}
	}

	// Test generation rejects invalid payload cleanly.
	badReq := httptest.NewRequest(http.MethodPost, "/console/api/flow/test-generate", strings.NewReader(`{"account_id":"","kind":"image","model":"m","prompt":"p"}`))
	badReq.Header.Set("Authorization", authHeader)
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on missing account_id, got %d: %s", badRec.Code, badRec.Body.String())
	}

	// Valid test generation returns 202 Accepted.
	genReq := httptest.NewRequest(http.MethodPost, "/console/api/flow/test-generate", strings.NewReader(`{"account_id":"bob@example.com","kind":"image","model":"gemini-3.1-flash-image","prompt":"sunrise","aspect_ratio":"16:9","resolution":"1k"}`))
	genReq.Header.Set("Authorization", authHeader)
	genRec := httptest.NewRecorder()
	h.ServeHTTP(genRec, genReq)
	if genRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 on valid test-generate, got %d: %s", genRec.Code, genRec.Body.String())
	}

	// Logs endpoint passes filters and redacts secrets in Error.
	logReq := httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs?account=bob%40example.com&status=failed&limit=50", nil)
	logReq.Header.Set("Authorization", authHeader)
	logRec := httptest.NewRecorder()
	h.ServeHTTP(logRec, logReq)
	if logRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on request-logs, got %d: %s", logRec.Code, logRec.Body.String())
	}
	if strings.Contains(logRec.Body.String(), "secretCookieValue12345") {
		t.Fatalf("request-logs response leaked Cookie secret: %s", logRec.Body.String())
	}
	if logsSvc.lastFilter.Account != "bob@example.com" || logsSvc.lastFilter.Status != "failed" || logsSvc.lastFilter.Limit != 50 {
		t.Fatalf("unexpected filter passed to service: %+v", logsSvc.lastFilter)
	}
}
