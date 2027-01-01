package gateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestHealthzReturnsOK(t *testing.T) {
	srv := NewServer("127.0.0.1:0", "0.1.0-test")
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()

	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("invalid json response: %v", err)
	}
	if body["status"] != "ok" || body["version"] != "0.1.0-test" {
		t.Fatalf("unexpected healthz payload: %+v", body)
	}
}

func TestWriteJSONHandlesMarshalError(t *testing.T) {
	rec := httptest.NewRecorder()
	writeJSON(rec, http.StatusOK, map[string]any{
		"bad": make(chan int),
	})

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected status 500 on marshal failure, got %d", rec.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("fallback response must be valid json: %v", err)
	}
	if body["error"] != "internal_encode_error" {
		t.Fatalf("unexpected fallback error body: %+v", body)
	}
}

func TestUnconfiguredServiceReturns503(t *testing.T) {
	srv := NewServer("127.0.0.1:0", "0.1.0-test")

	cases := []struct {
		method string
		path   string
		body   string
		openAI bool
	}{
		{http.MethodPost, "/v1/media/jobs", `{"kind":"image","model":"m1","prompt":"hi"}`, false},
		{http.MethodGet, "/v1/media/jobs/job-1", "", false},
		{http.MethodGet, "/v1/media/jobs/job-1/events", "", false},
		{http.MethodPost, "/v1/media/jobs/job-1/cancel", "", false},
		{http.MethodPost, "/v1/images/generations", `{"prompt":"hi"}`, true},
	}

	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s: expected 503, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
		if tc.openAI {
			var resp openAIErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("invalid openai error json: %v", err)
			}
			if resp.Error.Code != "service_unavailable" {
				t.Fatalf("expected code service_unavailable, got %+v", resp)
			}
		} else {
			var resp apiErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("invalid api error json: %v", err)
			}
			if resp.Error != "service_unavailable" {
				t.Fatalf("expected error service_unavailable, got %+v", resp)
			}
		}
	}
}

func TestCreateGetAndCancelJobLifecycle(t *testing.T) {
	svc := newFakeJobService()
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))

	createBody := `{"kind":"video","model":"kling-2.0","prompt":"a lighthouse in a storm","duration_sec":5}`
	createReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(createBody))
	createReq.Header.Set("Idempotency-Key", "idem-video-1")
	createRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(createRec, createReq)

	if createRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", createRec.Code, createRec.Body.String())
	}

	var created JobRecord
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created job: %v", err)
	}
	if created.JobID == "" || created.Provider != "libtv" || created.AccountID != "acc-primary" {
		t.Fatalf("missing routing metadata in 202 response: %+v", created)
	}
	if created.Kind != domain.MediaVideo || created.Model != "kling-2.0" || created.Phase != domain.PhaseQueued {
		t.Fatalf("unexpected job fields: %+v", created)
	}
	if created.CreatedAt.IsZero() {
		t.Fatalf("expected non-zero created_at")
	}

	spec := svc.LastSpec()
	if spec.RouteMode != domain.RouteSmartBurn {
		t.Fatalf("expected default route_mode smart_burn, got %q", spec.RouteMode)
	}
	if spec.IdempotencyKey != "idem-video-1" {
		t.Fatalf("expected header Idempotency-Key fallback, got %q", spec.IdempotencyKey)
	}

	svc.PushUpdate(created.JobID, domain.PhaseRunning, 135, "rendering clip", nil, nil, nil)

	getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
	getRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on GET job, got %d", getRec.Code)
	}
	var fetched JobRecord
	if err := json.Unmarshal(getRec.Body.Bytes(), &fetched); err != nil {
		t.Fatalf("unmarshal fetched job: %v", err)
	}
	if fetched.Progress != 100 || fetched.Phase != domain.PhaseRunning {
		t.Fatalf("expected progress clamped to 100 and running phase, got %+v", fetched)
	}

	cancelReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs/"+created.JobID+"/cancel", nil)
	cancelRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(cancelRec, cancelReq)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on cancel, got %d: %s", cancelRec.Code, cancelRec.Body.String())
	}
	var canceled JobRecord
	if err := json.Unmarshal(cancelRec.Body.Bytes(), &canceled); err != nil {
		t.Fatalf("unmarshal canceled job: %v", err)
	}
	if canceled.Phase != domain.PhaseCanceled || !canceled.IsTerminal() {
		t.Fatalf("expected terminal canceled phase, got %+v", canceled)
	}

	cancelAgainReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs/"+created.JobID+"/cancel", nil)
	cancelAgainRec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(cancelAgainRec, cancelAgainReq)
	if cancelAgainRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when canceling terminal job, got %d", cancelAgainRec.Code)
	}
}

func TestCreateJobValidationAndBodyLimits(t *testing.T) {
	svc := newFakeJobService()
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc), WithMaxBodyBytes(256))

	badPayloads := []struct {
		name       string
		body       string
		wantStatus int
	}{
		{"malformed_json", `{"kind":"image"`, http.StatusBadRequest},
		{"trailing_garbage", `{"kind":"image","model":"m","prompt":"p"}{"extra":1}`, http.StatusBadRequest},
		{"unknown_field", `{"kind":"image","model":"m","prompt":"p","bogus":true}`, http.StatusBadRequest},
		{"invalid_kind", `{"kind":"unknown","model":"m","prompt":"p"}`, http.StatusBadRequest},
		{"audio_with_image", `{"kind":"audio","model":"kling-audio-v1_0","prompt":"rain","reference_ids":["image"]}`, http.StatusBadRequest},
		{"missing_prompt", `{"kind":"image","model":"m","prompt":"   "}`, http.StatusBadRequest},
		{"missing_model", `{"kind":"image","model":"","prompt":"p"}`, http.StatusBadRequest},
		{"negative_duration", `{"kind":"video","model":"m","prompt":"p","duration_sec":-3}`, http.StatusBadRequest},
		{"invalid_route_mode", `{"kind":"image","model":"m","prompt":"p","route_mode":"random"}`, http.StatusBadRequest},
		{"body_too_large", fmt.Sprintf(`{"kind":"image","model":"m","prompt":%q}`, strings.Repeat("a", 400)), http.StatusRequestEntityTooLarge},
	}

	for _, tc := range badPayloads {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("%s: expected %d, got %d (%s)", tc.name, tc.wantStatus, rec.Code, rec.Body.String())
			}
			var errResp apiErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("%s: invalid structured error json: %v", tc.name, err)
			}
			if errResp.Error == "" || errResp.Message == "" {
				t.Fatalf("%s: expected structured error fields, got %+v", tc.name, errResp)
			}
		})
	}
}

func TestNotFoundEndpointsReturn404(t *testing.T) {
	svc := newFakeJobService()
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))

	cases := []struct {
		method string
		path   string
	}{
		{http.MethodGet, "/v1/media/jobs/nonexistent"},
		{http.MethodGet, "/v1/media/jobs/nonexistent/events"},
		{http.MethodPost, "/v1/media/jobs/nonexistent/cancel"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(tc.method, tc.path, nil)
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Fatalf("%s %s: expected 404, got %d (%s)", tc.method, tc.path, rec.Code, rec.Body.String())
		}
	}
}

type pipeResponseWriter struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCh    chan int
	wroteHeader chan struct{}
}

func newPipeResponseWriter() (*pipeResponseWriter, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &pipeResponseWriter{
		header:      make(http.Header),
		pw:          pw,
		statusCh:    make(chan int, 1),
		wroteHeader: make(chan struct{}),
	}, pr
}

func (w *pipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *pipeResponseWriter) WriteHeader(code int) {
	select {
	case <-w.wroteHeader:
	default:
		w.statusCh <- code
		close(w.wroteHeader)
	}
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.WriteHeader(http.StatusOK)
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {
	w.WriteHeader(http.StatusOK)
}

func TestSSEStreamProgressHeartbeatAndTerminalClose(t *testing.T) {
	svc := newFakeJobService()
	srv := NewServer(
		"127.0.0.1:0",
		"0.1.0-test",
		WithJobService(svc),
		WithSSEHeartbeat(15*time.Millisecond),
	)

	rec, err := svc.SubmitJob(context.Background(), domain.JobSpec{
		Kind:      domain.MediaImage,
		Model:     "seedream-3.0",
		Prompt:    "neon skyline",
		RouteMode: domain.RouteSmartBurn,
	})
	if err != nil {
		t.Fatalf("submit job: %v", err)
	}

	pw, pr := newPipeResponseWriter()
	defer func() { _ = pr.Close() }()

	req := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+rec.JobID+"/events", nil)
	go func() {
		defer func() {
			pw.WriteHeader(http.StatusOK)
			_ = pw.pw.Close()
		}()
		srv.Handler().ServeHTTP(pw, req)
	}()

	select {
	case <-svc.subscribedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE subscription")
	}

	var status int
	select {
	case status = <-pw.statusCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE headers")
	}

	if status != http.StatusOK {
		t.Fatalf("expected 200, got %d", status)
	}
	if ct := pw.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}
	if pw.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("expected X-Accel-Buffering: no")
	}

	reader := bufio.NewReader(pr)

	firstLine, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("failed reading heartbeat: %v", err)
	}
	if !strings.HasPrefix(firstLine, ": keepalive") {
		t.Fatalf("expected keepalive comment first, got %q", firstLine)
	}

	go func() {
		svc.PushUpdate(rec.JobID, domain.PhaseRunning, 45, "denoising", nil, nil, nil)
		svc.PushUpdate(
			rec.JobID,
			domain.PhaseSucceeded,
			100,
			"completed",
			[]string{"https://cdn.difflo.local/out/1.png"},
			[]MediaAsset{{URL: "https://cdn.difflo.local/out/1.png", MimeType: "image/png", Width: 1024, Height: 1024}},
			nil,
		)
	}()

	rawBody, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("reading remaining SSE stream: %v", err)
	}
	text := string(rawBody)
	if !strings.Contains(text, "event: job.update\n") {
		t.Fatalf("missing job.update event in SSE output:\n%s", text)
	}
	if !strings.Contains(text, `"progress":45`) || !strings.Contains(text, `"phase":"succeeded"`) {
		t.Fatalf("missing expected event payloads in SSE output:\n%s", text)
	}

	select {
	case <-svc.unsubCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected subscription cleanup on terminal SSE close")
	}
	if count := svc.ActiveSubscriberCount(rec.JobID); count != 0 {
		t.Fatalf("expected 0 active subscribers, got %d", count)
	}
}

func TestSSEAlreadyTerminalJobPushesSingleEventAndCloses(t *testing.T) {
	svc := newFakeJobService()
	rec, _ := svc.SubmitJob(context.Background(), domain.JobSpec{
		Kind:      domain.MediaImage,
		Model:     "seedream-3.0",
		Prompt:    "already done",
		RouteMode: domain.RouteSmartBurn,
	})
	svc.PushUpdate(rec.JobID, domain.PhaseSucceeded, 100, "done", []string{"https://cdn.difflo.local/done.png"}, nil, nil)

	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))
	req := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+rec.JobID+"/events", nil)
	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	out := w.Body.String()
	if strings.Count(out, "event: job.update") != 1 {
		t.Fatalf("expected exactly 1 terminal SSE event, got:\n%s", out)
	}
	if !strings.Contains(out, `"phase":"succeeded"`) {
		t.Fatalf("expected succeeded phase in SSE event:\n%s", out)
	}
}

func TestSSEClientEarlyDisconnectReleasesSubscription(t *testing.T) {
	svc := newFakeJobService()
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc), WithSSEHeartbeat(time.Hour))

	rec, _ := svc.SubmitJob(context.Background(), domain.JobSpec{
		Kind:      domain.MediaVideo,
		Model:     "vidu-2.0",
		Prompt:    "slow ocean waves",
		RouteMode: domain.RouteSmartBurn,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pw, pr := newPipeResponseWriter()
	defer func() { _ = pr.Close() }()

	req := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+rec.JobID+"/events", nil).WithContext(ctx)
	doneCh := make(chan struct{})
	go func() {
		defer close(doneCh)
		defer func() { _ = pw.pw.Close() }()
		srv.Handler().ServeHTTP(pw, req)
	}()

	select {
	case <-svc.subscribedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE subscriber registration")
	}
	<-pw.statusCh
	if svc.ActiveSubscriberCount(rec.JobID) != 1 {
		t.Fatalf("expected 1 active subscriber before cancel")
	}

	cancel()

	select {
	case <-svc.unsubCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for unsubscribe after client disconnect")
	}
	<-doneCh

	if got := svc.ActiveSubscriberCount(rec.JobID); got != 0 {
		t.Fatalf("expected 0 active subscribers after disconnect, got %d", got)
	}
}

func TestOpenAIImagesGenerationsSuccessAndPreCompletedRace(t *testing.T) {
	t.Run("async_progress_then_success", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			go func() {
				<-f.subscribedCh
				f.PushUpdate(rec.JobID, domain.PhaseRunning, 50, "sampling", nil, nil, nil)
				f.PushUpdate(rec.JobID, domain.PhaseSucceeded, 100, "ok", []string{"https://cdn.difflo.local/cat.png"}, nil, nil)
			}()
		}

		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))
		body := `{"prompt":"watercolor cat","size":"1536x1024","quality":"hd","allow_relax":true}`
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(body))
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
		}

		spec := svc.LastSpec()
		if spec.Model != "auto" || spec.Resolution != "1536x1024" || spec.AspectRatio != "3:2" {
			t.Fatalf("unexpected mapped JobSpec: %+v", spec)
		}
		if !spec.AllowRelax || spec.Extra["quality"] != "hd" {
			t.Fatalf("expected allow_relax and quality extra propagated: %+v", spec)
		}

		var out openAIImageResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
			t.Fatalf("unmarshal openai response: %v", err)
		}
		if out.Created <= 0 || len(out.Data) != 1 || out.Data[0].URL != "https://cdn.difflo.local/cat.png" {
			t.Fatalf("unexpected openai payload: %+v", out)
		}
		if out.Data[0].RevisedPrompt != "watercolor cat" {
			t.Fatalf("unexpected revised_prompt: %+v", out.Data[0])
		}
	})

	t.Run("completed_immediately_during_submit_before_subscribe", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			f.PushUpdate(rec.JobID, domain.PhaseSucceeded, 100, "instant", []string{"https://cdn.difflo.local/instant.png"}, nil, nil)
		}

		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc), WithSyncImageTimeout(200*time.Millisecond))
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"fast icon","model":"seedream-fast"}`))
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 on pre-completed job, got %d: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("completed_between_submit_return_and_subscribe_check", func(t *testing.T) {
		baseSvc := newFakeJobService()
		raceSvc := &raceBeforeSubscribeService{fakeJobService: baseSvc}

		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(raceSvc), WithSyncImageTimeout(200*time.Millisecond))
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"race safe"}`))
		rec := httptest.NewRecorder()

		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 when job completes right before SubscribeJob snapshot, got %d: %s", rec.Code, rec.Body.String())
		}
	})
}

type raceBeforeSubscribeService struct {
	*fakeJobService
}

func (r *raceBeforeSubscribeService) SubscribeJob(ctx context.Context, jobID string) (<-chan JobEvent, func(), error) {
	r.PushUpdate(jobID, domain.PhaseSucceeded, 100, "finished in race window", []string{"https://cdn.difflo.local/race.png"}, nil, nil)
	return r.fakeJobService.SubscribeJob(ctx, jobID)
}

func TestOpenAIImagesGenerationsFailureTimeoutAndSecretHygiene(t *testing.T) {
	t.Run("job_failure_redacts_secrets_and_maps_dalle3_size", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			f.PushUpdate(rec.JobID, domain.PhaseFailed, 100, "failed", nil, nil, &JobError{
				Code:      "upstream_auth_failed",
				Message:   `upstream rejected Bearer eyJhbGciOiJIUzI1NiJ9.secret, Basic dXNlcjpwYXNz, api_key=topsecret123, password="quotedPassword99", {"api_key": "jsonSecret77"}, https://api.example/v1?token=queryTok88 and sk-1234567890abcdef`,
				Retryable: false,
			})
		}

		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"mountain","size":"1792x1024"}`))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("expected 502, got %d: %s", rec.Code, rec.Body.String())
		}
		if spec := svc.LastSpec(); spec.AspectRatio != "16:9" || spec.Resolution != "1792x1024" {
			t.Fatalf("expected DALL-E 3 1792x1024 mapped to 16:9, got %+v", spec)
		}
		raw := rec.Body.String()
		for _, leaked := range []string{"eyJhbGciOiJIUzI1NiJ9", "dXNlcjpwYXNz", "topsecret123", "quotedPassword99", "jsonSecret77", "queryTok88", "1234567890abcdef"} {
			if strings.Contains(raw, leaked) {
				t.Fatalf("secret %q leaked in error response: %s", leaked, raw)
			}
		}
		var errResp openAIErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("unmarshal error: %v", err)
		}
		if errResp.Error.Code != "upstream_auth_failed" || errResp.Error.Type != "upstream_error" {
			t.Fatalf("unexpected openai error structure: %+v", errResp)
		}
	})

	t.Run("unhandled_500_hides_raw_upstream_error", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitErr = fmt.Errorf("db dial tcp 10.0.0.8:5432 failed with raw internal stack detail")
		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))

		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(`{"kind":"image","model":"m","prompt":"p"}`))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d", rec.Code)
		}
		if strings.Contains(rec.Body.String(), "10.0.0.8:5432") {
			t.Fatalf("raw internal error leaked to client: %s", rec.Body.String())
		}
	})

	t.Run("succeeded_without_media_fails_loudly", func(t *testing.T) {
		svc := newFakeJobService()
		svc.submitHook = func(f *fakeJobService, rec *JobRecord, _ domain.JobSpec) {
			f.PushUpdate(rec.JobID, domain.PhaseSucceeded, 100, "empty", nil, nil, nil)
		}

		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))
		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"void"}`))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusBadGateway {
			t.Fatalf("expected 502 on empty media URLs, got %d: %s", rec.Code, rec.Body.String())
		}
	})

	t.Run("timeout_returns_504_with_job_id", func(t *testing.T) {
		svc := newFakeJobService()
		srv := NewServer(
			"127.0.0.1:0",
			"0.1.0-test",
			WithJobService(svc),
			WithSyncImageTimeout(25*time.Millisecond),
		)

		req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"prompt":"slow painting"}`))
		rec := httptest.NewRecorder()
		srv.Handler().ServeHTTP(rec, req)

		if rec.Code != http.StatusGatewayTimeout {
			t.Fatalf("expected 504 Gateway Timeout, got %d: %s", rec.Code, rec.Body.String())
		}
		var errResp openAIErrorResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
			t.Fatalf("unmarshal timeout error: %v", err)
		}
		if errResp.JobID == "" || errResp.Error.JobID == "" {
			t.Fatalf("expected job_id attached to 504 response, got %+v", errResp)
		}
		if errResp.Error.Code != "gateway_timeout" {
			t.Fatalf("expected code gateway_timeout, got %+v", errResp)
		}
		if got := svc.ActiveSubscriberCount(errResp.JobID); got != 0 {
			t.Fatalf("expected subscriber cleaned up on timeout, got %d", got)
		}
	})

	t.Run("validation_errors", func(t *testing.T) {
		svc := newFakeJobService()
		srv := NewServer("127.0.0.1:0", "0.1.0-test", WithJobService(svc))

		bad := []string{
			`{"prompt":""}`,
			`{"prompt":"ok","size":"not-a-size"}`,
			`{"prompt":"ok","response_format":"b64_json"}`,
			`{"prompt":"ok","n":0}`,
			`{"prompt":"ok","n":99}`,
			`{"prompt":"ok","route_mode":"invalid"}`,
		}
		for _, payload := range bad {
			req := httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(payload))
			rec := httptest.NewRecorder()
			srv.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("payload %s: expected 400, got %d (%s)", payload, rec.Code, rec.Body.String())
			}
		}
	})
}

func TestWithMCPHandlerMountsRoute(t *testing.T) {
	mcpStub := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusAccepted)
		_, _ = io.WriteString(w, "mcp-ok")
	})
	srv := NewServer("127.0.0.1:0", "0.1.0-test", WithMCPHandler(mcpStub))

	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewBufferString(`{}`))
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted || rec.Body.String() != "mcp-ok" {
		t.Fatalf("expected mounted MCP handler to respond 202 mcp-ok, got %d %q", rec.Code, rec.Body.String())
	}
}
