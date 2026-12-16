package app

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
)

type controllableAdapter struct {
	name      string
	models    []string
	prepareFn func(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error)
	submitFn  func(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error)
	pollFn    func(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error)
	reconFn   func(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error)
}

func (a *controllableAdapter) Name() string               { return a.name }
func (a *controllableAdapter) Channel() domain.ChannelKind { return domain.ChannelOfficialAPI }
func (a *controllableAdapter) Capabilities() domain.CapabilitySet {
	models := a.models
	if len(models) == 0 {
		models = []string{"flux-pro", "seedance-2", "auto"}
	}
	return domain.CapabilitySet{
		MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		Models:     models,
	}
}

func (a *controllableAdapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	if a.prepareFn != nil {
		return a.prepareFn(ctx, accountID, spec)
	}
	return adapter.PreparedPayload{Provider: a.name, AccountID: accountID}, nil
}

func (a *controllableAdapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if a.submitFn != nil {
		return a.submitFn(ctx, prepared)
	}
	return adapter.UpstreamReceipt{
		Provider:      prepared.Provider,
		AccountID:     prepared.AccountID,
		UpstreamJobID: "up-" + prepared.AccountID,
	}, nil
}

func (a *controllableAdapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if a.pollFn != nil {
		return a.pollFn(ctx, receipt)
	}
	return adapter.UpstreamStatus{
		Phase:      domain.PhaseSucceeded,
		Progress:   100,
		MediaURLs:  []string{"https://cdn.difflo.test/default.png"},
		CreditCost: 2.0,
	}, nil
}

func (a *controllableAdapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if a.reconFn != nil {
		return a.reconFn(ctx, accountID, idempotencyKey)
	}
	return adapter.UpstreamStatus{
		Phase:      domain.PhaseSucceeded,
		Progress:   100,
		MediaURLs:  []string{"https://cdn.difflo.test/reconciled.png"},
		CreditCost: 2.0,
	}, nil
}

func (a *controllableAdapter) Quota(context.Context, string) (adapter.QuotaSnapshot, error) {
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
}

func testAccount(id, provider string, priority int, remaining float64) domain.AccountState {
	resetAt := time.Now().Add(4 * time.Hour)
	return domain.AccountState{
		ID:             id,
		Provider:       provider,
		Alias:          id,
		Channel:        domain.ChannelOfficialAPI,
		Enabled:        true,
		Priority:       priority,
		MaxConcurrency: 2,
		Capabilities: domain.CapabilitySet{
			MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
			Models:     []string{"flux-pro", "seedance-2", "auto"},
		},
		Buckets: []domain.CreditBucket{
			{
				Kind:       domain.BucketDailyFree,
				Remaining:  remaining,
				KnownExact: true,
				ResetsAt:   &resetAt,
			},
		},
		Health: domain.HealthSnapshot{
			SuccessRate: 0.99,
			EWMALatency: 2 * time.Second,
		},
	}
}

type pipeResponseRecorder struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCh    chan int
	wroteHeader chan struct{}
}

func newPipeResponseRecorder() (*pipeResponseRecorder, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &pipeResponseRecorder{
		header:      make(http.Header),
		pw:          pw,
		statusCh:    make(chan int, 1),
		wroteHeader: make(chan struct{}),
	}, pr
}

func (r *pipeResponseRecorder) Header() http.Header { return r.header }

func (r *pipeResponseRecorder) WriteHeader(code int) {
	select {
	case <-r.wroteHeader:
	default:
		r.statusCh <- code
		close(r.wroteHeader)
	}
}

func (r *pipeResponseRecorder) Write(p []byte) (int, error) {
	r.WriteHeader(http.StatusOK)
	return r.pw.Write(p)
}

func (r *pipeResponseRecorder) Flush() {
	r.WriteHeader(http.StatusOK)
}

func TestE2ERESTSSEAndLedgerSettlement(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-rest-1", "mockprov", 1, 20.0)); err != nil {
		t.Fatalf("upsert account: %v", err)
	}

	allowTerminalPoll := make(chan struct{})
	var pollCalls atomic.Int32
	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if pollCalls.Add(1) == 1 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 45}, nil
			}
			select {
			case <-allowTerminalPoll:
			case <-pollCtx.Done():
				return adapter.UpstreamStatus{}, pollCtx.Err()
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.difflo.test/rest-sse.png"},
				CreditCost: 3.5,
			}, nil
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		Ledger:   mem,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	handler := rt.Gateway.Handler()

	createReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs",
		strings.NewReader(`{"kind":"image","model":"flux-pro","prompt":"neon alley","resolution":"1024x1024","idempotency_key":"idem-rest-1"}`))
	createReq.Header.Set("Content-Type", "application/json")
	createRec := httptest.NewRecorder()
	handler.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", createRec.Code, createRec.Body.String())
	}
	var created gateway.JobRecord
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil || created.JobID == "" {
		t.Fatalf("decode created job: err=%v rec=%+v", err, created)
	}

	sseWriter, sseReader := newPipeResponseRecorder()
	defer func() { _ = sseReader.Close() }()
	sseReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID+"/events", nil)
	go func() {
		defer func() { _ = sseWriter.pw.Close() }()
		handler.ServeHTTP(sseWriter, sseReq)
	}()
	if status := <-sseWriter.statusCh; status != http.StatusOK {
		t.Fatalf("expected 200 OK on SSE stream, got %d", status)
	}

	var (
		events       []gateway.JobEvent
		releasedOnce sync.Once
	)
	scanner := bufio.NewScanner(sseReader)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev gateway.JobEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("unmarshal SSE event: %v", err)
		}
		events = append(events, ev)
		if ev.Phase == domain.PhaseRunning && ev.Progress == 45 {
			releasedOnce.Do(func() { close(allowTerminalPoll) })
		}
	}
	releasedOnce.Do(func() { close(allowTerminalPoll) })
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan SSE events: %v", err)
	}

	var sawRunning bool
	var prevSeq int64
	for _, ev := range events {
		if ev.Sequence <= prevSeq || ev.Timestamp.IsZero() {
			t.Fatalf("invalid SSE sequence/timestamp: prev=%d ev=%+v", prevSeq, ev)
		}
		prevSeq = ev.Sequence
		if ev.Phase == domain.PhaseRunning && ev.Progress == 45 {
			sawRunning = true
		}
	}
	if !sawRunning {
		t.Fatalf("expected running(45) progress event, got %+v", events)
	}
	lastEv := events[len(events)-1]
	if lastEv.Phase != domain.PhaseSucceeded || lastEv.Progress != 100 || len(lastEv.MediaURLs) != 1 || lastEv.MediaURLs[0] != "https://cdn.difflo.test/rest-sse.png" {
		t.Fatalf("unexpected terminal SSE event: %+v", lastEv)
	}

	getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
	getRec := httptest.NewRecorder()
	handler.ServeHTTP(getRec, getReq)
	if getRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on GET job, got %d", getRec.Code)
	}

	var finalJob gateway.JobRecord
	if err := json.Unmarshal(getRec.Body.Bytes(), &finalJob); err != nil {
		t.Fatalf("decode final job: %v", err)
	}
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.Provider != "mockprov" || finalJob.AccountID != "acc-rest-1" {
		t.Fatalf("unexpected final job record: %+v", finalJob)
	}
	if len(finalJob.MediaURLs) != 1 || finalJob.MediaURLs[0] != "https://cdn.difflo.test/rest-sse.png" {
		t.Fatalf("unexpected media_urls: %+v", finalJob.MediaURLs)
	}
	if len(finalJob.Assets) != 1 || finalJob.Assets[0].MimeType != "image/png" || finalJob.Assets[0].Width != 1024 || finalJob.Assets[0].Height != 1024 {
		t.Fatalf("unexpected mapped assets: %+v", finalJob.Assets)
	}
	if finalJob.CreatedAt.IsZero() || finalJob.UpdatedAt.IsZero() || finalJob.Message == "" {
		t.Fatalf("expected populated timestamps and message, got %+v", finalJob)
	}

	snaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger snapshot: %v", err)
	}
	if len(snaps) != 1 || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 16.5 || snaps[0].Buckets[0].DailyUsed != 1 {
		t.Fatalf("expected active_slots=0 remaining=16.5 daily_used=1, got %+v", snaps)
	}
}

func TestE2EOpenAIImagesGenerationsSync(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-oa-primary", "mockprov", 1, 15.0)); err != nil {
		t.Fatalf("upsert primary: %v", err)
	}
	if err := mem.UpsertAccount(ctx, testAccount("acc-oa-backup", "mockprov", 2, 12.0)); err != nil {
		t.Fatalf("upsert backup: %v", err)
	}

	var observedSpec domain.JobSpec
	var specMu sync.Mutex
	fake := &controllableAdapter{
		name: "mockprov",
		prepareFn: func(_ context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
			if accountID == "acc-oa-primary" {
				return adapter.PreparedPayload{}, errors.New("upstream sandbox temporary prepare failure")
			}
			specMu.Lock()
			observedSpec = spec
			specMu.Unlock()
			return adapter.PreparedPayload{Provider: "mockprov", AccountID: accountID}, nil
		},
		pollFn: func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.difflo.test/openai-lamp.png"},
				CreditCost: 2.0,
			}, nil
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		Ledger:   mem,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			PrepareCooldown:      30 * time.Second,
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	req := httptest.NewRequest(http.MethodPost, "/v1/images/generations",
		strings.NewReader(`{"model":"flux-pro","prompt":"minimalist desk lamp","size":"1792x1024","route_mode":"order"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK from OpenAI endpoint, got %d: %s", rec.Code, rec.Body.String())
	}

	var oaResp struct {
		Created int64 `json:"created"`
		Data    []struct {
			URL           string `json:"url"`
			RevisedPrompt string `json:"revised_prompt"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &oaResp); err != nil {
		t.Fatalf("decode OpenAI response: %v", err)
	}
	if oaResp.Created <= 0 || len(oaResp.Data) != 1 || oaResp.Data[0].URL != "https://cdn.difflo.test/openai-lamp.png" || oaResp.Data[0].RevisedPrompt != "minimalist desk lamp" {
		t.Fatalf("unexpected OpenAI response: %+v", oaResp)
	}

	specMu.Lock()
	gotSpec := observedSpec
	specMu.Unlock()
	if gotSpec.AspectRatio != "16:9" || gotSpec.Resolution != "1792x1024" {
		t.Fatalf("expected parsed size 16:9 / 1792x1024, got aspect=%q resolution=%q", gotSpec.AspectRatio, gotSpec.Resolution)
	}

	snaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	byID := make(map[string]domain.AccountState, len(snaps))
	for _, s := range snaps {
		byID[s.ID] = s
	}
	if byID["acc-oa-primary"].ActiveSlots != 0 || byID["acc-oa-primary"].Buckets[0].Remaining != 15.0 || byID["acc-oa-primary"].Health.CooldownUntil == nil {
		t.Fatalf("expected primary released without deduction and cooled down, got %+v", byID["acc-oa-primary"])
	}
	if byID["acc-oa-backup"].ActiveSlots != 0 || byID["acc-oa-backup"].Buckets[0].Remaining != 10.0 {
		t.Fatalf("expected backup settled to 10.0 with 0 active slots, got %+v", byID["acc-oa-backup"])
	}
}

func TestE2ECancelJobAndLedgerRelease(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-cancel-1", "mockprov", 1, 30.0)); err != nil {
		t.Fatalf("upsert account: %v", err)
	}

	enteredPoll := make(chan struct{})
	var enteredOnce sync.Once
	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			enteredOnce.Do(func() { close(enteredPoll) })
			<-pollCtx.Done()
			return adapter.UpstreamStatus{}, pollCtx.Err()
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		Ledger:   mem,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         5 * time.Millisecond,
			DefaultEstimatedCost: 5.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	handler := rt.Gateway.Handler()

	createReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs",
		strings.NewReader(`{"kind":"image","model":"flux-pro","prompt":"hold in flight"}`))
	createRec := httptest.NewRecorder()
	handler.ServeHTTP(createRec, createReq)
	if createRec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", createRec.Code)
	}
	var created gateway.JobRecord
	if err := json.Unmarshal(createRec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode created job: %v", err)
	}

	select {
	case <-enteredPoll:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job to enter Poll")
	}

	inFlightSnaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("in-flight snapshot: %v", err)
	}
	if inFlightSnaps[0].ActiveSlots != 1 || inFlightSnaps[0].Buckets[0].Remaining != 25.0 {
		t.Fatalf("expected active_slots=1 and pre-deducted remaining=25.0, got %+v", inFlightSnaps[0])
	}

	cancelReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs/"+created.JobID+"/cancel", nil)
	cancelRec := httptest.NewRecorder()
	handler.ServeHTTP(cancelRec, cancelReq)
	if cancelRec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK on cancel, got %d: %s", cancelRec.Code, cancelRec.Body.String())
	}

	var canceled gateway.JobRecord
	if err := json.Unmarshal(cancelRec.Body.Bytes(), &canceled); err != nil {
		t.Fatalf("decode canceled job: %v", err)
	}
	if canceled.Phase != domain.PhaseCanceled || canceled.Error == nil || canceled.Error.Code != "job_canceled" {
		t.Fatalf("expected canceled job with job_canceled error, got %+v", canceled)
	}

	repeatCancelReq := httptest.NewRequest(http.MethodPost, "/v1/media/jobs/"+created.JobID+"/cancel", nil)
	repeatCancelRec := httptest.NewRecorder()
	handler.ServeHTTP(repeatCancelRec, repeatCancelReq)
	if repeatCancelRec.Code != http.StatusConflict {
		t.Fatalf("expected 409 Conflict when canceling terminal job, got %d", repeatCancelRec.Code)
	}

	afterSnaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("after-cancel snapshot: %v", err)
	}
	if afterSnaps[0].ActiveSlots != 0 || afterSnaps[0].Buckets[0].Remaining != 30.0 || afterSnaps[0].Buckets[0].DailyUsed != 0 {
		t.Fatalf("expected active_slots=0 remaining=30.0 daily_used=0 after cancel release, got %+v", afterSnaps[0])
	}
}

func TestE2EMCPStreamableHTTPGenerateImage(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-mcp-http", "mockprov", 1, 25.0)); err != nil {
		t.Fatalf("upsert account: %v", err)
	}

	var pollStep atomic.Int32
	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if pollStep.Add(1) == 1 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 60}, nil
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.difflo.test/mcp-stream.png"},
				CreditCost: 2.5,
			}, nil
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		Ledger:   mem,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	sr, pr := newPipeResponseRecorder()
	defer func() { _ = pr.Close() }()

	rpcBody := `{"jsonrpc":"2.0","id":42,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"glass sculpture","model":"flux-pro"},"_meta":{"progressToken":"tok-mcp-42"}}}`
	req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(rpcBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	go func() {
		defer func() { _ = sr.pw.Close() }()
		rt.Gateway.Handler().ServeHTTP(sr, req)
	}()

	if status := <-sr.statusCh; status != http.StatusOK {
		t.Fatalf("expected 200 OK from /mcp SSE, got %d", status)
	}
	if ct := sr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected Content-Type text/event-stream, got %q", ct)
	}

	var payloads []string
	scanner := bufio.NewScanner(pr)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			payloads = append(payloads, strings.TrimPrefix(line, "data: "))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("read /mcp SSE stream: %v", err)
	}
	if len(payloads) < 2 {
		t.Fatalf("expected progress notifications plus final response, got %d payload(s)", len(payloads))
	}

	var progressValues []int
	for _, raw := range payloads[:len(payloads)-1] {
		var notif struct {
			Method string             `json:"method"`
			Params mcp.ProgressParams `json:"params"`
		}
		if err := json.Unmarshal([]byte(raw), &notif); err != nil {
			t.Fatalf("unmarshal progress notification: %v", err)
		}
		if notif.Method != "notifications/progress" || notif.Params.ProgressToken != "tok-mcp-42" || notif.Params.Total != 100 {
			t.Fatalf("unexpected progress notification: %+v", notif)
		}
		progressValues = append(progressValues, notif.Params.Progress)
	}
	if !slices.Contains(progressValues, 60) || progressValues[len(progressValues)-1] != 100 {
		t.Fatalf("expected progress notifications to include 60 and end at 100, got %v", progressValues)
	}

	var finalResp struct {
		ID     int `json:"id"`
		Result struct {
			StructuredContent mcp.GenerateImageOutput `json:"structuredContent"`
			IsError           bool                    `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(payloads[len(payloads)-1]), &finalResp); err != nil {
		t.Fatalf("unmarshal final MCP response: %v", err)
	}
	if finalResp.ID != 42 || finalResp.Result.IsError || finalResp.Result.StructuredContent.Phase != domain.PhaseSucceeded || len(finalResp.Result.StructuredContent.MediaURLs) != 1 || finalResp.Result.StructuredContent.MediaURLs[0] != "https://cdn.difflo.test/mcp-stream.png" {
		t.Fatalf("unexpected final MCP response: %+v", finalResp)
	}

	snaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger snapshot: %v", err)
	}
	if snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 22.5 {
		t.Fatalf("expected active_slots=0 remaining=22.5, got %+v", snaps[0])
	}
}

func TestE2EMCPStdioSubmitAndGetVideoJob(t *testing.T) {
	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-mcp-video", "mockprov", 1, 40.0)); err != nil {
		t.Fatalf("upsert account: %v", err)
	}

	enteredPoll := make(chan struct{})
	releasePoll := make(chan struct{})
	var enteredOnce sync.Once
	var pollStep atomic.Int32

	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if pollStep.Add(1) == 1 {
				enteredOnce.Do(func() { close(enteredPoll) })
				select {
				case <-releasePoll:
				case <-pollCtx.Done():
					return adapter.UpstreamStatus{}, pollCtx.Err()
				}
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 50}, nil
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.difflo.test/ocean-waves.mp4"},
				CreditCost: 6.0,
			}, nil
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		Ledger:   mem,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			DefaultEstimatedCost: 2.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	clientIn, serverIn := io.Pipe()
	serverOut, clientOut := io.Pipe()
	defer func() {
		_ = clientIn.Close()
		_ = clientOut.Close()
	}()

	stdioErrCh := make(chan error, 1)
	go func() {
		defer func() { _ = clientOut.Close() }()
		stdioErrCh <- rt.MCP.ServeStdio(ctx, clientIn, clientOut)
	}()

	reader := bufio.NewReader(serverOut)
	callRPC := func(line string) string {
		t.Helper()
		if _, err := io.WriteString(serverIn, line+"\n"); err != nil {
			t.Fatalf("write stdio line: %v", err)
		}
		resp, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read stdio line: %v", err)
		}
		return strings.TrimSpace(resp)
	}

	submitRaw := callRPC(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"submit_video_job","arguments":{"prompt":"ocean waves at dusk","model":"seedance-2","duration_sec":5,"resolution":"1280x720"}}}`)
	var submitResp struct {
		ID     int `json:"id"`
		Result struct {
			StructuredContent mcp.SubmitVideoOutput `json:"structuredContent"`
			IsError           bool                  `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(submitRaw), &submitResp); err != nil || submitResp.ID != 1 || submitResp.Result.IsError || submitResp.Result.StructuredContent.JobID == "" {
		t.Fatalf("unexpected submit_video_job result: err=%v resp=%+v", err, submitResp)
	}
	jobID := submitResp.Result.StructuredContent.JobID

	select {
	case <-enteredPoll:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for video job to enter Poll")
	}

	subCh, unsub, err := rt.JobService.SubscribeJob(ctx, jobID)
	if err != nil {
		t.Fatalf("SubscribeJob: %v", err)
	}
	defer unsub()

	inFlightRaw := callRPC(`{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"get_media_job","arguments":{"job_id":"` + jobID + `"}}}`)
	var inFlightResp struct {
		Result struct {
			StructuredContent gateway.JobRecord `json:"structuredContent"`
			IsError           bool              `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(inFlightRaw), &inFlightResp); err != nil || inFlightResp.Result.IsError || inFlightResp.Result.StructuredContent.IsTerminal() {
		t.Fatalf("expected non-terminal video job before poll release, err=%v res=%+v", err, inFlightResp.Result)
	}

	close(releasePoll)
	for ev := range subCh {
		if ev.IsTerminal() {
			break
		}
	}

	doneRaw := callRPC(`{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_media_job","arguments":{"job_id":"` + jobID + `"}}}`)
	var doneResp struct {
		Result struct {
			StructuredContent gateway.JobRecord `json:"structuredContent"`
			IsError           bool              `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(doneRaw), &doneResp); err != nil {
		t.Fatalf("unmarshal final get_media_job: %v", err)
	}
	rec := doneResp.Result.StructuredContent
	if doneResp.Result.IsError || rec.Phase != domain.PhaseSucceeded || rec.Progress != 100 || len(rec.MediaURLs) != 1 || rec.MediaURLs[0] != "https://cdn.difflo.test/ocean-waves.mp4" {
		t.Fatalf("expected succeeded video job, got %+v", doneResp.Result)
	}
	if len(rec.Assets) != 1 || rec.Assets[0].MimeType != "video/mp4" || rec.Assets[0].DurationSec != 5 || rec.Assets[0].Width != 1280 || rec.Assets[0].Height != 720 {
		t.Fatalf("unexpected video assets: %+v", rec.Assets)
	}

	_ = serverIn.Close()
	if err := <-stdioErrCh; err != nil {
		t.Fatalf("ServeStdio returned error: %v", err)
	}

	snaps, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger snapshot: %v", err)
	}
	if snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 34.0 {
		t.Fatalf("expected active_slots=0 remaining=34.0, got %+v", snaps[0])
	}
}
