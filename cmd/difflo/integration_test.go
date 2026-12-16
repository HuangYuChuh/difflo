package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"path/filepath"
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

type e2eFakeAdapter struct {
	name      string
	prepareFn func(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error)
	submitFn  func(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error)
	pollFn    func(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error)
	reconFn   func(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error)
}

func (a *e2eFakeAdapter) Name() string               { return a.name }
func (a *e2eFakeAdapter) Channel() domain.ChannelKind { return domain.ChannelOfficialAPI }
func (a *e2eFakeAdapter) Capabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		Models:     []string{"flux-pro", "seedance-2"},
	}
}
func (a *e2eFakeAdapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	if a.prepareFn != nil {
		return a.prepareFn(ctx, accountID, spec)
	}
	return adapter.PreparedPayload{Provider: a.name, AccountID: accountID}, nil
}
func (a *e2eFakeAdapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if a.submitFn != nil {
		return a.submitFn(ctx, prepared)
	}
	return adapter.UpstreamReceipt{
		Provider:      prepared.Provider,
		AccountID:     prepared.AccountID,
		UpstreamJobID: "up-" + prepared.AccountID,
	}, nil
}
func (a *e2eFakeAdapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if a.pollFn != nil {
		return a.pollFn(ctx, receipt)
	}
	return adapter.UpstreamStatus{
		Phase:      domain.PhaseSucceeded,
		Progress:   100,
		MediaURLs:  []string{"https://cdn.example.com/e2e.png"},
		CreditCost: 2.5,
	}, nil
}
func (a *e2eFakeAdapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if a.reconFn != nil {
		return a.reconFn(ctx, accountID, idempotencyKey)
	}
	return adapter.UpstreamStatus{
		Phase:      domain.PhaseSucceeded,
		Progress:   100,
		MediaURLs:  []string{"https://cdn.example.com/reconciled.png"},
		CreditCost: 2.5,
	}, nil
}
func (a *e2eFakeAdapter) Quota(context.Context, string) (adapter.QuotaSnapshot, error) {
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
}

func makeAccount(id, provider string, priority int, remaining float64) domain.AccountState {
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
			Models:     []string{"flux-pro", "seedance-2"},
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

const inProcessBaseURL = "http://difflo.inprocess"

type inProcessRoundTripper struct {
	handler http.Handler
}

type pipeResponseWriter struct {
	mu           sync.Mutex
	header       http.Header
	frozenHeader http.Header
	code         int
	wroteHeader  bool
	pw           *io.PipeWriter
	ready        chan struct{}
	readyOnce    sync.Once
}

func (w *pipeResponseWriter) Header() http.Header {
	return w.header
}

func (w *pipeResponseWriter) markHeaderReady() {
	w.readyOnce.Do(func() {
		w.mu.Lock()
		w.wroteHeader = true
		w.frozenHeader = w.header.Clone()
		w.mu.Unlock()
		close(w.ready)
	})
}

func (w *pipeResponseWriter) WriteHeader(statusCode int) {
	w.mu.Lock()
	if !w.wroteHeader {
		w.code = statusCode
	}
	w.mu.Unlock()
	w.markHeaderReady()
}

func (w *pipeResponseWriter) Write(p []byte) (int, error) {
	w.markHeaderReady()
	return w.pw.Write(p)
}

func (w *pipeResponseWriter) Flush() {
	w.markHeaderReady()
}

func (w *pipeResponseWriter) statusAndHeader() (int, http.Header) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.code, w.frozenHeader
}

func (rt *inProcessRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	pr, pw := io.Pipe()
	w := &pipeResponseWriter{
		header: make(http.Header),
		code:   http.StatusOK,
		pw:     pw,
		ready:  make(chan struct{}),
	}

	serverReq := req.Clone(req.Context())
	if serverReq.Body == nil {
		serverReq.Body = http.NoBody
	}
	if serverReq.RequestURI == "" {
		serverReq.RequestURI = serverReq.URL.RequestURI()
	}

	go func() {
		defer func() {
			w.markHeaderReady()
			_ = pw.Close()
		}()
		rt.handler.ServeHTTP(w, serverReq)
	}()

	select {
	case <-w.ready:
		code, hdr := w.statusAndHeader()
		return &http.Response{
			StatusCode: code,
			Status:     http.StatusText(code),
			Proto:      "HTTP/1.1",
			ProtoMajor: 1,
			ProtoMinor: 1,
			Header:     hdr,
			Body:       pr,
			Request:    req,
		}, nil
	case <-req.Context().Done():
		_ = pr.Close()
		return nil, req.Context().Err()
	}
}

func newInProcessClient(handler http.Handler) *http.Client {
	return &http.Client{
		Transport: &inProcessRoundTripper{handler: handler},
	}
}

func TestEndToEndHTTPFailoverSSEAndLedgerSettlement(t *testing.T) {
	mem := ledger.NewMemoryLedger()
	ctx := context.Background()
	if err := mem.UpsertAccount(ctx, makeAccount("acc-a", "mockprov", 1, 20.0)); err != nil {
		t.Fatalf("upsert acc-a: %v", err)
	}
	if err := mem.UpsertAccount(ctx, makeAccount("acc-b", "mockprov", 2, 10.0)); err != nil {
		t.Fatalf("upsert acc-b: %v", err)
	}

	var pollCount atomic.Int32
	fake := &e2eFakeAdapter{
		name: "mockprov",
		prepareFn: func(_ context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			if accountID == "acc-a" {
				return adapter.PreparedPayload{}, errors.New("acc-a temporary prepare failure")
			}
			return adapter.PreparedPayload{Provider: "mockprov", AccountID: accountID}, nil
		},
		pollFn: func(_ context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if pollCount.Add(1) == 1 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 45}, nil
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.example.com/failover-ok.png"},
				CreditCost: 3.5,
			}, nil
		},
	}

	eng := engine.New(mem, map[string]adapter.ProviderAdapter{"mockprov": fake}, engine.Config{
		PollInterval:         5 * time.Millisecond,
		PrepareCooldown:      30 * time.Second,
		DefaultEstimatedCost: 1.0,
	})
	defer func() { _ = eng.Close(context.Background()) }()

	jobSvc := gateway.NewEngineJobService(eng)
	mcpSrv := mcp.NewServer(version, jobSvc)
	gwSrv := gateway.NewServer(
		"127.0.0.1:0",
		version,
		gateway.WithJobService(jobSvc),
		gateway.WithMCPHandler(mcpSrv.StreamableHTTPHandler()),
	)
	client := newInProcessClient(gwSrv.Handler())

	// 1. Submit async job via HTTP REST.
	reqBody := `{"kind":"image","model":"flux-pro","prompt":"cyberpunk cat","route_mode":"order","idempotency_key":"e2e-failover-1"}`
	resp, err := client.Post(inProcessBaseURL+"/v1/media/jobs", "application/json", strings.NewReader(reqBody))
	if err != nil {
		t.Fatalf("POST /v1/media/jobs: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d", resp.StatusCode)
	}
	var created gateway.JobRecord
	if err := json.NewDecoder(resp.Body).Decode(&created); err != nil {
		t.Fatalf("decode created job: %v", err)
	}
	if created.JobID == "" {
		t.Fatalf("expected non-empty job_id")
	}

	// 2. Consume SSE stream until terminal event.
	sseResp, err := client.Get(inProcessBaseURL + "/v1/media/jobs/" + created.JobID + "/events")
	if err != nil {
		t.Fatalf("GET SSE events: %v", err)
	}
	defer sseResp.Body.Close()
	if sseResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 for SSE, got %d", sseResp.StatusCode)
	}

	var phases []domain.JobPhase
	scanner := bufio.NewScanner(sseResp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev gateway.JobEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			t.Fatalf("unmarshal SSE event: %v", err)
		}
		phases = append(phases, ev.Phase)
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan SSE: %v", err)
	}
	if len(phases) == 0 || phases[len(phases)-1] != domain.PhaseSucceeded {
		t.Fatalf("expected SSE to end in succeeded, got phases=%v", phases)
	}

	// 3. Verify GET /v1/media/jobs/{id}.
	getResp, err := client.Get(inProcessBaseURL + "/v1/media/jobs/" + created.JobID)
	if err != nil {
		t.Fatalf("GET job: %v", err)
	}
	defer getResp.Body.Close()
	var finalRec gateway.JobRecord
	if err := json.NewDecoder(getResp.Body).Decode(&finalRec); err != nil {
		t.Fatalf("decode final job: %v", err)
	}
	if finalRec.Phase != domain.PhaseSucceeded || finalRec.AccountID != "acc-b" {
		t.Fatalf("expected succeeded on acc-b, got phase=%s account=%s", finalRec.Phase, finalRec.AccountID)
	}
	if len(finalRec.MediaURLs) != 1 || finalRec.MediaURLs[0] != "https://cdn.example.com/failover-ok.png" {
		t.Fatalf("unexpected media_urls: %v", finalRec.MediaURLs)
	}

	// 4. Verify ledger state: acc-a cooled down & 0 active slots, acc-b deducted exactly 3.5.
	accounts, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger snapshot: %v", err)
	}
	byID := map[string]domain.AccountState{}
	for _, a := range accounts {
		byID[a.ID] = a
	}
	if byID["acc-a"].ActiveSlots != 0 || byID["acc-a"].Health.CooldownUntil == nil {
		t.Fatalf("expected acc-a released and cooled down, got %+v", byID["acc-a"])
	}
	if byID["acc-b"].ActiveSlots != 0 || byID["acc-b"].Buckets[0].Remaining != 6.5 {
		t.Fatalf("expected acc-b active=0 remaining=6.5, got active=%d remaining=%v",
			byID["acc-b"].ActiveSlots, byID["acc-b"].Buckets[0].Remaining)
	}
}

func TestEndToEndOpenAISyncAndCancelReleaseAndSQLiteMCP(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "difflo-e2e.db")
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()

	ctx := context.Background()
	if err := sqlLedger.UpsertAccount(ctx, makeAccount("acc-1", "mockprov", 1, 50.0)); err != nil {
		t.Fatalf("upsert acc-1: %v", err)
	}

	blockPoll := make(chan struct{})
	var blockOnce sync.Once
	var submitCount atomic.Int32
	fake := &e2eFakeAdapter{
		name: "mockprov",
		submitFn: func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			n := submitCount.Add(1)
			return adapter.UpstreamReceipt{
				Provider:      prepared.Provider,
				AccountID:     prepared.AccountID,
				UpstreamJobID: "up-job-" + string(rune('0'+n)),
			}, nil
		},
		pollFn: func(pollCtx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if receipt.UpstreamJobID == "up-job-2" {
				blockOnce.Do(func() { close(blockPoll) })
				<-pollCtx.Done()
				return adapter.UpstreamStatus{}, pollCtx.Err()
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"https://cdn.example.com/" + receipt.UpstreamJobID + ".png"},
				CreditCost: 4.0,
			}, nil
		},
	}

	eng := engine.New(sqlLedger, map[string]adapter.ProviderAdapter{"mockprov": fake}, engine.Config{
		PollInterval:         5 * time.Millisecond,
		DefaultEstimatedCost: 1.0,
	})
	defer func() { _ = eng.Close(context.Background()) }()

	jobSvc := gateway.NewEngineJobService(eng)
	mcpSrv := mcp.NewServer(version, jobSvc)
	gwSrv := gateway.NewServer(
		"127.0.0.1:0",
		version,
		gateway.WithJobService(jobSvc),
		gateway.WithMCPHandler(mcpSrv.StreamableHTTPHandler()),
	)
	client := newInProcessClient(gwSrv.Handler())

	// 1. OpenAI synchronous /v1/images/generations (up-job-1 -> deducts 4.0).
	oaResp, err := client.Post(inProcessBaseURL+"/v1/images/generations", "application/json",
		strings.NewReader(`{"model":"flux-pro","prompt":"minimalist chair"}`))
	if err != nil {
		t.Fatalf("POST /v1/images/generations: %v", err)
	}
	defer oaResp.Body.Close()
	if oaResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from OpenAI endpoint, got %d", oaResp.StatusCode)
	}
	var oaPayload struct {
		Data []struct {
			URL string `json:"url"`
		} `json:"data"`
	}
	if err := json.NewDecoder(oaResp.Body).Decode(&oaPayload); err != nil {
		t.Fatalf("decode OpenAI response: %v", err)
	}
	if len(oaPayload.Data) != 1 || oaPayload.Data[0].URL != "https://cdn.example.com/up-job-1.png" {
		t.Fatalf("unexpected OpenAI data: %+v", oaPayload.Data)
	}

	// 2. Submit second job (up-job-2) that blocks in Poll, then cancel via HTTP and verify slot release.
	cResp, err := client.Post(inProcessBaseURL+"/v1/media/jobs", "application/json",
		strings.NewReader(`{"kind":"image","model":"flux-pro","prompt":"cancel me"}`))
	if err != nil {
		t.Fatalf("POST job 2: %v", err)
	}
	var rec2 gateway.JobRecord
	if err := json.NewDecoder(cResp.Body).Decode(&rec2); err != nil {
		t.Fatalf("decode job 2: %v", err)
	}
	_ = cResp.Body.Close()

	select {
	case <-blockPoll:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for job 2 to enter Poll")
	}

	cancelResp, err := client.Post(inProcessBaseURL+"/v1/media/jobs/"+rec2.JobID+"/cancel", "application/json", nil)
	if err != nil {
		t.Fatalf("POST cancel: %v", err)
	}
	defer cancelResp.Body.Close()
	if cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 on cancel, got %d", cancelResp.StatusCode)
	}
	var canceled gateway.JobRecord
	if err := json.NewDecoder(cancelResp.Body).Decode(&canceled); err != nil {
		t.Fatalf("decode canceled record: %v", err)
	}
	if canceled.Phase != domain.PhaseCanceled {
		t.Fatalf("expected canceled phase, got %s", canceled.Phase)
	}

	// 3. Call MCP Streamable HTTP /mcp generate_image (up-job-3 -> deducts 4.0).
	mcpReqBody := `{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"studio lamp","model":"flux-pro"}}}`
	req, err := http.NewRequest(http.MethodPost, inProcessBaseURL+"/mcp", bytes.NewBufferString(mcpReqBody))
	if err != nil {
		t.Fatalf("new mcp request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	mcpResp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp: %v", err)
	}
	defer mcpResp.Body.Close()
	if mcpResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 from /mcp, got %d", mcpResp.StatusCode)
	}
	var rpcResp struct {
		Result struct {
			IsError bool `json:"isError"`
			Content []struct {
				Text string `json:"text"`
			} `json:"content"`
		} `json:"result"`
	}
	if err := json.NewDecoder(mcpResp.Body).Decode(&rpcResp); err != nil {
		t.Fatalf("decode MCP response: %v", err)
	}
	if rpcResp.Result.IsError || len(rpcResp.Result.Content) == 0 || !strings.Contains(rpcResp.Result.Content[0].Text, "https://cdn.example.com/up-job-3.png") {
		t.Fatalf("unexpected MCP tool result: %+v", rpcResp.Result)
	}

	// 4. Verify SQLite ledger balance: 50.0 - 4.0 (OpenAI) - 0.0 (Canceled) - 4.0 (MCP) = 42.0, active_slots = 0.
	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("sqlite snapshot: %v", err)
	}
	if len(snaps) != 1 || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 42.0 {
		t.Fatalf("expected active=0 remaining=42.0, got %+v", snaps)
	}
}

func TestBuildRuntimeMemoryAndSQLite(t *testing.T) {
	rtMem, err := buildRuntime("")
	if err != nil {
		t.Fatalf("buildRuntime memory: %v", err)
	}
	if err := rtMem.Close(context.Background()); err != nil {
		t.Fatalf("close memory runtime: %v", err)
	}

	dbPath := filepath.Join(t.TempDir(), "runtime.db")
	rtSQL, err := buildRuntime(dbPath)
	if err != nil {
		t.Fatalf("buildRuntime sqlite: %v", err)
	}
	if err := rtSQL.Close(context.Background()); err != nil {
		t.Fatalf("close sqlite runtime: %v", err)
	}
}
