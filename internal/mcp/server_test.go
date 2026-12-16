package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type memSubscriber struct {
	id    int64
	jobID string
	ch    chan gateway.JobEvent
}

type memJobService struct {
	mu           sync.Mutex
	seq          int64
	subSeq       int64
	jobs         map[string]*gateway.JobRecord
	eventSeq     map[string]int64
	subs         map[int64]*memSubscriber
	subscribedCh chan string
	unsubCh      chan string
	onSubmit     func(svc *memJobService, rec *gateway.JobRecord, spec domain.JobSpec)
}

func newMemJobService() *memJobService {
	return &memJobService{
		jobs:         make(map[string]*gateway.JobRecord),
		eventSeq:     make(map[string]int64),
		subs:         make(map[int64]*memSubscriber),
		subscribedCh: make(chan string, 32),
		unsubCh:      make(chan string, 32),
	}
}

func (m *memJobService) SubmitJob(_ context.Context, spec domain.JobSpec) (*gateway.JobRecord, error) {
	m.mu.Lock()
	m.seq++
	jobID := fmt.Sprintf("mcp-job-%d", m.seq)
	now := time.Date(2026, 12, 16, 2, 0, 0, 0, time.UTC)
	rec := &gateway.JobRecord{
		JobID:          jobID,
		IdempotencyKey: spec.IdempotencyKey,
		Kind:           spec.Kind,
		Model:          spec.Model,
		Provider:       "dreamina",
		AccountID:      "acc-dreamina-1",
		Phase:          domain.PhaseQueued,
		Progress:       0,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.jobs[jobID] = gateway.CloneJobRecord(rec)
	hook := m.onSubmit
	m.mu.Unlock()

	if hook != nil {
		hook(m, gateway.CloneJobRecord(rec), spec)
	}

	m.mu.Lock()
	out := gateway.CloneJobRecord(m.jobs[jobID])
	m.mu.Unlock()
	return out, nil
}

func (m *memJobService) GetJob(_ context.Context, jobID string) (*gateway.JobRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[jobID]
	if !ok {
		return nil, gateway.ErrJobNotFound
	}
	return gateway.CloneJobRecord(rec), nil
}

func (m *memJobService) CancelJob(_ context.Context, jobID string) (*gateway.JobRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	rec, ok := m.jobs[jobID]
	if !ok {
		return nil, gateway.ErrJobNotFound
	}
	if rec.IsTerminal() {
		return nil, gateway.ErrJobNotCancelable
	}
	rec.Phase = domain.PhaseCanceled
	return gateway.CloneJobRecord(rec), nil
}

func (m *memJobService) SubscribeJob(_ context.Context, jobID string) (<-chan gateway.JobEvent, func(), error) {
	m.mu.Lock()
	if _, ok := m.jobs[jobID]; !ok {
		m.mu.Unlock()
		return nil, nil, gateway.ErrJobNotFound
	}
	m.subSeq++
	id := m.subSeq
	ch := make(chan gateway.JobEvent, 16)
	m.subs[id] = &memSubscriber{id: id, jobID: jobID, ch: ch}
	m.mu.Unlock()

	select {
	case m.subscribedCh <- jobID:
	default:
	}

	var once atomic.Bool
	unsub := func() {
		if !once.CompareAndSwap(false, true) {
			return
		}
		m.mu.Lock()
		if sub, exists := m.subs[id]; exists {
			delete(m.subs, id)
			close(sub.ch)
		}
		m.mu.Unlock()
		select {
		case m.unsubCh <- jobID:
		default:
		}
	}
	return ch, unsub, nil
}

func (m *memJobService) Emit(jobID string, phase domain.JobPhase, progress int, msg string, urls []string, jobErr *gateway.JobError) {
	m.mu.Lock()
	rec, ok := m.jobs[jobID]
	if !ok {
		m.mu.Unlock()
		return
	}
	rec.Phase = phase
	rec.Progress = progress
	rec.Message = msg
	if urls != nil {
		rec.MediaURLs = append([]string(nil), urls...)
	}
	if jobErr != nil {
		cp := *jobErr
		rec.Error = &cp
	}
	rec.UpdatedAt = rec.UpdatedAt.Add(time.Second)
	m.eventSeq[jobID]++
	seq := m.eventSeq[jobID]
	ev := gateway.JobEvent{
		Sequence:  seq,
		JobID:     jobID,
		Phase:     phase,
		Progress:  progress,
		Message:   msg,
		MediaURLs: urls,
		Error:     jobErr,
		Timestamp: rec.UpdatedAt,
	}
	for _, s := range m.subs {
		if s.jobID == jobID {
			select {
			case s.ch <- ev:
			default:
			}
		}
	}
	m.mu.Unlock()
}

func (m *memJobService) ActiveSubscribers() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.subs)
}

func TestStdioLifecycleInitializeToolsAndProgress(t *testing.T) {
	svc := newMemJobService()
	svc.onSubmit = func(m *memJobService, rec *gateway.JobRecord, spec domain.JobSpec) {
		if spec.Kind == domain.MediaImage {
			go func() {
				<-m.subscribedCh
				m.Emit(rec.JobID, domain.PhasePreparing, 30, "uploading reference", nil, nil)
				m.Emit(rec.JobID, domain.PhaseRunning, 20, "retrying latent step", nil, nil)
				m.Emit(rec.JobID, domain.PhaseSucceeded, 100, "completed", []string{"https://cdn.difflo.local/img-1.png"}, nil)
			}()
		}
	}

	srv := NewServer("0.2.0-test", svc)

	clientIn, serverIn := io.Pipe()
	serverOut, clientOut := io.Pipe()
	defer func() {
		_ = clientIn.Close()
		_ = clientOut.Close()
	}()

	errCh := make(chan error, 1)
	go func() {
		defer func() { _ = clientOut.Close() }()
		errCh <- srv.ServeStdio(context.Background(), clientIn, clientOut)
	}()

	reader := bufio.NewReader(serverOut)
	sendLine := func(line string) {
		t.Helper()
		if _, err := io.WriteString(serverIn, line+"\n"); err != nil {
			t.Fatalf("write request line: %v", err)
		}
	}
	readLine := func() string {
		t.Helper()
		line, err := reader.ReadString('\n')
		if err != nil {
			t.Fatalf("read response line: %v", err)
		}
		return strings.TrimSpace(line)
	}

	sendLine(`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"test-client","version":"1.0"}}}`)
	var initResp struct {
		JSONRPC string           `json:"jsonrpc"`
		ID      int              `json:"id"`
		Result  InitializeResult `json:"result"`
	}
	if err := json.Unmarshal([]byte(readLine()), &initResp); err != nil {
		t.Fatalf("unmarshal initialize response: %v", err)
	}
	if initResp.Result.ProtocolVersion != "2025-03-26" || initResp.Result.ServerInfo.Name != "difflo" || initResp.Result.ServerInfo.Version != "0.2.0-test" {
		t.Fatalf("unexpected initialize result: %+v", initResp.Result)
	}
	if initResp.Result.Capabilities.Tools == nil {
		t.Fatalf("expected tools capability object")
	}

	sendLine(`{"jsonrpc":"2.0","method":"notifications/initialized"}`)
	sendLine(`{"jsonrpc":"2.0","id":2,"method":"ping"}`)
	pingLine := readLine()
	if !strings.Contains(pingLine, `"id":2`) {
		t.Fatalf("expected ping response id=2 without notification response, got %s", pingLine)
	}

	sendLine(`{"jsonrpc":"2.0","id":3,"method":"tools/list"}`)
	var listResp struct {
		ID     int             `json:"id"`
		Result ListToolsResult `json:"result"`
	}
	if err := json.Unmarshal([]byte(readLine()), &listResp); err != nil {
		t.Fatalf("unmarshal tools/list: %v", err)
	}
	if len(listResp.Result.Tools) != 3 {
		t.Fatalf("expected 3 tools, got %d", len(listResp.Result.Tools))
	}
	wantTools := []string{ToolGenerateImage, ToolSubmitVideoJob, ToolGetMediaJob}
	for i, name := range wantTools {
		if listResp.Result.Tools[i].Name != name {
			t.Fatalf("tool[%d]: expected %q, got %q", i, name, listResp.Result.Tools[i].Name)
		}
		if listResp.Result.Tools[i].InputSchema["type"] != "object" {
			t.Fatalf("tool %q missing object inputSchema", name)
		}
	}

	sendLine(`{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"cyberpunk harbor","model":"seedream-3.0"},"_meta":{"progressToken":"tok-img-4","traceparent":"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"}}}`)

	wantProgress := []int{30, 30, 100}
	for idx, wantPct := range wantProgress {
		var notif struct {
			Method string         `json:"method"`
			Params ProgressParams `json:"params"`
		}
		if err := json.Unmarshal([]byte(readLine()), &notif); err != nil {
			t.Fatalf("unmarshal progress notification %d: %v", idx, err)
		}
		if notif.Method != "notifications/progress" {
			t.Fatalf("expected notifications/progress, got %q", notif.Method)
		}
		if notif.Params.ProgressToken != "tok-img-4" || notif.Params.Progress != wantPct || notif.Params.Total != 100 || notif.Params.Message == "" {
			t.Fatalf("unexpected progress notification[%d]: %+v", idx, notif.Params)
		}
	}

	var imgResp struct {
		ID     int `json:"id"`
		Result struct {
			Content           []TextContent       `json:"content"`
			StructuredContent GenerateImageOutput `json:"structuredContent"`
			IsError           bool                `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(readLine()), &imgResp); err != nil {
		t.Fatalf("unmarshal generate_image response: %v", err)
	}
	if imgResp.ID != 4 || imgResp.Result.IsError {
		t.Fatalf("expected successful generate_image response: %+v", imgResp)
	}
	if imgResp.Result.StructuredContent.JobID != "mcp-job-1" ||
		imgResp.Result.StructuredContent.Phase != domain.PhaseSucceeded ||
		len(imgResp.Result.StructuredContent.MediaURLs) != 1 ||
		imgResp.Result.StructuredContent.MediaURLs[0] != "https://cdn.difflo.local/img-1.png" {
		t.Fatalf("unexpected generate_image structuredContent: %+v", imgResp.Result.StructuredContent)
	}

	sendLine(`{"jsonrpc":"2.0","id":5,"method":"tools/call","params":{"name":"submit_video_job","arguments":{"prompt":"drone flyover","model":"kling-2.0","duration_sec":5}}}`)
	var vidResp struct {
		ID     int `json:"id"`
		Result struct {
			StructuredContent SubmitVideoOutput `json:"structuredContent"`
			IsError           bool              `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(readLine()), &vidResp); err != nil {
		t.Fatalf("unmarshal submit_video_job response: %v", err)
	}
	if vidResp.Result.IsError ||
		vidResp.Result.StructuredContent.JobID != "mcp-job-2" ||
		vidResp.Result.StructuredContent.Provider != "dreamina" ||
		vidResp.Result.StructuredContent.AccountID != "acc-dreamina-1" ||
		vidResp.Result.StructuredContent.Phase != domain.PhaseQueued {
		t.Fatalf("unexpected submit_video_job output: %+v", vidResp.Result)
	}

	sendLine(`{"jsonrpc":"2.0","id":6,"method":"tools/call","params":{"name":"get_media_job","arguments":{"job_id":"mcp-job-2"}}}`)
	var getResp struct {
		ID     int `json:"id"`
		Result struct {
			StructuredContent gateway.JobRecord `json:"structuredContent"`
			IsError           bool              `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(readLine()), &getResp); err != nil {
		t.Fatalf("unmarshal get_media_job response: %v", err)
	}
	if getResp.Result.IsError || getResp.Result.StructuredContent.JobID != "mcp-job-2" || getResp.Result.StructuredContent.Kind != domain.MediaVideo {
		t.Fatalf("unexpected get_media_job output: %+v", getResp.Result)
	}

	_ = serverIn.Close()
	if err := <-errCh; err != nil {
		t.Fatalf("ServeStdio returned error on clean EOF: %v", err)
	}
}

func TestStdioConcurrentPingDoesNotBlockDuringGenerateImage(t *testing.T) {
	svc := newMemJobService()
	srv := NewServer("0.2.0-test", svc)

	clientIn, serverIn := io.Pipe()
	serverOut, clientOut := io.Pipe()
	defer func() {
		_ = clientIn.Close()
		_ = clientOut.Close()
	}()

	errCh := make(chan error, 1)
	go func() {
		defer func() { _ = clientOut.Close() }()
		errCh <- srv.ServeStdio(context.Background(), clientIn, clientOut)
	}()

	reader := bufio.NewReader(serverOut)

	_, _ = io.WriteString(serverIn, `{"jsonrpc":"2.0","id":100,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"long render"}}}`+"\n")
	imageJobID := <-svc.subscribedCh

	_, _ = io.WriteString(serverIn, `{"jsonrpc":"2.0","id":101,"method":"ping"}`+"\n")

	pingLine, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read concurrent ping response: %v", err)
	}
	if !strings.Contains(pingLine, `"id":101`) {
		t.Fatalf("expected immediate ping response id=101 before generate_image finishes, got: %s", pingLine)
	}

	svc.Emit(imageJobID, domain.PhaseSucceeded, 100, "done", []string{"https://cdn.difflo.local/concurrent.png"}, nil)
	_ = serverIn.Close()

	rest, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read remaining output: %v", err)
	}
	if !strings.Contains(string(rest), `"id":100`) {
		t.Fatalf("expected final generate_image response id=100, got: %s", string(rest))
	}
	if err := <-errCh; err != nil {
		t.Fatalf("ServeStdio error: %v", err)
	}
}

func TestStdioLargeMessageContextCancelAndErrorCodes(t *testing.T) {
	t.Run("error_codes_and_large_message", func(t *testing.T) {
		svc := newMemJobService()
		srv := NewServer("0.2.0-test", svc)

		largePrompt := strings.Repeat("detailed brushstroke ", 8000)
		lines := []string{
			`{malformed-json`,
			`[1,2,3]`,
			`{"jsonrpc":"1.0","id":10,"method":"ping"}`,
			`{"jsonrpc":"2.0","id":{"bad":true},"method":"ping"}`,
			`{"jsonrpc":"2.0","id":null,"method":"ping"}`,
			`{"jsonrpc":"2.0","id":105,"method":"ping","params":123}`,
			`{"jsonrpc":"2.0","id":11,"method":"unknown/method"}`,
			`{"jsonrpc":"2.0","id":12,"method":"tools/call","params":{"name":"nonexistent_tool","arguments":{}}}`,
			`{"jsonrpc":"2.0","id":13,"method":"tools/call","params":{"name":"submit_video_job","arguments":{"prompt":"hi","model":"m","duration_sec":-1}}}`,
			`{"jsonrpc":"2.0","id":14,"method":"tools/call","params":{"name":"get_media_job","arguments":{"job_id":"missing-id"}}}`,
			fmt.Sprintf(`{"jsonrpc":"2.0","id":15,"method":"tools/call","params":{"name":"submit_video_job","arguments":{"prompt":%q,"model":"vidu-2.0"}}}`, largePrompt),
		}

		var out bytes.Buffer
		if err := srv.ServeStdio(context.Background(), strings.NewReader(strings.Join(lines, "\n")+"\n"), &out); err != nil {
			t.Fatalf("ServeStdio failed: %v", err)
		}

		respLines := strings.Split(strings.TrimSpace(out.String()), "\n")
		if len(respLines) != len(lines) {
			t.Fatalf("expected %d responses, got %d:\n%s", len(lines), len(respLines), out.String())
		}

		expectCodes := []int{
			CodeParseError,
			CodeInvalidRequest,
			CodeInvalidRequest,
			CodeInvalidRequest,
			CodeInvalidRequest,
			CodeInvalidParams,
			CodeMethodNotFound,
			CodeInvalidParams,
			CodeInvalidParams,
		}
		for i, wantCode := range expectCodes {
			var r RPCResponse
			if err := json.Unmarshal([]byte(respLines[i]), &r); err != nil {
				t.Fatalf("line %d unmarshal: %v", i, err)
			}
			if r.Error == nil || r.Error.Code != wantCode {
				t.Fatalf("line %d: expected error code %d, got %+v", i, wantCode, r)
			}
		}

		var missingResp struct {
			Result CallToolResult `json:"result"`
		}
		if err := json.Unmarshal([]byte(respLines[9]), &missingResp); err != nil {
			t.Fatalf("unmarshal missing job tool result: %v", err)
		}
		if !missingResp.Result.IsError {
			t.Fatalf("expected isError=true for missing job, got %+v", missingResp.Result)
		}

		var largeResp struct {
			ID     int            `json:"id"`
			Result CallToolResult `json:"result"`
			Error  *RPCError      `json:"error"`
		}
		if err := json.Unmarshal([]byte(respLines[10]), &largeResp); err != nil {
			t.Fatalf("unmarshal large response: %v", err)
		}
		if largeResp.Error != nil || largeResp.Result.IsError || largeResp.ID != 15 {
			t.Fatalf("expected large stdio request to succeed, got %+v", largeResp)
		}
	})

	t.Run("ctx_cancel_unblocks_inflight_generate_image_and_releases_subscription", func(t *testing.T) {
		svc := newMemJobService()
		srv := NewServer("0.2.0-test", svc)

		pr, pw := io.Pipe()
		defer func() { _ = pw.Close() }()

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var out safeBuffer
		errCh := make(chan error, 1)
		go func() {
			errCh <- srv.ServeStdio(ctx, pr, &out)
		}()

		_, _ = io.WriteString(pw, `{"jsonrpc":"2.0","id":99,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"slow render"}}}`+"\n")

		select {
		case <-svc.subscribedCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for generate_image subscription")
		}

		cancel()

		select {
		case <-svc.unsubCh:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for subscription cleanup after ctx cancel")
		}

		select {
		case err := <-errCh:
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("expected context.Canceled, got %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("ServeStdio did not exit promptly after ctx cancel")
		}

		if got := svc.ActiveSubscribers(); got != 0 {
			t.Fatalf("expected 0 active subscribers, got %d", got)
		}
	})
}

type safeBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (sb *safeBuffer) Write(p []byte) (int, error) {
	sb.mu.Lock()
	defer sb.mu.Unlock()
	return sb.buf.Write(p)
}

type streamRecorder struct {
	header      http.Header
	pw          *io.PipeWriter
	statusCh    chan int
	wroteHeader chan struct{}
}

func newStreamRecorder() (*streamRecorder, *io.PipeReader) {
	pr, pw := io.Pipe()
	return &streamRecorder{
		header:      make(http.Header),
		pw:          pw,
		statusCh:    make(chan int, 1),
		wroteHeader: make(chan struct{}),
	}, pr
}

func (sr *streamRecorder) Header() http.Header { return sr.header }

func (sr *streamRecorder) WriteHeader(code int) {
	select {
	case <-sr.wroteHeader:
	default:
		sr.statusCh <- code
		close(sr.wroteHeader)
	}
}

func (sr *streamRecorder) Write(p []byte) (int, error) {
	sr.WriteHeader(http.StatusOK)
	return sr.pw.Write(p)
}

func (sr *streamRecorder) Flush() {
	sr.WriteHeader(http.StatusOK)
}

func TestStreamableHTTPJSONSSEAndErrorHandling(t *testing.T) {
	svc := newMemJobService()
	mcpSrv := NewServer("0.2.0-test", svc)
	gwSrv := gateway.NewServer(
		"127.0.0.1:0",
		"0.2.0-test",
		gateway.WithJobService(svc),
		gateway.WithMCPHandler(mcpSrv.StreamableHTTPHandler()),
	)
	handler := gwSrv.Handler()

	t.Run("method_not_allowed_405", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/mcp", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusMethodNotAllowed {
			t.Fatalf("expected 405, got %d", rec.Code)
		}
		if rec.Header().Get("Allow") != http.MethodPost {
			t.Fatalf("expected Allow: POST header, got %q", rec.Header().Get("Allow"))
		}
	})

	t.Run("invalid_json_returns_parse_error_32700", func(t *testing.T) {
		for _, body := range []string{`{"broken":`, ``} {
			req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("body %q: expected 400, got %d", body, rec.Code)
			}
			var resp RPCResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
				t.Fatalf("unmarshal parse error response: %v", err)
			}
			if resp.Error == nil || resp.Error.Code != CodeParseError {
				t.Fatalf("body %q: expected -32700 Parse error, got %+v", body, resp)
			}
		}
	})

	t.Run("notification_returns_202_accepted", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","method":"notifications/initialized"}`))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("expected 202 Accepted, got %d", rec.Code)
		}
		if rec.Body.Len() != 0 {
			t.Fatalf("expected empty body for 202 notification, got %q", rec.Body.String())
		}
	})

	t.Run("standard_json_response", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":"req-init","method":"initialize"}`))
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
			t.Fatalf("expected application/json, got %q", ct)
		}
		var resp struct {
			ID     string           `json:"id"`
			Result InitializeResult `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal json response: %v", err)
		}
		if resp.ID != "req-init" || resp.Result.ProtocolVersion != "2025-03-26" {
			t.Fatalf("unexpected response: %+v", resp)
		}
	})

	t.Run("sse_progress_stream_for_generate_image", func(t *testing.T) {
		svc.onSubmit = func(m *memJobService, rec *gateway.JobRecord, _ domain.JobSpec) {
			go func() {
				<-m.subscribedCh
				m.Emit(rec.JobID, domain.PhasePreparing, 25, "staging", nil, nil)
				m.Emit(rec.JobID, domain.PhaseRunning, 75, "rendering", nil, nil)
				m.Emit(rec.JobID, domain.PhaseSucceeded, 100, "done", []string{"https://cdn.difflo.local/sse-out.png"}, nil)
			}()
		}

		sr, pr := newStreamRecorder()
		defer func() { _ = pr.Close() }()

		body := `{"jsonrpc":"2.0","id":77,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"sunset bridge"}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Accept", "application/json, text/event-stream")

		go func() {
			defer func() { _ = sr.pw.Close() }()
			handler.ServeHTTP(sr, req)
		}()

		status := <-sr.statusCh
		if status != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", status)
		}
		if ct := sr.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
			t.Fatalf("expected text/event-stream, got %q", ct)
		}

		var dataPayloads []string
		scanner := bufio.NewScanner(pr)
		for scanner.Scan() {
			line := scanner.Text()
			if strings.HasPrefix(line, "data: ") {
				dataPayloads = append(dataPayloads, strings.TrimPrefix(line, "data: "))
			}
		}
		if err := scanner.Err(); err != nil {
			t.Fatalf("reading SSE stream: %v", err)
		}

		if len(dataPayloads) != 4 {
			t.Fatalf("expected 4 SSE data payloads, got %d: %v", len(dataPayloads), dataPayloads)
		}

		for i := 0; i < 3; i++ {
			var notif struct {
				Method string         `json:"method"`
				Params ProgressParams `json:"params"`
			}
			if err := json.Unmarshal([]byte(dataPayloads[i]), &notif); err != nil {
				t.Fatalf("unmarshal SSE progress[%d]: %v", i, err)
			}
			if notif.Method != "notifications/progress" || notif.Params.Total != 100 {
				t.Fatalf("unexpected SSE progress[%d]: %+v", i, notif)
			}
			tokStr, ok := notif.Params.ProgressToken.(string)
			if !ok || !strings.HasPrefix(tokStr, "job:") {
				t.Fatalf("expected default job:<id> progressToken, got %#v", notif.Params.ProgressToken)
			}
		}

		var finalResp struct {
			ID     int `json:"id"`
			Result struct {
				StructuredContent GenerateImageOutput `json:"structuredContent"`
				IsError           bool                `json:"isError"`
			} `json:"result"`
		}
		if err := json.Unmarshal([]byte(dataPayloads[3]), &finalResp); err != nil {
			t.Fatalf("unmarshal final SSE RPC response: %v", err)
		}
		if finalResp.ID != 77 || finalResp.Result.IsError || len(finalResp.Result.StructuredContent.MediaURLs) != 1 {
			t.Fatalf("unexpected final SSE RPC response: %+v", finalResp)
		}
	})

	t.Run("failed_image_job_sets_isError_and_redacts_secrets", func(t *testing.T) {
		svc.onSubmit = func(m *memJobService, rec *gateway.JobRecord, _ domain.JobSpec) {
			m.Emit(rec.JobID, domain.PhaseFailed, 100, "failed", nil, &gateway.JobError{
				Code:      "quota_exhausted",
				Message:   `account rejected Bearer secretTokenXYZ987, password="quotedSecret456" and sk-secretkey12345678`,
				Retryable: true,
			})
		}

		body := `{"jsonrpc":"2.0","id":88,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"test fail"}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 JSON-RPC envelope, got %d", rec.Code)
		}
		raw := rec.Body.String()
		for _, leaked := range []string{"secretTokenXYZ987", "quotedSecret456", "secretkey12345678"} {
			if strings.Contains(raw, leaked) {
				t.Fatalf("secret %q leaked in MCP tool failure output: %s", leaked, raw)
			}
		}
		var resp struct {
			Result struct {
				StructuredContent GenerateImageOutput `json:"structuredContent"`
				IsError           bool                `json:"isError"`
			} `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("unmarshal failed tool response: %v", err)
		}
		if !resp.Result.IsError || resp.Result.StructuredContent.Error == nil || resp.Result.StructuredContent.Error.Code != "quota_exhausted" {
			t.Fatalf("expected isError=true with quota_exhausted error, got %+v", resp.Result)
		}
	})
}
