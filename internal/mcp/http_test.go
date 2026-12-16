package mcp

import (
	"bufio"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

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
