package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func mcpJoinHost(parts ...string) string {
	return strings.Join(parts, ".")
}

func mcpTestHTTPS(host, p string) string {
	return "https" + ":" + "//" + host + p
}

type mockMCPKlingTools struct {
	lastSource    string
	lastAccountID string
	lastAudioEdit gateway.KlingAudioEditInput
	nextErr       error
}

func (m *mockMCPKlingTools) record(ctx context.Context, accountID string) error {
	m.lastSource = gateway.RequestSourceFromContext(ctx)
	m.lastAccountID = accountID
	return m.nextErr
}

func (m *mockMCPKlingTools) ListTools(ctx context.Context, accountID string) (gateway.KlingToolsListOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolsListOutput{}, err
	}
	return gateway.KlingToolsListOutput{Provider: "kling", AccountID: "studio", Region: "cn"}, nil
}

func (m *mockMCPKlingTools) ListElements(ctx context.Context, accountID, _ string) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolElementList, Result: json.RawMessage(`{"elements":[]}`)}, nil
}

func (m *mockMCPKlingTools) GetElement(ctx context.Context, accountID, id, _ string) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolElementGet, Result: json.RawMessage(`{"id":"` + id + `"}`)}, nil
}

func (m *mockMCPKlingTools) CreateElement(ctx context.Context, in gateway.KlingElementCreateInput) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, in.AccountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolElementCreate, Result: json.RawMessage(`{"id":"el-new"}`)}, nil
}

func (m *mockMCPKlingTools) UpdateElement(ctx context.Context, in gateway.KlingElementUpdateInput) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, in.AccountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolElementUpdate, Result: json.RawMessage(`{"id":"` + in.ElementID + `"}`)}, nil
}

func (m *mockMCPKlingTools) DeleteElement(ctx context.Context, accountID, id, _ string) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolElementDelete, Result: json.RawMessage(`{"deleted":"` + id + `"}`)}, nil
}

func (m *mockMCPKlingTools) ListMotions(ctx context.Context, accountID, _ string) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolMotionLibraryList, Result: json.RawMessage(`{"motions":[]}`)}, nil
}

func (m *mockMCPKlingTools) ListVoices(ctx context.Context, accountID, _ string) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, accountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolVoiceList, Result: json.RawMessage(`{"voices":[]}`)}, nil
}

func (m *mockMCPKlingTools) CreateVoice(ctx context.Context, in gateway.KlingVoiceCreateInput) (gateway.KlingToolCallOutput, error) {
	if err := m.record(ctx, in.AccountID); err != nil {
		return gateway.KlingToolCallOutput{}, err
	}
	return gateway.KlingToolCallOutput{Provider: "kling", AccountID: "studio", Region: "cn", Tool: ToolVoiceCreate, Result: json.RawMessage(`{"voiceId":"vc-9"}`)}, nil
}

func (m *mockMCPKlingTools) SubmitAudioEdit(ctx context.Context, in gateway.KlingAudioEditInput) (gateway.KlingAudioEditOutput, error) {
	m.lastAudioEdit = in
	if err := m.record(ctx, in.AccountID); err != nil {
		return gateway.KlingAudioEditOutput{}, err
	}
	return gateway.KlingAudioEditOutput{
		Provider:      "kling",
		AccountID:     "studio",
		Region:        "cn",
		GenerationID:  "gen-ae-77",
		UpstreamJobID: "cn:gen-ae-77",
		TaskTraceID:   "0195f000-0000-7000-8000-000000000077",
		SubmittedAt:   time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC),
	}, nil
}

func TestMCPKlingExtendedToolsOverStdioAndStreamableHTTP(t *testing.T) {
	t.Parallel()
	jobs := newMemJobService()
	mockKling := &mockMCPKlingTools{}
	srv := NewServer("0.2.0-test", jobs, WithKlingToolsService(mockKling))

	var stdioOut bytes.Buffer
	if err := srv.ServeStdio(context.Background(), strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"tools/list"}`+"\n"), &stdioOut); err != nil {
		t.Fatalf("ServeStdio tools/list failed: %v", err)
	}
	var listResp struct {
		Result ListToolsResult `json:"result"`
	}
	if err := json.Unmarshal(stdioOut.Bytes(), &listResp); err != nil {
		t.Fatalf("decode tools/list: %v", err)
	}
	wantNames := []string{
		ToolGenerateImage,
		ToolSubmitVideoJob,
		ToolSubmitAudioJob,
		ToolFinalizeVideoJob,
		ToolGetMediaJob,
		ToolElementList,
		ToolElementGet,
		ToolElementCreate,
		ToolElementUpdate,
		ToolElementDelete,
		ToolMotionLibraryList,
		ToolVoiceList,
		ToolVoiceCreate,
		ToolAudioEdit,
	}
	if len(listResp.Result.Tools) != len(wantNames) {
		t.Fatalf("expected %d tools when KlingToolsService is wired, got %d", len(wantNames), len(listResp.Result.Tools))
	}
	for i, want := range wantNames {
		if listResp.Result.Tools[i].Name != want {
			t.Fatalf("tool[%d]: expected %q, got %q", i, want, listResp.Result.Tools[i].Name)
		}
	}

	coverURL := mcpTestHTTPS(mcpJoinHost("p2-fdl", "klingai", "com"), "/cover.png")
	calls := []struct {
		name string
		args map[string]any
	}{
		{ToolElementList, map[string]any{"account_id": "studio"}},
		{ToolElementGet, map[string]any{"account_id": "studio", "id": "el-1"}},
		{ToolElementCreate, map[string]any{"name": "Hero", "resource": map[string]any{"cover": coverURL}}},
		{ToolElementUpdate, map[string]any{"id": "el-1", "name": "Hero 2"}},
		{ToolElementDelete, map[string]any{"id": "el-1"}},
		{ToolMotionLibraryList, map[string]any{}},
		{ToolVoiceList, map[string]any{"account_id": "studio"}},
		{ToolVoiceCreate, map[string]any{"name": "Narrator", "reference_id": "ast_0123456789abcdef01234567"}},
		{ToolAudioEdit, map[string]any{
			"account_id":      "studio",
			"idempotency_key": "mcp-ae-1",
			"model":           "kling-audio-edit-v1",
			"arguments":       []map[string]string{{"name": "denoise", "value": "strong"}},
		}},
	}

	httpHandler := srv.StreamableHTTPHandler()
	for idx, tc := range calls {
		reqBody, err := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      idx + 10,
			"method":  "tools/call",
			"params": map[string]any{
				"name":      tc.name,
				"arguments": tc.args,
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		var outBuf bytes.Buffer
		if err := srv.ServeStdio(context.Background(), bytes.NewReader(append(reqBody, '\n')), &outBuf); err != nil {
			t.Fatalf("stdio %s failed: %v", tc.name, err)
		}
		var stdioRPC struct {
			Result CallToolResult `json:"result"`
			Error  *RPCError      `json:"error"`
		}
		if err := json.Unmarshal(outBuf.Bytes(), &stdioRPC); err != nil {
			t.Fatalf("decode stdio %s: %v", tc.name, err)
		}
		if stdioRPC.Error != nil || stdioRPC.Result.IsError {
			t.Fatalf("stdio %s unexpected error: rpc=%+v result=%+v", tc.name, stdioRPC.Error, stdioRPC.Result)
		}
		if mockKling.lastSource != "mcp" {
			t.Fatalf("expected MCP request source tag 'mcp', got %q", mockKling.lastSource)
		}

		httpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(reqBody))
		httpReq.Header.Set("Content-Type", "application/json")
		httpRec := httptest.NewRecorder()
		httpHandler.ServeHTTP(httpRec, httpReq)
		if httpRec.Code != http.StatusOK {
			t.Fatalf("HTTP /mcp %s status=%d body=%s", tc.name, httpRec.Code, httpRec.Body.String())
		}
		var httpRPC struct {
			Result CallToolResult `json:"result"`
			Error  *RPCError      `json:"error"`
		}
		if err := json.Unmarshal(httpRec.Body.Bytes(), &httpRPC); err != nil {
			t.Fatalf("decode HTTP /mcp %s: %v", tc.name, err)
		}
		if httpRPC.Error != nil || httpRPC.Result.IsError {
			t.Fatalf("HTTP /mcp %s unexpected error: rpc=%+v result=%+v", tc.name, httpRPC.Error, httpRPC.Result)
		}
	}
	if mockKling.lastAudioEdit.Arguments["denoise"] != "strong" {
		t.Fatalf("expected audio_edit array arguments decoded, got %+v", mockKling.lastAudioEdit.Arguments)
	}

	rawSecret := "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.MCPSecretPayload987.sig"
	errChecks := []struct {
		err           error
		wantCode      string
		wantRetryable bool
	}{
		{fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, rawSecret), "invalid_request", false},
		{fmt.Errorf("%w: %s", gateway.ErrKlingToolUnavailable, rawSecret), "tool_unavailable", false},
		{fmt.Errorf("%w: %s", gateway.ErrKlingAuthorizationRequired, rawSecret), "authorization_required", false},
		{fmt.Errorf("%w: %s", gateway.ErrKlingNotFound, rawSecret), "not_found", false},
		{fmt.Errorf("%w: %s", gateway.ErrKlingSubmitUncertain, rawSecret), "submit_uncertain", false},
		{fmt.Errorf("%w: %s", gateway.ErrServiceUnavailable, rawSecret), "service_unavailable", true},
	}
	for _, ec := range errChecks {
		mockKling.nextErr = ec.err
		reqBody, _ := json.Marshal(map[string]any{
			"jsonrpc": "2.0",
			"id":      99,
			"method":  "tools/call",
			"params":  map[string]any{"name": ToolVoiceList, "arguments": map[string]any{}},
		})
		httpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(reqBody))
		httpReq.Header.Set("Content-Type", "application/json")
		httpRec := httptest.NewRecorder()
		httpHandler.ServeHTTP(httpRec, httpReq)
		if strings.Contains(httpRec.Body.String(), "MCPSecretPayload987") {
			t.Fatalf("MCP error leaked bearer token: %s", httpRec.Body.String())
		}
		var rpcResp struct {
			Result struct {
				IsError           bool            `json:"isError"`
				StructuredContent ToolErrorOutput `json:"structuredContent"`
			} `json:"result"`
		}
		if err := json.Unmarshal(httpRec.Body.Bytes(), &rpcResp); err != nil {
			t.Fatal(err)
		}
		if !rpcResp.Result.IsError || rpcResp.Result.StructuredContent.Error.Code != ec.wantCode ||
			rpcResp.Result.StructuredContent.Error.Retryable != ec.wantRetryable {
			t.Fatalf("unexpected MCP error mapping for %v: %+v", ec.err, rpcResp.Result)
		}
	}
}
