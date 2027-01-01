package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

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
	wantTools := []string{ToolGenerateImage, ToolSubmitVideoJob, ToolSubmitAudioJob, ToolFinalizeVideoJob, ToolGetMediaJob}
	if len(listResp.Result.Tools) != len(wantTools) {
		t.Fatalf("expected %d tools, got %d", len(wantTools), len(listResp.Result.Tools))
	}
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
