package mcp

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func TestMCPGenerateImageMultiImageAndReferenceArgs(t *testing.T) {
	t.Parallel()

	var capturedSpec domain.JobSpec
	svc := newMemJobService()
	svc.onSubmit = func(m *memJobService, rec *gateway.JobRecord, spec domain.JobSpec) {
		capturedSpec = spec
		m.Emit(rec.JobID, domain.PhaseSucceeded, 100, "done", []string{
			"/v1/media/assets/ast_111111111111111111111111",
			"/v1/media/assets/ast_222222222222222222222222",
			"/v1/media/assets/ast_333333333333333333333333",
		}, nil)
	}

	srv := NewServer("0.2.0-test", svc)
	handler := srv.StreamableHTTPHandler()

	t.Run("generate_image_with_n_and_reference_ids", func(t *testing.T) {
		body := `{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"three posters","model":"gemini-3.1-flash-image","n":3,"reference_ids":["ast_aaaaaaaaaaaaaaaaaaaaaaaa","ast_bbbbbbbbbbbbbbbbbbbbbbbb"]}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if capturedSpec.N != 3 || !slices.Equal(capturedSpec.ReferenceIDs, []string{"ast_aaaaaaaaaaaaaaaaaaaaaaaa", "ast_bbbbbbbbbbbbbbbbbbbbbbbb"}) {
			t.Fatalf("unexpected captured JobSpec: %+v", capturedSpec)
		}

		var resp struct {
			Result struct {
				IsError           bool                `json:"isError"`
				StructuredContent GenerateImageOutput `json:"structuredContent"`
			} `json:"result"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Result.IsError || len(resp.Result.StructuredContent.MediaURLs) != 3 {
			t.Fatalf("expected 3 media_urls, got %+v", resp.Result)
		}
	})

	t.Run("generate_image_with_extra_image_count", func(t *testing.T) {
		body := `{"jsonrpc":"2.0","id":2,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"three icons","model":"gemini-3.1-flash-image","extra":{"image_count":"3"}}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", rec.Code, rec.Body.String())
		}
		if capturedSpec.Extra["image_count"] != "3" {
			t.Fatalf("expected extra.image_count=3, got %+v", capturedSpec.Extra)
		}
	})

	t.Run("generate_image_rejects_non_positive_n", func(t *testing.T) {
		body := `{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"generate_image","arguments":{"prompt":"bad count","n":0}}}`
		req := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(body))
		req.Header.Set("Accept", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		var resp RPCResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode rpc error: %v", err)
		}
		if resp.Error == nil || resp.Error.Code != CodeInvalidParams {
			t.Fatalf("expected CodeInvalidParams (-32602), got %+v", resp)
		}
	})
}
