package app

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestUnifiedSQLiteRequestLogs(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "difflo.db")
	store, err := newFlowRequestLogStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("newFlowRequestLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	_, err = store.Record(ctx, flow.RequestLogEntry{
		Provider:   "flow",
		Account:    "flow-a",
		Model:      "imagen-3",
		Kind:       "image",
		Source:     "api",
		Status:     "succeeded",
		DurationMS: 1200,
	})
	if err != nil {
		t.Fatalf("record flow: %v", err)
	}
	_, err = store.Record(ctx, flow.RequestLogEntry{
		Provider:   "kling",
		Region:     "cn",
		Account:    "kling-1",
		Model:      "kling-video-v4_5_preview",
		Kind:       "video",
		Source:     "test_page",
		Status:     "failed",
		DurationMS: 450,
		Error:      "upstream error access_token=tok_secret_value_123456",
	}, "tok_secret_value_123456")
	if err != nil {
		t.Fatalf("record kling: %v", err)
	}

	// Legacy Flow-only view excludes Kling
	flowOnly, total, err := store.ListRequestLogs(ctx, gateway.FlowRequestLogFilter{})
	if err != nil {
		t.Fatalf("ListRequestLogs: %v", err)
	}
	if total != 1 || len(flowOnly) != 1 || flowOnly[0].Provider != "flow" {
		t.Fatalf("expected 1 flow log, got total=%d logs=%+v", total, flowOnly)
	}

	// Unified all view returns both with secrets redacted
	allLogs, total, err := store.ListUnifiedRequestLogs(ctx, gateway.FlowRequestLogFilter{Provider: "all"})
	if err != nil {
		t.Fatalf("ListUnifiedRequestLogs(all): %v", err)
	}
	if total != 2 || len(allLogs) != 2 {
		t.Fatalf("expected 2 unified logs, got total=%d", total)
	}
	for _, entry := range allLogs {
		if strings.Contains(entry.Error, "tok_secret_value_123456") {
			t.Fatalf("request log leaked secret: %q", entry.Error)
		}
	}

	// Provider filter kling
	klingLogs, total, err := store.ListUnifiedRequestLogs(ctx, gateway.FlowRequestLogFilter{Provider: "kling"})
	if err != nil {
		t.Fatalf("ListUnifiedRequestLogs(kling): %v", err)
	}
	if total != 1 || len(klingLogs) != 1 || klingLogs[0].Region != "cn" || klingLogs[0].Source != "test_page" {
		t.Fatalf("unexpected kling logs: total=%d logs=%+v", total, klingLogs)
	}
}

func TestKlingWebOAuthFlowAndHotReload(t *testing.T) {
	ctx := context.Background()
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "difflo.db")
	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 1)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}

	// Mock OAuth + MCP server (zero external network calls)
	var mockSrv *httptest.Server
	mockSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/.well-known/oauth-protected-resource", "/.well-known/oauth-protected-resource/mcp/plugin":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resource":              mockSrv.URL + "/mcp/plugin",
				"authorization_servers": []string{mockSrv.URL + "/auth"},
			})
		case "/.well-known/oauth-authorization-server", "/.well-known/oauth-authorization-server/auth", "/auth/.well-known/oauth-authorization-server":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                           mockSrv.URL + "/auth",
				"authorization_endpoint":           mockSrv.URL + "/auth/authorize",
				"token_endpoint":                   mockSrv.URL + "/auth/token",
				"registration_endpoint":            mockSrv.URL + "/auth/register",
				"code_challenge_methods_supported": []string{"S256"},
				"scopes_supported":                 []string{"generation.read", "account.credit.read", "generation.create"},
			})
		case "/auth/register", "/register":
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"client_id":     "dyn-client-1",
				"client_secret": "dyn-secret-1",
			})
		case "/auth/token", "/token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "kling_access_tok_test_123",
				"refresh_token": "kling_refresh_tok_test_456",
				"token_type":    "Bearer",
				"expires_in":    3600,
				"scope":         "generation.read account.credit.read generation.create",
			})
		case "/mcp", "/mcp/plugin":
			if !strings.HasPrefix(r.Header.Get("Authorization"), "Bearer ") {
				w.Header().Set("WWW-Authenticate", `Bearer resource_metadata="`+mockSrv.URL+`/.well-known/oauth-protected-resource/mcp/plugin"`)
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req struct {
				ID     any            `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Method {
			case "initialize":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-03-26",
						"capabilities":    map[string]any{"tools": map[string]any{}},
						"serverInfo":      map[string]any{"name": "mock-kling", "version": "1.0"},
					},
				})
			case "tools/list":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"tools": []map[string]any{
							{"name": "who_am_i"},
							{"name": "query_membership_and_credits"},
							{"name": "text_to_image"},
							{"name": "text_to_video"},
							{"name": "draft_to_final_video"},
						},
					},
				})
			case "tools/call":
				name, _ := req.Params["name"].(string)
				payload := map[string]any{"ok": true}
				switch name {
				case "who_am_i":
					payload = map[string]any{
						"user": map[string]any{"userId": 9001},
						"availableModels": map[string]any{
							"text_to_image": map[string]any{
								"defaultModel": "kling-image-v2",
								"models":       []map[string]any{{"model": "kling-image-v2"}},
							},
						},
					}
				case "query_membership_and_credits":
					payload = map[string]any{
						"userId":                 9001,
						"membershipType":         "PRO",
						"availableRemainCredits": 88.5,
					}
				}
				raw, _ := json.Marshal(payload)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]any{{"type": "text", "text": string(raw)}},
					},
				})
			default:
				_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": map[string]any{}})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer mockSrv.Close()

	provider, err := kling.NewProvider(ctx, kling.Config{
		Accounts:    map[string]kling.AccountConfig{"kling-test": {Region: kling.RegionGlobal}},
		Assets:      staging.NewMemoryAssetStore(),
		Vault:       v,
		JournalPath: dbPath,
	})
	if err != nil {
		t.Fatalf("kling.NewProvider: %v", err)
	}
	defer func() { _ = provider.Close() }()

	provider.SetLoginClientFactory(func(accountID string, region kling.Region, allowGeneration bool) (*kling.Client, error) {
		return kling.NewClientForTest(region, mockSrv.URL, v, mockSrv.Client(), allowGeneration)
	})

	cfg := config.Config{
		DataDir: tmpDir,
		Providers: map[string]config.ProviderConfig{
			kling.ProviderName: {Enabled: func() *bool { b := true; return &b }()},
		},
	}
	catalog, _, err := initKlingCatalog(cfg, []config.AccountConfig{
		{ID: "kling-test", Provider: kling.ProviderName, Region: "global", Enabled: true},
	}, tmpDir)
	if err != nil {
		t.Fatalf("initKlingCatalog: %v", err)
	}
	catalog.provider = provider
	gw := newKlingConsoleGatewayAdapter(catalog)
	defer func() { _ = gw.Close() }()

	// Start OAuth session
	startRes, err := gw.StartKlingOAuth(ctx, "kling-test", true)
	if err != nil {
		t.Fatalf("StartKlingOAuth: %v", err)
	}
	if startRes.Stage != "waiting" || startRes.AuthorizeURL == "" || !strings.HasPrefix(startRes.CallbackOrigin, "http://127.0.0.1:") {
		t.Fatalf("unexpected start result: %+v", startRes)
	}

	// Ensure AuthorizeURL doesn't contain PKCE verifier or tokens
	authParsed, err := url.Parse(startRes.AuthorizeURL)
	if err != nil {
		t.Fatalf("parse authorize URL: %v", err)
	}
	state := authParsed.Query().Get("state")
	if authParsed.Query().Get("code_verifier") != "" {
		t.Fatalf("authorize URL leaked code_verifier")
	}

	// Status is waiting
	st, err := gw.GetKlingOAuthStatus(ctx, "kling-test")
	if err != nil || st.Status != "waiting" {
		t.Fatalf("expected waiting status, got %+v err=%v", st, err)
	}

	// Reject mismatched state and host
	if _, err := gw.SubmitKlingOAuthCallback(ctx, "kling-test", startRes.CallbackOrigin+"/oauth/callback?code=abc&state=wrong"); err == nil {
		t.Fatalf("expected error on state mismatch")
	}
	if _, err := gw.SubmitKlingOAuthCallback(ctx, "kling-test", "http://evil.example/oauth/callback?code=abc&state="+state); err == nil {
		t.Fatalf("expected error on host mismatch")
	}

	// Submit valid manual callback -> verified + hot-reload refresh
	cbURL := startRes.CallbackOrigin + "/oauth/callback?code=authcode_123&state=" + url.QueryEscape(state)
	cbRes, err := gw.SubmitKlingOAuthCallback(ctx, "kling-test", cbURL)
	if err != nil {
		t.Fatalf("SubmitKlingOAuthCallback: %v", err)
	}
	if cbRes.Status != "verified" || cbRes.Stage != "verified" {
		t.Fatalf("expected verified status, got %+v", cbRes)
	}

	// Start another session and verify Cancel cleans it up
	start2, err := gw.StartKlingOAuth(ctx, "kling-test", false)
	if err != nil {
		t.Fatalf("second StartKlingOAuth: %v", err)
	}
	if start2.SessionID == "" {
		t.Fatalf("expected session id")
	}
	cancelRes, err := gw.CancelKlingOAuth(ctx, "kling-test")
	if err != nil || cancelRes.Status != "canceled" {
		t.Fatalf("CancelKlingOAuth failed: %+v err=%v", cancelRes, err)
	}

	// Concurrent StartKlingOAuth calls must not leak listeners or race
	var wg sync.WaitGroup
	var okCount int
	var mu sync.Mutex
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, startErr := gw.StartKlingOAuth(ctx, "kling-test", false); startErr == nil {
				mu.Lock()
				okCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if okCount == 0 {
		t.Fatalf("expected at least one concurrent StartKlingOAuth to succeed")
	}
	_, _ = gw.CancelKlingOAuth(ctx, "kling-test")

	// Wait briefly to confirm Close shuts down cleanly
	time.Sleep(20 * time.Millisecond)
	if err := gw.Close(); err != nil {
		t.Fatalf("gw.Close: %v", err)
	}
}
