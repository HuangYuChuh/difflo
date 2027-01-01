package app

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func appJoinHost(parts ...string) string {
	return strings.Join(parts, ".")
}

func appTestHTTPS(host, p string) string {
	return "https" + ":" + "//" + host + p
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func saveAppKlingGrant(t *testing.T, v vault.Vault, region kling.Region, account, subject, scopes string) string {
	t.Helper()
	origin := appTestHTTPS(appJoinHost("klingai", "com"), "")
	if region == kling.RegionGlobal {
		origin = appTestHTTPS(appJoinHost("kling", "ai"), "")
	}
	rawTok := "kling_secret_access_tok_" + rand.Text()
	prefix := kling.TokenPrefix + string(region) + "/"
	auth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:     v,
		KeyLayout: mcpclient.PrefixKeyLayout(prefix, kling.PendingPrefix+string(region)+"/"),
	})
	bundle := mcpclient.TokenBundle{
		AccessToken:    vault.NewSecretString(rawTok),
		Subject:        vault.NewSecretString(subject),
		Resource:       origin + "/mcp/plugin",
		TokenEndpoint:  origin + "/auth/token",
		RequestedScope: scopes,
		Scope:          scopes,
		ExpiresAt:      time.Now().Add(time.Hour),
	}
	if err := auth.SaveTokenBundle(account, bundle); err != nil {
		t.Fatal(err)
	}
	return rawTok
}

func mockKlingUpstreamTransport(t *testing.T, includeVoiceAndAudioEdit bool, failLeakSecret string) (http.RoundTripper, *atomic.Int64) {
	t.Helper()
	calls := &atomic.Int64{}
	return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		raw, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var rpc struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if err := json.Unmarshal(raw, &rpc); err != nil {
			t.Fatal(err)
		}
		reply := func(status int, payload any) (*http.Response, error) {
			var b []byte
			if payload != nil {
				b, _ = json.Marshal(payload)
			}
			hdr := make(http.Header)
			hdr.Set("Content-Type", "application/json")
			return &http.Response{
				StatusCode: status,
				Header:     hdr,
				Body:       io.NopCloser(bytes.NewReader(b)),
				Request:    req,
			}, nil
		}
		switch rpc.Method {
		case "initialize":
			return reply(http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}},
			})
		case "notifications/initialized":
			return reply(http.StatusAccepted, nil)
		case "tools/list":
			tools := []map[string]any{
				{"name": kling.ToolElementList, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
				{"name": kling.ToolElementGet, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"id": map[string]any{"type": "string"}, "taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
				{"name": kling.ToolElementCreate, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}, "resource": map[string]any{"type": "object"}, "taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
				{"name": kling.ToolMotionLibraryList, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
			}
			if includeVoiceAndAudioEdit {
				tools = append(tools,
					map[string]any{"name": kling.ToolVoiceList, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
					map[string]any{"name": kling.ToolVoiceCreate, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"name": map[string]any{"type": "string"}, "url": map[string]any{"type": "string"}, "taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
					map[string]any{"name": kling.ToolAudioEdit, "inputSchema": map[string]any{"type": "object", "properties": map[string]any{"model": map[string]any{"type": "string"}, "arguments": map[string]any{"type": "array"}, "inputs": map[string]any{"type": "array"}, "taskTraceId": map[string]any{"type": "string"}}, "additionalProperties": false}},
				)
			}
			return reply(http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]any{"tools": tools},
			})
		case "tools/call":
			calls.Add(1)
			name, _ := rpc.Params["name"].(string)
			if name == kling.ToolMotionLibraryList && failLeakSecret != "" {
				return reply(http.StatusInternalServerError, map[string]any{"error": "upstream crashed with " + failLeakSecret})
			}
			var out any = map[string]any{"tool": name, "ok": true}
			if name == kling.ToolAudioEdit {
				out = map[string]any{"generationId": "gen-app-ae-1", "creditsConsumed": 2}
			}
			text, _ := json.Marshal(out)
			return reply(http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": string(text)}},
				},
			})
		default:
			return reply(http.StatusBadRequest, map[string]any{"error": "unexpected method"})
		}
	}), calls
}

func TestKlingToolsServiceHotReloadAccountResolutionEndToEndAndRequestLogs(t *testing.T) {
	t.Parallel()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, "difflo.db")
	const apiToken = "e2e-kling-stage4b-token"

	cfg := config.Config{
		DataDir:  dataDir,
		APIToken: apiToken,
		Accounts: []config.AccountConfig{
			{ID: "kling-cn-1", Provider: kling.ProviderName, Region: "cn", Enabled: false},
		},
	}
	rt, err := BuildFromConfig(context.Background(), cfg, BuildOptions{
		DataDir: dataDir,
		DBPath:  dbPath,
	})
	if err != nil {
		t.Fatalf("BuildFromConfig failed: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	leakedBearer := "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.AppLevelSecretLeak777.sig"
	transport, upstreamCalls := mockKlingUpstreamTransport(t, false, leakedBearer)
	klingProvider, err := kling.NewProvider(context.Background(), kling.Config{
		Accounts:    map[string]kling.AccountConfig{"kling-cn-1": {Region: kling.RegionCN}},
		Vault:       rt.Vault,
		Assets:      rt.AssetStore,
		JournalPath: ":memory:",
		Transport:   transport,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer klingProvider.Close()

	catSvc := rt.KlingConsole.(*klingCatalogService)
	catSvc.attachRuntime(rt, klingProvider)

	tok1 := saveAppKlingGrant(t, rt.Vault, kling.RegionCN, "kling-cn-1", "10001", kling.GenerationScopes)
	tok2 := saveAppKlingGrant(t, rt.Vault, kling.RegionGlobal, "kling-gl-2", "20002", kling.GenerationScopes)

	if _, err := rt.KlingTools.ListElements(context.Background(), "", ""); !errors.Is(err, gateway.ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable when 0 enabled Kling accounts exist, got %v", err)
	}
	if _, err := rt.KlingTools.ListElements(context.Background(), "kling-cn-1", ""); !errors.Is(err, gateway.ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest when disabled account_id is requested, got %v", err)
	}
	if _, err := rt.KlingTools.ListElements(context.Background(), "does-not-exist", ""); !errors.Is(err, gateway.ErrKlingNotFound) {
		t.Fatalf("expected ErrKlingNotFound for unknown account_id, got %v", err)
	}

	if _, err := rt.KlingConsole.SetAccountEnabled(context.Background(), "kling-cn-1", true); err != nil {
		t.Fatalf("SetAccountEnabled: %v", err)
	}
	autoOut, err := rt.KlingTools.ListElements(context.Background(), "", "")
	if err != nil || autoOut.AccountID != "kling-cn-1" || autoOut.Region != "cn" {
		t.Fatalf("expected auto-selection of sole enabled account kling-cn-1, got out=%+v err=%v", autoOut, err)
	}

	callsBeforeGate := upstreamCalls.Load()
	if _, err := rt.KlingTools.CreateVoice(context.Background(), gateway.KlingVoiceCreateInput{
		Name: "GatedVoice",
		URL:  appTestHTTPS(appJoinHost("p2-fdl", "klingai", "com"), "/voice.mp3"),
	}); !errors.Is(err, gateway.ErrKlingToolUnavailable) {
		t.Fatalf("expected ErrKlingToolUnavailable for gated voice_create, got %v", err)
	}
	if upstreamCalls.Load() != callsBeforeGate {
		t.Fatal("gated tool must not invoke upstream tools/call")
	}

	enabledTrue := true
	if _, err := rt.KlingConsole.UpsertAccount(context.Background(), KlingAccountInput{
		ID:      "kling-gl-2",
		Region:  "global",
		Enabled: &enabledTrue,
	}); err != nil {
		t.Fatalf("UpsertAccount kling-gl-2: %v", err)
	}

	restReq := httptest.NewRequest(http.MethodGet, "/v1/providers/kling/elements", nil)
	restReq.Header.Set("Authorization", "Bearer "+apiToken)
	restRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(restRec, restReq)
	if restRec.Code != http.StatusBadRequest || !strings.Contains(restRec.Body.String(), "account_id") {
		t.Fatalf("expected 400 requiring explicit account_id with 2 enabled accounts, got %d: %s", restRec.Code, restRec.Body.String())
	}

	restExplicit := httptest.NewRequest(http.MethodGet, "/v1/providers/kling/elements?account_id=kling-gl-2", nil)
	restExplicit.Header.Set("Authorization", "Bearer "+apiToken)
	restExplicitRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(restExplicitRec, restExplicit)
	if restExplicitRec.Code != http.StatusOK || !strings.Contains(restExplicitRec.Body.String(), `"kling-gl-2"`) {
		t.Fatalf("expected 200 for explicit account_id=kling-gl-2, got %d: %s", restExplicitRec.Code, restExplicitRec.Body.String())
	}

	mcpBody, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "motion_library_list",
			"arguments": map[string]any{"account_id": "kling-cn-1"},
		},
	})
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(mcpBody))
	mcpReq.Header.Set("Authorization", "Bearer "+apiToken)
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(mcpRec, mcpReq)
	if mcpRec.Code != http.StatusOK || strings.Contains(mcpRec.Body.String(), "AppLevelSecretLeak777") {
		t.Fatalf("expected /mcp tool error response with scrubbed secret, got status=%d body=%s", mcpRec.Code, mcpRec.Body.String())
	}

	logsReq := httptest.NewRequest(http.MethodGet, "/console/api/request-logs?provider=kling", nil)
	logsReq.Header.Set("Authorization", "Bearer "+apiToken)
	logsRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(logsRec, logsReq)
	if logsRec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/request-logs failed: %d %s", logsRec.Code, logsRec.Body.String())
	}
	rawLogs := logsRec.Body.String()
	for _, secret := range []string{"AppLevelSecretLeak777", tok1, tok2, apiToken} {
		if strings.Contains(rawLogs, secret) {
			t.Fatalf("unified request logs leaked secret %q: %s", secret, rawLogs)
		}
	}
	var logsPayload struct {
		Logs  []gateway.FlowRequestLogView `json:"logs"`
		Total int                          `json:"total"`
	}
	if err := json.Unmarshal(logsRec.Body.Bytes(), &logsPayload); err != nil {
		t.Fatalf("decode request logs: %v", err)
	}
	var sawAPISuccess, sawMCPFailure bool
	for _, entry := range logsPayload.Logs {
		if entry.Provider != "kling" {
			t.Fatalf("unexpected provider in kling filtered logs: %+v", entry)
		}
		if entry.Source == "api" && entry.Account == "kling-gl-2" && entry.Model == "element_list" && entry.Status == "succeeded" {
			sawAPISuccess = true
		}
		if entry.Source == "mcp" && entry.Account == "kling-cn-1" && entry.Model == "motion_library_list" && entry.Status == "failed" && entry.Error != "" {
			sawMCPFailure = true
		}
	}
	if !sawAPISuccess || !sawMCPFailure {
		t.Fatalf("expected both REST (source=api) and MCP (source=mcp) entries in unified SQLite request logs, got %+v", logsPayload.Logs)
	}

	// Disable kling-gl-2 and add a duplicate CN alias bound to the SAME user 10001:
	// selectOwners disables the duplicate alias in Ledger so auto-selection still picks sole active owner kling-cn-1!
	if _, err := rt.KlingConsole.SetAccountEnabled(context.Background(), "kling-gl-2", false); err != nil {
		t.Fatalf("disable kling-gl-2: %v", err)
	}
	_ = saveAppKlingGrant(t, rt.Vault, kling.RegionCN, "kling-cn-dup", "10001", kling.GenerationScopes)
	if _, err := rt.KlingConsole.UpsertAccount(context.Background(), KlingAccountInput{
		ID:      "kling-cn-dup",
		Region:  "cn",
		Enabled: &enabledTrue,
	}); err != nil {
		t.Fatalf("UpsertAccount kling-cn-dup: %v", err)
	}
	dedupOut, err := rt.KlingTools.ListElements(context.Background(), "", "")
	if err != nil || dedupOut.AccountID != "kling-cn-1" {
		t.Fatalf("expected Ledger owner deduplication to auto-select primary owner kling-cn-1, got out=%+v err=%v", dedupOut, err)
	}
}
