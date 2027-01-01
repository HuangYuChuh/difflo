package kling

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"image"
	"image/png"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func saveExtendedGrant(t *testing.T, store vault.Vault, region Region, account, subject, requestedScope, grantedScope string) {
	t.Helper()
	origin, err := region.origin()
	if err != nil {
		t.Fatal(err)
	}
	prefix := TokenPrefix + string(region) + "/"
	auth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:     store,
		KeyLayout: mcpclient.PrefixKeyLayout(prefix, PendingPrefix+string(region)+"/"),
	})
	tok := mcpclient.TokenBundle{
		AccessToken:    vault.NewSecretString("kling_tok_" + rand.Text()),
		Subject:        vault.NewSecretString(subject),
		Resource:       origin + pluginPath,
		TokenEndpoint:  origin + "/auth/token",
		RequestedScope: requestedScope,
		Scope:          grantedScope,
		ExpiresAt:      time.Now().Add(time.Hour),
	}
	if err := auth.SaveTokenBundle(account, tok); err != nil {
		t.Fatal(err)
	}
}

func saveStagedPNG(t *testing.T, store staging.AssetStore, name string, seed uint8) staging.AssetMeta {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	img.Pix[0] = seed
	img.Pix[3] = 255
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	meta, err := store.Save(t.Context(), name, staging.MimePNG, buf.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

func saveStagedWAV(t *testing.T, store staging.AssetStore, name string, seed byte) staging.AssetMeta {
	t.Helper()
	pcm := bytes.Repeat([]byte{seed, 0x10}, 32)
	var wav bytes.Buffer
	wav.WriteString("RIFF")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(36+len(pcm)))
	wav.WriteString("WAVEfmt ")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(16))
	_ = binary.Write(&wav, binary.LittleEndian, uint16(1))
	_ = binary.Write(&wav, binary.LittleEndian, uint16(1))
	_ = binary.Write(&wav, binary.LittleEndian, uint32(16000))
	_ = binary.Write(&wav, binary.LittleEndian, uint32(32000))
	_ = binary.Write(&wav, binary.LittleEndian, uint16(2))
	_ = binary.Write(&wav, binary.LittleEndian, uint16(16))
	wav.WriteString("data")
	_ = binary.Write(&wav, binary.LittleEndian, uint32(len(pcm)))
	wav.Write(pcm)
	meta, err := store.Save(t.Context(), name, staging.MimeWAV, wav.Bytes())
	if err != nil {
		t.Fatal(err)
	}
	return meta
}

type extendedMockHarness struct {
	mu          sync.Mutex
	tools       []mcpclient.ToolInfo
	toolsHits   atomic.Int64
	uploadHits  atomic.Int64
	callCounts  map[string]int
	lastArgs    map[string]map[string]any
	toolHandler func(toolName string, args map[string]any, attempt int) (int, any)
}

func newExtendedMockHarness(tools []mcpclient.ToolInfo) *extendedMockHarness {
	return &extendedMockHarness{
		tools:      tools,
		callCounts: make(map[string]int),
		lastArgs:   make(map[string]map[string]any),
	}
}

func (h *extendedMockHarness) setTools(tools []mcpclient.ToolInfo) {
	h.mu.Lock()
	h.tools = tools
	h.mu.Unlock()
}

func (h *extendedMockHarness) count(tool string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.callCounts[tool]
}

func (h *extendedMockHarness) argsFor(tool string) map[string]any {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastArgs[tool]
}

func (h *extendedMockHarness) mcpTransport(t *testing.T) http.RoundTripper {
	t.Helper()
	var sessionSeq atomic.Int64
	uploadHost := joinLabels("upload", "klingai", "com")
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		bodyBytes, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		var rpc struct {
			ID     any            `json:"id"`
			Method string         `json:"method"`
			Params map[string]any `json:"params"`
		}
		if err := json.Unmarshal(bodyBytes, &rpc); err != nil {
			return jsonHTTPResponse(req, http.StatusBadRequest, map[string]any{"error": err.Error()}, ""), nil
		}
		switch rpc.Method {
		case "initialize":
			sid := "sess-" + string(rune('a'+sessionSeq.Add(1)))
			return jsonHTTPResponse(req, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]any{"protocolVersion": "2025-03-26", "capabilities": map[string]any{}},
			}, sid), nil
		case "notifications/initialized":
			return jsonHTTPResponse(req, http.StatusAccepted, nil, ""), nil
		case "tools/list":
			h.toolsHits.Add(1)
			h.mu.Lock()
			tools := make([]mcpclient.ToolInfo, len(h.tools))
			copy(tools, h.tools)
			h.mu.Unlock()
			return jsonHTTPResponse(req, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result":  map[string]any{"tools": tools},
			}, ""), nil
		case "tools/call":
			name, _ := rpc.Params["name"].(string)
			args, _ := rpc.Params["arguments"].(map[string]any)
			h.mu.Lock()
			h.callCounts[name]++
			attempt := h.callCounts[name]
			h.lastArgs[name] = args
			handler := h.toolHandler
			h.mu.Unlock()

			if name == "file_upload" {
				fn, _ := args["filename"].(string)
				ct, _ := args["contentType"].(string)
				sz, _ := args["size"].(float64)
				kind, _, _ := strings.Cut(ct, "/")
				targetURL := buildTestURL("https", uploadHost, "/put/"+fn+"?kind="+kind+"&size="+jsonNumberString(int64(sz)))
				payload, _ := json.Marshal(map[string]any{
					"ticket":    "upload-ticket-secret-998877",
					"uploadUrl": targetURL,
					"expireAt":  time.Now().Add(10 * time.Minute).UnixMilli(),
				})
				return jsonHTTPResponse(req, http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpc.ID,
					"result": map[string]any{
						"content": []map[string]any{{"type": "text", "text": string(payload)}},
					},
				}, ""), nil
			}

			if handler != nil {
				status, respPayload := handler(name, args, attempt)
				if status != http.StatusOK {
					return jsonHTTPResponse(req, status, respPayload, ""), nil
				}
				if rawMap, ok := respPayload.(map[string]any); ok {
					if _, isRPCEnvelope := rawMap["jsonrpc"]; isRPCEnvelope {
						rawMap["id"] = rpc.ID
						return jsonHTTPResponse(req, http.StatusOK, rawMap, ""), nil
					}
				}
				encoded, _ := json.Marshal(respPayload)
				return jsonHTTPResponse(req, http.StatusOK, map[string]any{
					"jsonrpc": "2.0",
					"id":      rpc.ID,
					"result": map[string]any{
						"content": []map[string]any{{"type": "text", "text": string(encoded)}},
					},
				}, ""), nil
			}

			encoded, _ := json.Marshal(map[string]any{"tool": name, "ok": true})
			return jsonHTTPResponse(req, http.StatusOK, map[string]any{
				"jsonrpc": "2.0",
				"id":      rpc.ID,
				"result": map[string]any{
					"content": []map[string]any{{"type": "text", "text": string(encoded)}},
				},
			}, ""), nil
		default:
			return jsonHTTPResponse(req, http.StatusBadRequest, map[string]any{"error": "unknown method"}, ""), nil
		}
	})
}

func (h *extendedMockHarness) uploadTransport(t *testing.T) http.RoundTripper {
	t.Helper()
	cdnHost := joinLabels("p2-fdl", "klingai", "com")
	return roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if authHeader := req.Header.Get("Authorization"); authHeader != "" {
			t.Errorf("upload HTTP client leaked Authorization header: %q", authHeader)
		}
		h.uploadHits.Add(1)
		q := req.URL.Query()
		var sz int64
		_, _ = io.Copy(io.Discard, req.Body)
		_ = req.Body.Close()
		_ = json.Unmarshal([]byte(q.Get("size")), &sz)
		return jsonHTTPResponse(req, http.StatusOK, map[string]any{
			"status": http.StatusOK,
			"result": 1,
			"data": map[string]any{
				"url":      buildTestURL("https", cdnHost, "/uploaded"+req.URL.Path),
				"fileSize": sz,
				"fileType": q.Get("kind"),
			},
		}, ""), nil
	})
}

func jsonNumberString(n int64) string {
	b, _ := json.Marshal(n)
	return string(b)
}

func jsonHTTPResponse(req *http.Request, status int, payload any, sessionID string) *http.Response {
	var body []byte
	if payload != nil {
		body, _ = json.Marshal(payload)
	}
	hdr := make(http.Header)
	hdr.Set("Content-Type", "application/json")
	if sessionID != "" {
		hdr.Set("Mcp-Session-Id", sessionID)
	}
	return &http.Response{
		StatusCode: status,
		Header:     hdr,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Request:    req,
	}
}

func standardExtendedToolSchemas() []mcpclient.ToolInfo {
	traceSchema := json.RawMessage(`{"type":"object","properties":{"taskTraceId":{"type":"string"}},"additionalProperties":false}`)
	idSchema := json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"},"taskTraceId":{"type":"string"}},"additionalProperties":false}`)
	elemUpsertSchema := json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"},"name":{"type":"string"},"description":{"type":"string"},"resource":{"type":"object"},"tags":{"type":"array"},"taskTraceId":{"type":"string"}},"additionalProperties":false}`)
	voiceCreateSchema := json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"},"description":{"type":"string"},"audioUrl":{"type":"string"},"tags":{"type":"array"},"taskTraceId":{"type":"string"}},"additionalProperties":false}`)
	audioEditSchema := json.RawMessage(`{"type":"object","properties":{"model":{"type":"string"},"arguments":{"type":"array"},"inputs":{"type":"array"},"rationale":{"type":"string"},"workflowSource":{"type":"string"},"taskTraceId":{"type":"string"}},"additionalProperties":false}`)
	return []mcpclient.ToolInfo{
		{Name: ToolElementList, Description: "list elements", InputSchema: traceSchema},
		{Name: ToolElementGet, Description: "get element", InputSchema: idSchema},
		{Name: ToolElementCreate, Description: "create element", InputSchema: elemUpsertSchema},
		{Name: ToolElementUpdate, Description: "update element", InputSchema: elemUpsertSchema},
		{Name: ToolElementDelete, Description: "delete element", InputSchema: idSchema},
		{Name: ToolMotionLibraryList, Description: "list motions", InputSchema: traceSchema},
		{Name: ToolVoiceList, Description: "list voices", InputSchema: traceSchema},
		{Name: ToolVoiceCreate, Description: "create voice", InputSchema: voiceCreateSchema},
		{Name: ToolAudioEdit, Description: "edit audio", InputSchema: audioEditSchema},
	}
}

func requireUUIDv7(t *testing.T, raw any) {
	t.Helper()
	s, ok := raw.(string)
	if !ok || s == "" {
		t.Fatalf("expected non-empty taskTraceId string, got %#v", raw)
	}
	u, err := uuid.Parse(s)
	if err != nil || u.Version() != 7 || u.Variant() != uuid.RFC4122 {
		t.Fatalf("expected RFC 4122 UUIDv7 taskTraceId, got %q (err=%v)", s, err)
	}
}

func TestExtendedToolsElementCRUDMotionVoiceAndStagedUploads(t *testing.T) {
	t.Parallel()
	vaultStore := newTestStore(t)
	assets := staging.NewMemoryAssetStore()
	coverMeta := saveStagedPNG(t, assets, "cover.png", 1)
	secMeta := saveStagedPNG(t, assets, "angle2.png", 2)
	voiceMeta := saveStagedWAV(t, assets, "sample.wav", 3)
	cdnHost := joinLabels("p2-fdl", "klingai", "com")

	harness := newExtendedMockHarness(standardExtendedToolSchemas())
	harness.toolHandler = func(toolName string, args map[string]any, _ int) (int, any) {
		requireUUIDv7(t, args["taskTraceId"])
		switch toolName {
		case ToolElementList:
			return http.StatusOK, map[string]any{"elements": []map[string]any{{"id": "el-1", "name": "Hero"}}}
		case ToolElementGet:
			return http.StatusOK, map[string]any{"id": args["id"], "name": "Hero"}
		case ToolElementCreate:
			return http.StatusOK, map[string]any{"id": "el-created", "received": args}
		case ToolElementUpdate:
			return http.StatusOK, map[string]any{"id": args["id"], "updated": true}
		case ToolElementDelete:
			return http.StatusOK, map[string]any{"id": args["id"], "deleted": true}
		case ToolMotionLibraryList:
			return http.StatusOK, map[string]any{"motions": []map[string]any{{"id": "mot-1"}}}
		case ToolVoiceList:
			return http.StatusOK, map[string]any{"voices": []map[string]any{{"voiceId": "vc-1"}}}
		case ToolVoiceCreate:
			return http.StatusOK, map[string]any{"voiceId": "vc-created", "audioUrl": args["audioUrl"]}
		default:
			return http.StatusOK, map[string]any{"ok": true}
		}
	}

	p, err := NewProvider(t.Context(), Config{
		Accounts:        map[string]AccountConfig{"studio": {Region: RegionCN}},
		Vault:           vaultStore,
		Assets:          assets,
		JournalPath:     ":memory:",
		Transport:       harness.mcpTransport(t),
		UploadTransport: harness.uploadTransport(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	saveExtendedGrant(t, vaultStore, RegionCN, "studio", "77001", GenerationScopes, GenerationScopes)

	tools, err := p.ListAccountTools(t.Context(), "studio")
	if err != nil || len(tools) != 9 {
		t.Fatalf("ListAccountTools failed: len=%d err=%v", len(tools), err)
	}
	if harness.toolsHits.Load() != 1 {
		t.Fatalf("expected 1 tools/list call, got %d", harness.toolsHits.Load())
	}

	if _, err := p.ListElements(t.Context(), "studio"); err != nil {
		t.Fatalf("ListElements failed: %v", err)
	}
	if _, err := p.GetElement(t.Context(), "studio", "el-1"); err != nil {
		t.Fatalf("GetElement failed: %v", err)
	}
	if _, err := p.ListMotions(t.Context(), "studio"); err != nil {
		t.Fatalf("ListMotions failed: %v", err)
	}
	if _, err := p.ListVoices(t.Context(), "studio"); err != nil {
		t.Fatalf("ListVoices failed: %v", err)
	}
	if harness.toolsHits.Load() != 1 {
		t.Fatalf("expected warm tools/list cache to avoid refetch, got %d", harness.toolsHits.Load())
	}

	createdRaw, err := p.CreateElement(t.Context(), "studio", ElementUpsertParams{
		Name:             "Cyber Hero",
		Description:      "Lead character",
		Tags:             []string{"character", "sci-fi"},
		ReferenceIDs:     []string{coverMeta.AssetID, secMeta.AssetID},
		VoiceReferenceID: voiceMeta.AssetID,
	})
	if err != nil {
		t.Fatalf("CreateElement with staged references failed: %v", err)
	}
	if harness.uploadHits.Load() != 3 {
		t.Fatalf("expected 3 staged media uploads (cover, secondary, voice), got %d", harness.uploadHits.Load())
	}
	createArgs := harness.argsFor(ToolElementCreate)
	resObj, _ := createArgs["resource"].(map[string]any)
	wantPrefix := buildTestURL("https", cdnHost, "/uploaded/put/")
	if !strings.HasPrefix(resObj["cover"].(string), wantPrefix) ||
		!strings.HasPrefix(resObj["voice"].(string), wantPrefix) {
		t.Fatalf("unexpected uploaded resource URLs: %+v (raw=%s)", resObj, string(createdRaw))
	}

	if _, err := p.UpdateElement(t.Context(), "studio", ElementUpsertParams{
		ID:   "el-created",
		Name: "Cyber Hero V2",
		Resource: &ElementResource{
			Cover: buildTestURL("https", cdnHost, "/ref/cover.png"),
			Secondary: []ElementSecondaryInput{
				{Name: "side", InputType: "URL", URL: buildTestURL("https", cdnHost, "/ref/side.png")},
				{Name: "narrator", InputType: "VOICE_ID", VoiceID: "vc-1"},
			},
		},
	}); err != nil {
		t.Fatalf("UpdateElement failed: %v", err)
	}

	if _, err := p.DeleteElement(t.Context(), "studio", "el-created"); err != nil {
		t.Fatalf("DeleteElement failed: %v", err)
	}

	voiceRaw, err := p.CreateVoice(t.Context(), "studio", VoiceCreateParams{
		Name:        "Warm Narrator",
		ReferenceID: voiceMeta.AssetID,
	})
	if err != nil {
		t.Fatalf("CreateVoice with staged WAV failed: %v", err)
	}
	if !strings.Contains(string(voiceRaw), "vc-created") {
		t.Fatalf("unexpected CreateVoice response: %s", string(voiceRaw))
	}

	if _, err := p.CreateVoice(t.Context(), "studio", VoiceCreateParams{
		Name:        "Image Not Audio",
		ReferenceID: coverMeta.AssetID,
	}); !errors.Is(err, adapter.ErrInvalidSpec) {
		t.Fatalf("expected ErrInvalidSpec when passing PNG reference_id to CreateVoice, got %v", err)
	}
}

func TestExtendedToolsLiveToolsListGateAndCacheRefreshOnMiss(t *testing.T) {
	t.Parallel()
	vaultStore := newTestStore(t)
	cdnHost := joinLabels("p2-fdl", "klingai", "com")
	initialTools := []mcpclient.ToolInfo{
		{Name: ToolElementList, InputSchema: json.RawMessage(`{"type":"object","properties":{"taskTraceId":{"type":"string"}},"additionalProperties":false}`)},
	}
	harness := newExtendedMockHarness(initialTools)

	p, err := NewProvider(t.Context(), Config{
		Accounts:    map[string]AccountConfig{"gated": {Region: RegionCN}},
		Vault:       vaultStore,
		JournalPath: ":memory:",
		Transport:   harness.mcpTransport(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	saveExtendedGrant(t, vaultStore, RegionCN, "gated", "88001", GenerationScopes, GenerationScopes)

	if _, err := p.CreateVoice(t.Context(), "gated", VoiceCreateParams{
		Name: "Blocked Voice",
		URL:  buildTestURL("https", cdnHost, "/audio/sample.mp3"),
	}); !errors.Is(err, ErrToolUnavailable) {
		t.Fatalf("expected ErrToolUnavailable when voice_create absent from tools/list, got %v", err)
	}
	if harness.count(ToolVoiceCreate) != 0 {
		t.Fatalf("expected zero upstream voice_create calls when gated out, got %d", harness.count(ToolVoiceCreate))
	}
	if harness.toolsHits.Load() != 1 {
		t.Fatalf("expected single tools/list fetch on cold cache miss, got %d", harness.toolsHits.Load())
	}

	if _, err := p.SubmitAudioEdit(t.Context(), "gated", AudioEditParams{
		Model:  "kling-audio-edit-v1",
		Prompt: "clean background noise",
	}); !errors.Is(err, ErrToolUnavailable) {
		t.Fatalf("expected ErrToolUnavailable when audio_edit absent from tools/list, got %v", err)
	}
	if harness.count(ToolAudioEdit) != 0 {
		t.Fatalf("expected zero upstream audio_edit calls when gated out, got %d", harness.count(ToolAudioEdit))
	}
	if harness.toolsHits.Load() != 2 {
		t.Fatalf("expected exactly one refresh tools/list attempt on warm cache miss, got %d", harness.toolsHits.Load())
	}

	harness.setTools(standardExtendedToolSchemas())
	if _, err := p.CreateVoice(t.Context(), "gated", VoiceCreateParams{
		Name: "Newly Enabled Voice",
		URL:  buildTestURL("https", cdnHost, "/audio/sample.mp3"),
	}); err != nil {
		t.Fatalf("expected CreateVoice to succeed after single cache-miss refresh sees voice_create, got %v", err)
	}
	if harness.count(ToolVoiceCreate) != 1 {
		t.Fatalf("expected 1 voice_create call after enablement, got %d", harness.count(ToolVoiceCreate))
	}
}

func TestExtendedToolsScopeEnforcementSSRFAndSecretRedaction(t *testing.T) {
	t.Parallel()
	vaultStore := newTestStore(t)
	cdnHost := joinLabels("p2-fdl", "klingai", "com")
	globalHost := joinLabels("p16-sg", "kling", "ai")
	leakedBearer := "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.supersecretpayload.signature"
	toolsWithSecret := []mcpclient.ToolInfo{
		{
			Name:        ToolElementList,
			Description: "desc with " + leakedBearer,
			InputSchema: json.RawMessage(`{"type":"object","properties":{"taskTraceId":{"type":"string","description":"` + leakedBearer + `"}},"additionalProperties":false}`),
		},
		{Name: ToolElementCreate, InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"},"resource":{"type":"object"},"taskTraceId":{"type":"string"}}}`)},
		{Name: ToolVoiceCreate, InputSchema: json.RawMessage(`{"type":"object","properties":{"name":{"type":"string"},"url":{"type":"string"},"taskTraceId":{"type":"string"}}}`)},
		{Name: ToolAudioEdit, InputSchema: json.RawMessage(`{"type":"object","properties":{"model":{"type":"string"},"arguments":{"type":"array"},"inputs":{"type":"array"},"taskTraceId":{"type":"string"}}}`)},
	}
	harness := newExtendedMockHarness(toolsWithSecret)

	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{
			"ro-acc":     {Region: RegionCN},
			"credit-acc": {Region: RegionCN},
			"gen-acc":    {Region: RegionGlobal},
		},
		Vault:       vaultStore,
		JournalPath: ":memory:",
		Transport:   harness.mcpTransport(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	saveExtendedGrant(t, vaultStore, RegionCN, "ro-acc", "99001", ReadScopes, ReadScopes)
	saveExtendedGrant(t, vaultStore, RegionCN, "credit-acc", "99002", "account.credit.read", "account.credit.read")
	saveExtendedGrant(t, vaultStore, RegionGlobal, "gen-acc", "99003", GenerationScopes, GenerationScopes)

	listed, err := p.ListAccountTools(t.Context(), "ro-acc")
	if err != nil || len(listed) != 4 {
		t.Fatalf("read-only account should list tools: len=%d err=%v", len(listed), err)
	}
	rawListed, _ := json.Marshal(listed)
	if strings.Contains(string(rawListed), "supersecretpayload") {
		t.Fatalf("ListAccountTools leaked bearer token: %s", string(rawListed))
	}

	if _, err := p.ListElements(t.Context(), "ro-acc"); err != nil {
		t.Fatalf("read-only account with generation.read should call element_list, got %v", err)
	}
	if _, err := p.ListElements(t.Context(), "credit-acc"); !errors.Is(err, ErrAuthorizationRequired) {
		t.Fatalf("account lacking generation.read must fail with ErrAuthorizationRequired, got %v", err)
	}

	for _, call := range []func() error{
		func() error {
			_, e := p.CreateElement(t.Context(), "ro-acc", ElementUpsertParams{
				Name:     "NoPerm",
				Resource: &ElementResource{Cover: buildTestURL("https", cdnHost, "/a.png")},
			})
			return e
		},
		func() error {
			_, e := p.UpdateElement(t.Context(), "ro-acc", ElementUpsertParams{ID: "el-1", Name: "NoPerm"})
			return e
		},
		func() error {
			_, e := p.DeleteElement(t.Context(), "ro-acc", "el-1")
			return e
		},
		func() error {
			_, e := p.CreateVoice(t.Context(), "ro-acc", VoiceCreateParams{Name: "NoPerm", URL: buildTestURL("https", cdnHost, "/a.mp3")})
			return e
		},
		func() error {
			_, e := p.SubmitAudioEdit(t.Context(), "ro-acc", AudioEditParams{Model: "m", Prompt: "p"})
			return e
		},
	} {
		if err := call(); !errors.Is(err, ErrAuthorizationRequired) {
			t.Fatalf("expected ErrAuthorizationRequired on read-only account for mutating tool, got %v", err)
		}
	}

	at := string(rune(64))
	ssrfURLs := []string{
		buildTestURL("http", globalHost, "/media/a.png"),
		buildTestURL("https", "127.0.0.1", "/media/a.png"),
		buildTestURL("https", "169.254.169.254", "/latest/meta-data/"),
		buildTestURL("https", "localhost", "/media/a.png"),
		buildTestURL("https", joinLabels("internal", "local"), "/media/a.png"),
		buildTestURL("https", globalHost+":8443", "/media/a.png"),
		buildTestURL("https", "user"+at+globalHost, "/media/a.png"),
		buildTestURL("https", globalHost, "/v1/media/assets/ast_0123456789abcdef01234567"),
	}
	for _, badURL := range ssrfURLs {
		if _, err := p.CreateElement(t.Context(), "gen-acc", ElementUpsertParams{
			Name:     "BadElement",
			Resource: &ElementResource{Cover: badURL},
		}); !errors.Is(err, adapter.ErrInvalidSpec) {
			t.Fatalf("CreateElement accepted bad URL %q: %v", badURL, err)
		}
		if _, err := p.CreateVoice(t.Context(), "gen-acc", VoiceCreateParams{
			Name: "BadVoice",
			URL:  badURL,
		}); !errors.Is(err, adapter.ErrInvalidSpec) {
			t.Fatalf("CreateVoice accepted bad URL %q: %v", badURL, err)
		}
		if _, err := p.CreateVoice(t.Context(), "gen-acc", VoiceCreateParams{
			Name:      "BadArgVoice",
			Arguments: map[string]any{"sampleUrl": badURL},
		}); !errors.Is(err, adapter.ErrInvalidSpec) {
			t.Fatalf("CreateVoice accepted bad argument URL %q: %v", badURL, err)
		}
		if _, err := p.SubmitAudioEdit(t.Context(), "gen-acc", AudioEditParams{
			Model:  "kling-audio-edit-v1",
			Inputs: []AudioEditInput{{Name: "audio", InputType: "URL", URL: badURL}},
		}); !errors.Is(err, adapter.ErrInvalidSpec) {
			t.Fatalf("SubmitAudioEdit accepted bad URL %q: %v", badURL, err)
		}
	}
	if harness.count(ToolElementCreate)+harness.count(ToolVoiceCreate)+harness.count(ToolAudioEdit) != 0 {
		t.Fatal("SSRF/scope rejections must occur before any upstream mutating tool call")
	}
}

func TestMutatingExtendedToolsNeverAutoRetryAndAudioEditAntiDoubleDeduction(t *testing.T) {
	t.Parallel()
	vaultStore := newTestStore(t)
	cdnHost := joinLabels("p2-fdl", "klingai", "com")
	harness := newExtendedMockHarness(standardExtendedToolSchemas())

	p, err := NewProvider(t.Context(), Config{
		Accounts:    map[string]AccountConfig{"acc-1": {Region: RegionCN}, "acc-2": {Region: RegionCN}},
		Vault:       vaultStore,
		JournalPath: ":memory:",
		Transport:   harness.mcpTransport(t),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()

	saveExtendedGrant(t, vaultStore, RegionCN, "acc-1", "55001", GenerationScopes, GenerationScopes)
	saveExtendedGrant(t, vaultStore, RegionCN, "acc-2", "55002", GenerationScopes, GenerationScopes)

	harness.toolHandler = func(toolName string, _ map[string]any, attempt int) (int, any) {
		if toolName == ToolMotionLibraryList && attempt == 1 {
			return http.StatusNotFound, map[string]any{"error": "session expired"}
		}
		return http.StatusOK, map[string]any{"motions": []any{}}
	}
	if _, err := p.ListMotions(t.Context(), "acc-1"); err != nil {
		t.Fatalf("expected idempotent motion_library_list to recover from 404 once, got %v", err)
	}
	if harness.count(ToolMotionLibraryList) != 2 {
		t.Fatalf("expected 2 motion_library_list attempts on 404 session recovery, got %d", harness.count(ToolMotionLibraryList))
	}

	for _, mutating := range []struct {
		tool string
		fn   func() error
	}{
		{
			tool: ToolElementCreate,
			fn: func() error {
				_, e := p.CreateElement(t.Context(), "acc-1", ElementUpsertParams{
					Name:     "OnceOnly",
					Resource: &ElementResource{Cover: buildTestURL("https", cdnHost, "/c.png")},
				})
				return e
			},
		},
		{
			tool: ToolElementUpdate,
			fn: func() error {
				_, e := p.UpdateElement(t.Context(), "acc-1", ElementUpsertParams{ID: "el-1", Name: "OnceOnly"})
				return e
			},
		},
		{
			tool: ToolElementDelete,
			fn: func() error {
				_, e := p.DeleteElement(t.Context(), "acc-1", "el-1")
				return e
			},
		},
		{
			tool: ToolVoiceCreate,
			fn: func() error {
				_, e := p.CreateVoice(t.Context(), "acc-1", VoiceCreateParams{
					Name: "OnceOnly",
					URL:  buildTestURL("https", cdnHost, "/v.mp3"),
				})
				return e
			},
		},
	} {
		target := mutating.tool
		harness.toolHandler = func(toolName string, _ map[string]any, _ int) (int, any) {
			if toolName == target {
				return http.StatusNotFound, map[string]any{"error": "session expired"}
			}
			return http.StatusOK, map[string]any{}
		}
		if err := mutating.fn(); err == nil {
			t.Fatalf("expected %s 404 failure without auto-retry", target)
		}
		if got := harness.count(target); got != 1 {
			t.Fatalf("mutating tool %s auto-retried (%d calls); must be strictly 1", target, got)
		}
	}

	harness.toolHandler = func(toolName string, _ map[string]any, _ int) (int, any) {
		return http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"result": map[string]any{
				"isError": true,
				"content": []map[string]any{{"type": "text", "text": `{"code":"TASK.PointNotEnough","message":"insufficient points"}`}},
			},
		}
	}
	_, err = p.SubmitAudioEdit(t.Context(), "acc-1", AudioEditParams{
		IdempotencyKey: "ae-key-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "denoise vocal",
	})
	if !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) || !errors.Is(err, adapter.ErrCandidateIneligible) {
		t.Fatalf("expected pre-commit TASK.PointNotEnough classification, got %v", err)
	}

	harness.toolHandler = func(toolName string, args map[string]any, _ int) (int, any) {
		requireUUIDv7(t, args["taskTraceId"])
		return http.StatusOK, map[string]any{
			"generationId":    "gen-audio-edit-88",
			"creditsConsumed": 3.5,
		}
	}
	res1, err := p.SubmitAudioEdit(t.Context(), "acc-1", AudioEditParams{
		IdempotencyKey: "ae-key-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "denoise vocal",
	})
	if err != nil {
		t.Fatalf("SubmitAudioEdit commit failed: %v", err)
	}
	if res1.GenerationID != "gen-audio-edit-88" || res1.UpstreamJobID != "cn:gen-audio-edit-88" ||
		res1.CreditsConsumed == nil || *res1.CreditsConsumed != 3.5 {
		t.Fatalf("unexpected AudioEditResult: %+v", res1)
	}
	callsBeforeReplay := harness.count(ToolAudioEdit)
	res2, err := p.SubmitAudioEdit(t.Context(), "acc-1", AudioEditParams{
		IdempotencyKey: "ae-key-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "denoise vocal",
	})
	if err != nil || res2.GenerationID != "gen-audio-edit-88" || harness.count(ToolAudioEdit) != callsBeforeReplay {
		t.Fatalf("expected idempotent receipt replay without upstream call: res=%+v err=%v calls=%d", res2, err, harness.count(ToolAudioEdit))
	}

	if _, err := p.SubmitAudioEdit(t.Context(), "acc-2", AudioEditParams{
		IdempotencyKey: "ae-key-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "denoise vocal",
	}); !errors.Is(err, ErrJournalAffinity) {
		t.Fatalf("expected ErrJournalAffinity on cross-account idempotency key reuse, got %v", err)
	}

	harness.toolHandler = func(toolName string, _ map[string]any, _ int) (int, any) {
		return http.StatusInternalServerError, map[string]any{"error": "gateway upstream timeout"}
	}
	if _, err := p.SubmitAudioEdit(t.Context(), "acc-1", AudioEditParams{
		IdempotencyKey: "ae-uncertain-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "ambiguous render",
	}); !errors.Is(err, ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain on HTTP 500, got %v", err)
	}
	callsAfter500 := harness.count(ToolAudioEdit)
	if _, err := p.SubmitAudioEdit(t.Context(), "acc-1", AudioEditParams{
		IdempotencyKey: "ae-uncertain-1",
		Model:          "kling-audio-edit-v1",
		Prompt:         "ambiguous render",
	}); !errors.Is(err, ErrSubmitUncertain) {
		t.Fatalf("expected locked ErrSubmitUncertain on retry, got %v", err)
	}
	if harness.count(ToolAudioEdit) != callsAfter500 {
		t.Fatalf("uncertain_locked journal must block duplicate upstream audio_edit call")
	}
}
