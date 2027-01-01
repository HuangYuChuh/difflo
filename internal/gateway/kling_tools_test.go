package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func gwJoinHost(parts ...string) string {
	return strings.Join(parts, ".")
}

func testHTTPS(host, p string) string {
	return "https" + ":" + "//" + host + p
}

type stubKlingToolsService struct {
	lastSource     string
	lastAccountID  string
	lastTraceID    string
	lastElemCreate KlingElementCreateInput
	lastElemUpdate KlingElementUpdateInput
	lastVoice      KlingVoiceCreateInput
	lastAudioEdit  KlingAudioEditInput
	nextErr        error
	secretLeak     string
}

func (m *stubKlingToolsService) capture(ctx context.Context, accountID, traceID string) error {
	m.lastSource = RequestSourceFromContext(ctx)
	m.lastAccountID = accountID
	m.lastTraceID = traceID
	return m.nextErr
}

func (m *stubKlingToolsService) ListTools(ctx context.Context, accountID string) (KlingToolsListOutput, error) {
	if err := m.capture(ctx, accountID, ""); err != nil {
		return KlingToolsListOutput{}, err
	}
	resolved := accountID
	if resolved == "" {
		resolved = "auto-cn"
	}
	return KlingToolsListOutput{
		Provider:  "kling",
		AccountID: resolved,
		Region:    "cn",
		Tools: []KlingAccountToolView{
			{
				Name:        "element_list",
				Description: "list " + m.secretLeak,
				InputSchema: json.RawMessage(`{"type":"object","description":"` + m.secretLeak + `"}`),
			},
		},
	}, nil
}

func (m *stubKlingToolsService) ListElements(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error) {
	if err := m.capture(ctx, accountID, taskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(accountID, "auto-cn"),
		Region:    "cn",
		Tool:      "element_list",
		Result:    json.RawMessage(`{"elements":[{"id":"el-1"}]}`),
	}, nil
}

func (m *stubKlingToolsService) GetElement(ctx context.Context, accountID, elementID, taskTraceID string) (KlingToolCallOutput, error) {
	if err := m.capture(ctx, accountID, taskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(accountID, "auto-cn"),
		Region:    "cn",
		Tool:      "element_get",
		Result:    json.RawMessage(`{"id":"` + elementID + `"}`),
	}, nil
}

func (m *stubKlingToolsService) CreateElement(ctx context.Context, in KlingElementCreateInput) (KlingToolCallOutput, error) {
	m.lastElemCreate = in
	if err := m.capture(ctx, in.AccountID, in.TaskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(in.AccountID, "auto-cn"),
		Region:    "cn",
		Tool:      "element_create",
		Result:    json.RawMessage(`{"id":"el-created","note":"` + m.secretLeak + `"}`),
	}, nil
}

func (m *stubKlingToolsService) UpdateElement(ctx context.Context, in KlingElementUpdateInput) (KlingToolCallOutput, error) {
	m.lastElemUpdate = in
	if err := m.capture(ctx, in.AccountID, in.TaskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(in.AccountID, "auto-cn"),
		Region:    "cn",
		Tool:      "element_update",
		Result:    json.RawMessage(`{"id":"` + in.ElementID + `","updated":true}`),
	}, nil
}

func (m *stubKlingToolsService) DeleteElement(ctx context.Context, accountID, elementID, taskTraceID string) (KlingToolCallOutput, error) {
	if err := m.capture(ctx, accountID, taskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(accountID, "auto-cn"),
		Region:    "cn",
		Tool:      "element_delete",
		Result:    json.RawMessage(`{"id":"` + elementID + `","deleted":true}`),
	}, nil
}

func (m *stubKlingToolsService) ListMotions(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error) {
	if err := m.capture(ctx, accountID, taskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(accountID, "auto-cn"),
		Region:    "cn",
		Tool:      "motion_library_list",
		Result:    json.RawMessage(`{"motions":[{"id":"m-1"}]}`),
	}, nil
}

func (m *stubKlingToolsService) ListVoices(ctx context.Context, accountID, taskTraceID string) (KlingToolCallOutput, error) {
	if err := m.capture(ctx, accountID, taskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(accountID, "auto-cn"),
		Region:    "cn",
		Tool:      "voice_list",
		Result:    json.RawMessage(`{"voices":[{"voiceId":"v-1"}]}`),
	}, nil
}

func (m *stubKlingToolsService) CreateVoice(ctx context.Context, in KlingVoiceCreateInput) (KlingToolCallOutput, error) {
	m.lastVoice = in
	if err := m.capture(ctx, in.AccountID, in.TaskTraceID); err != nil {
		return KlingToolCallOutput{}, err
	}
	return KlingToolCallOutput{
		Provider:  "kling",
		AccountID: firstNonEmptyGatewayTest(in.AccountID, "auto-cn"),
		Region:    "cn",
		Tool:      "voice_create",
		Result:    json.RawMessage(`{"voiceId":"v-created"}`),
	}, nil
}

func (m *stubKlingToolsService) SubmitAudioEdit(ctx context.Context, in KlingAudioEditInput) (KlingAudioEditOutput, error) {
	m.lastAudioEdit = in
	if err := m.capture(ctx, in.AccountID, in.TaskTraceID); err != nil {
		return KlingAudioEditOutput{}, err
	}
	cost := 4.0
	return KlingAudioEditOutput{
		Provider:        "kling",
		AccountID:       firstNonEmptyGatewayTest(in.AccountID, "auto-cn"),
		Region:          "cn",
		GenerationID:    "gen-ae-1",
		UpstreamJobID:   "cn:gen-ae-1",
		TaskTraceID:     firstNonEmptyGatewayTest(in.TaskTraceID, "0195f000-0000-7000-8000-000000000001"),
		SubmittedAt:     time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC),
		CreditsConsumed: &cost,
		Result:          json.RawMessage(`{"generationId":"gen-ae-1","secret":"` + m.secretLeak + `"}`),
	}, nil
}

func firstNonEmptyGatewayTest(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func doKlingRequest(t *testing.T, h http.Handler, method, target, token string, body any, headers map[string]string) (*httptest.ResponseRecorder, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		switch v := body.(type) {
		case string:
			reader = strings.NewReader(v)
		default:
			b, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			reader = bytes.NewReader(b)
		}
	}
	req := httptest.NewRequest(method, target, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec, rec.Body.Bytes()
}

func TestKlingProviderRoutesAuthSubroutesStatusMappingAndRedaction(t *testing.T) {
	t.Parallel()
	const apiToken = "gw-secret-token-4b"
	rawJWT := "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.SensitiveKlingTokenPayload123.sig"

	unwired := NewServer("127.0.0.1:0", "0.2.0", WithAPIToken(apiToken))
	rec, body := doKlingRequest(t, unwired.Handler(), http.MethodGet, "/v1/providers/kling/tools", "", nil, nil)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without bearer token, got %d (%s)", rec.Code, string(body))
	}
	rec, body = doKlingRequest(t, unwired.Handler(), http.MethodGet, "/v1/providers/kling/tools", apiToken, nil, nil)
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(string(body), `"service_unavailable"`) {
		t.Fatalf("expected 503 when KlingToolsService is unwired, got %d (%s)", rec.Code, string(body))
	}

	stub := &stubKlingToolsService{secretLeak: rawJWT}
	srv := NewServer("127.0.0.1:0", "0.2.0",
		WithAPIToken(apiToken),
		WithKlingToolsService(stub),
		WithMaxBodyBytes(1024),
	)
	h := srv.Handler()
	coverURL := testHTTPS(gwJoinHost("p2-fdl", "klingai", "com"), "/cover.png")

	routes := []struct {
		name   string
		method string
		path   string
		body   any
		hdrs   map[string]string
	}{
		{"list_tools", http.MethodGet, "/v1/providers/kling/tools?account_id=studio", nil, nil},
		{"list_elements", http.MethodGet, "/v1/providers/kling/elements?account_id=studio", nil, nil},
		{"get_element", http.MethodGet, "/v1/providers/kling/elements/el-42?account_id=studio", nil, nil},
		{"create_element", http.MethodPost, "/v1/providers/kling/elements", map[string]any{
			"account_id": "studio",
			"name":       "Hero",
			"resource":   map[string]any{"cover": coverURL},
		}, nil},
		{"patch_element", http.MethodPatch, "/v1/providers/kling/elements/el-42", map[string]any{
			"account_id": "studio",
			"name":       "Hero Patched",
		}, nil},
		{"put_element", http.MethodPut, "/v1/providers/kling/elements/el-42", map[string]any{
			"id":   "el-42",
			"name": "Hero Put",
		}, nil},
		{"delete_element", http.MethodDelete, "/v1/providers/kling/elements/el-42?account_id=studio", nil, nil},
		{"list_motions", http.MethodGet, "/v1/providers/kling/motions", nil, nil},
		{"list_voices", http.MethodGet, "/v1/providers/kling/voices?account_id=studio", nil, nil},
		{"create_voice", http.MethodPost, "/v1/providers/kling/voices", map[string]any{
			"account_id":   "studio",
			"name":         "Narrator",
			"reference_id": "ast_0123456789abcdef01234567",
		}, nil},
		{"audio_edit", http.MethodPost, "/v1/providers/kling/audio-edit", map[string]any{
			"model":     "kling-audio-edit-v1",
			"arguments": []map[string]string{{"name": "mode", "value": "clean"}},
		}, map[string]string{"Idempotency-Key": "hdr-idem-1"}},
	}

	for _, tc := range routes {
		rec, body := doKlingRequest(t, h, tc.method, tc.path, apiToken, tc.body, tc.hdrs)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s (%s %s): expected 200, got %d: %s", tc.name, tc.method, tc.path, rec.Code, string(body))
		}
		if strings.Contains(string(body), "SensitiveKlingTokenPayload123") {
			t.Fatalf("%s response leaked raw JWT token: %s", tc.name, string(body))
		}
		if stub.lastSource != "api" {
			t.Fatalf("%s expected request source 'api', got %q", tc.name, stub.lastSource)
		}
	}
	if stub.lastAudioEdit.IdempotencyKey != "hdr-idem-1" || stub.lastAudioEdit.Arguments["mode"] != "clean" {
		t.Fatalf("expected Idempotency-Key header and array arguments parsed, got %+v", stub.lastAudioEdit)
	}

	rec, body = doKlingRequest(t, h, http.MethodPost, "/v1/providers/kling/elements", apiToken, `{"name":"x","unknown_field":true}`, nil)
	if rec.Code != http.StatusBadRequest || !strings.Contains(string(body), `"invalid_request"`) {
		t.Fatalf("expected 400 invalid_request on unknown JSON field, got %d (%s)", rec.Code, string(body))
	}
	rec, _ = doKlingRequest(t, h, http.MethodPatch, "/v1/providers/kling/elements/el-1", apiToken, map[string]any{"id": "el-2", "name": "x"}, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on body/path element_id mismatch, got %d", rec.Code)
	}
	rec, _ = doKlingRequest(t, h, http.MethodPost, "/v1/providers/kling/voices?account_id=a", apiToken, map[string]any{"account_id": "b", "name": "v"}, nil)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on conflicting query/body account_id, got %d", rec.Code)
	}
	rec, _ = doKlingRequest(t, h, http.MethodPost, "/v1/providers/kling/elements", apiToken, `{"name":"`+strings.Repeat("x", 2048)+`"}`, nil)
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 on oversized JSON body, got %d", rec.Code)
	}

	if _, err := ParseAudioEditArguments(json.RawMessage(`{"a":"1"} {"b":"2"}`)); err == nil {
		t.Fatal("expected ParseAudioEditArguments to reject trailing JSON tokens after object")
	}
	if _, err := ParseAudioEditArguments(json.RawMessage(`[{"name":"k","value":"1"}] []`)); err == nil {
		t.Fatal("expected ParseAudioEditArguments to reject trailing JSON tokens after array")
	}
	if _, err := ParseAudioEditArguments(json.RawMessage(`[{"name":"k","value":"1"},{"name":"k","value":"2"}]`)); err == nil {
		t.Fatal("expected ParseAudioEditArguments to reject duplicate argument names")
	}

	errorCases := []struct {
		err        error
		wantStatus int
		wantCode   string
	}{
		{ErrInvalidRequest, http.StatusBadRequest, "invalid_request"},
		{ErrKlingToolUnavailable, http.StatusForbidden, "tool_unavailable"},
		{ErrKlingAuthorizationRequired, http.StatusForbidden, "authorization_required"},
		{ErrKlingNotFound, http.StatusNotFound, "not_found"},
		{ErrKlingAccountNotFound, http.StatusNotFound, "not_found"},
		{ErrServiceUnavailable, http.StatusServiceUnavailable, "service_unavailable"},
		{ErrKlingUpstreamError, http.StatusBadGateway, "upstream_error"},
		{ErrKlingSubmitUncertain, http.StatusBadGateway, "upstream_error"},
	}
	for _, ec := range errorCases {
		stub.nextErr = joinErrWithSecret(ec.err, rawJWT)
		rec, body := doKlingRequest(t, h, http.MethodGet, "/v1/providers/kling/motions", apiToken, nil, nil)
		if rec.Code != ec.wantStatus {
			t.Fatalf("err %v: expected HTTP %d, got %d (%s)", ec.err, ec.wantStatus, rec.Code, string(body))
		}
		var parsed apiErrorResponse
		if uErr := json.Unmarshal(body, &parsed); uErr != nil {
			t.Fatalf("decode error JSON: %v", uErr)
		}
		if parsed.Error != ec.wantCode {
			t.Fatalf("err %v: expected code %q, got %q", ec.err, ec.wantCode, parsed.Error)
		}
		if strings.Contains(string(body), "SensitiveKlingTokenPayload123") {
			t.Fatalf("error response leaked raw JWT token: %s", string(body))
		}
	}
}

type wrappedSecretErr struct {
	base   error
	secret string
}

func (e wrappedSecretErr) Error() string { return e.base.Error() + ": " + e.secret }
func (e wrappedSecretErr) Unwrap() error { return e.base }

func joinErrWithSecret(base error, secret string) error {
	return wrappedSecretErr{base: base, secret: secret}
}
