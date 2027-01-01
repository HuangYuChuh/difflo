package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/mcp"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func makeFlowTestPNG(t *testing.T, c color.RGBA) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 4, 4))
	for y := 0; y < 4; y++ {
		for x := 0; x < 4; x++ {
			img.Set(x, y, c)
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

func flowBatchExecuteBody(frames ...[]any) string {
	outer, _ := json.Marshal(frames)
	return ")]}'\n\n" + fmt.Sprintf("%d\n%s\n", len(outer), string(outer))
}

func flowWRBFrame(rpcID string, payload any) []any {
	raw, _ := json.Marshal(payload)
	return []any{"wrb.fr", rpcID, string(raw), nil, nil, nil, "generic"}
}

func seedFlowVaultSession(t *testing.T, dataDir, accountID, email string) {
	t.Helper()
	key, err := config.ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	now := time.Now().UTC()
	_, _, err = flow.SaveSession(fv, flow.SessionRecord{
		Email:     email,
		AccountID: accountID,
		Cookies: []flow.StoredCookie{
			{
				Name:     "__Secure-OSID",
				Value:    "osid-test-" + accountID + "-12345",
				Domain:   "flow.google.com",
				HostOnly: true,
				Path:     "/",
				Secure:   true,
				Expires:  now.Add(24 * time.Hour).Unix(),
			},
			{
				Name:    "SID",
				Value:   "sid-test-" + accountID + "-67890",
				Domain:  ".google.com",
				Path:    "/",
				Secure:  true,
				Expires: now.Add(24 * time.Hour).Unix(),
			},
		},
	}, now)
	if err != nil {
		t.Fatalf("SaveSession: %v", err)
	}
}

func startFakeYesCaptchaServer(t *testing.T, failErrCode string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/createTask":
			if failErrCode != "" {
				_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"` + failErrCode + `","errorDescription":"simulated captcha failure"}`))
				return
			}
			_, _ = w.Write([]byte(`{"errorId":0,"taskId":"yc-task-1"}`))
		case "/getTaskResult":
			_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"yc-tok-ok-123","userAgent":"FakeChrome/136"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func startFakeFlowServer(t *testing.T, pngBytes []byte) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var projectCalls atomic.Int32
	var imageCalls atomic.Int32
	projectUUID := uuid.NewString()

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"555000","SNlM0e":"at-flow-1","oPEP7c":"flow@example.com"};</script></body></html>`))
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		switch rpcID {
		case "jHPbke":
			projectCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
		case "ogiZ0b":
			n := imageCalls.Add(1)
			imgURL := fmt.Sprintf("%s/image/out-%d.png", srv.URL, n)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case "SPrCad":
			imgURL := fmt.Sprintf("%s/image/upsampled-%s.png", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("SPrCad", []any{imgURL}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &projectCalls, &imageCalls
}

func TestFlowImageEndToEndRESTAndMCP(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "flow@example.com")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 20, G: 180, B: 90, A: 255})
	flowSrv, projectCalls, imageCalls := startFakeFlowServer(t, pngBytes)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-e2e-key-1",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Enabled:        true,
						MaxConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	// 1. REST 1K and 2K generation -> GET /v1/media/jobs/{id} -> GET /v1/media/assets/{id}
	for _, tc := range []struct {
		name string
		body string
	}{
		{
			name: "rest_1k",
			body: `{"idempotency_key":"idem-rest-1k","kind":"image","model":"gemini-3.1-flash-image","prompt":"sunrise over mountains","aspect_ratio":"16:9","resolution":"1k"}`,
		},
		{
			name: "rest_2k",
			body: `{"idempotency_key":"idem-rest-2k","kind":"image","model":"gemini-3.1-flash-image","prompt":"neon alley rain","aspect_ratio":"4:3","resolution":"2k"}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusAccepted {
				t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
			}
			var created gateway.JobRecord
			if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
				t.Fatalf("decode created job: %v", err)
			}

			finalRec := waitAppJobTerminal(t, rt, created.JobID)
			if finalRec.Phase != domain.PhaseSucceeded {
				t.Fatalf("expected succeeded job, got %+v", finalRec)
			}

			getReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+created.JobID, nil)
			getRec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(getRec, getReq)
			if getRec.Code != http.StatusOK {
				t.Fatalf("GET /v1/media/jobs got %d: %s", getRec.Code, getRec.Body.String())
			}
			var fetched gateway.JobRecord
			if err := json.Unmarshal(getRec.Body.Bytes(), &fetched); err != nil {
				t.Fatalf("decode fetched job: %v", err)
			}
			if len(fetched.MediaURLs) != 1 || !strings.Contains(fetched.MediaURLs[0], "/v1/media/assets/") {
				t.Fatalf("expected Difflo asset URL, got %+v", fetched.MediaURLs)
			}

			assetReq := httptest.NewRequest(http.MethodGet, fetched.MediaURLs[0], nil)
			assetRec := httptest.NewRecorder()
			rt.Gateway.Handler().ServeHTTP(assetRec, assetReq)
			if assetRec.Code != http.StatusOK {
				t.Fatalf("GET %s got %d", fetched.MediaURLs[0], assetRec.Code)
			}
			if !bytes.Equal(assetRec.Body.Bytes(), pngBytes) {
				t.Fatalf("asset bytes mismatch: got %d bytes, want %d", assetRec.Body.Len(), len(pngBytes))
			}
		})
	}

	// 2. MCP generate_image -> returns Difflo asset URL serving exact PNG bytes.
	mcpPayload, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      42,
		"method":  "tools/call",
		"params": map[string]any{
			"name": mcp.ToolGenerateImage,
			"arguments": map[string]any{
				"prompt":          "minimalist ceramic vase",
				"model":           "gemini-3.1-flash-image",
				"aspect_ratio":    "1:1",
				"resolution":      "1k",
				"idempotency_key": "idem-mcp-1",
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mcpReq := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(mcpPayload))
	mcpReq.Header.Set("Content-Type", "application/json")
	mcpReq.Header.Set("Accept", "application/json, text/event-stream")
	mcpRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(mcpRec, mcpReq)
	if mcpRec.Code != http.StatusOK {
		t.Fatalf("POST /mcp got %d: %s", mcpRec.Code, mcpRec.Body.String())
	}

	var mcpResp struct {
		ID     any `json:"id"`
		Result struct {
			IsError           bool `json:"isError"`
			StructuredContent struct {
				Phase     domain.JobPhase `json:"phase"`
				MediaURLs []string        `json:"media_urls"`
			} `json:"structuredContent"`
		} `json:"result"`
	}
	var lastDataLine string
	for _, line := range strings.Split(mcpRec.Body.String(), "\n") {
		if data, ok := strings.CutPrefix(strings.TrimSpace(line), "data:"); ok {
			trimmed := strings.TrimSpace(data)
			if trimmed != "" {
				lastDataLine = trimmed
			}
		}
	}
	if lastDataLine == "" {
		lastDataLine = strings.TrimSpace(mcpRec.Body.String())
	}
	if err := json.Unmarshal([]byte(lastDataLine), &mcpResp); err != nil {
		t.Fatalf("decode mcp response: %v (%s)", err, mcpRec.Body.String())
	}
	if mcpResp.Result.IsError || mcpResp.Result.StructuredContent.Phase != domain.PhaseSucceeded {
		t.Fatalf("unexpected mcp generate_image result: %s", mcpRec.Body.String())
	}
	if len(mcpResp.Result.StructuredContent.MediaURLs) != 1 || !strings.Contains(mcpResp.Result.StructuredContent.MediaURLs[0], "/v1/media/assets/") {
		t.Fatalf("expected Difflo asset URL from MCP, got %+v", mcpResp.Result.StructuredContent.MediaURLs)
	}
	mcpAssetReq := httptest.NewRequest(http.MethodGet, mcpResp.Result.StructuredContent.MediaURLs[0], nil)
	mcpAssetRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(mcpAssetRec, mcpAssetReq)
	if mcpAssetRec.Code != http.StatusOK || !bytes.Equal(mcpAssetRec.Body.Bytes(), pngBytes) {
		t.Fatalf("MCP asset download failed: status=%d len=%d", mcpAssetRec.Code, mcpAssetRec.Body.Len())
	}

	if projectCalls.Load() != 1 {
		t.Fatalf("expected Flow project created once and reused across REST+MCP, got %d", projectCalls.Load())
	}
	if imageCalls.Load() != 3 {
		t.Fatalf("expected 3 Flow image generation calls, got %d", imageCalls.Load())
	}
}

func TestFlowCaptchaFailureReturnsClearError(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "flow@example.com")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	flowSrv, _, imageCalls := startFakeFlowServer(t, pngBytes)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "ERROR_ZERO_BALANCE")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-fail-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Enabled:        true,
						MaxConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	submitted, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-captcha-fail",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "a bridge",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	finalRec := waitAppJobTerminal(t, rt, submitted.JobID)
	if finalRec.Phase != domain.PhaseFailed {
		t.Fatalf("expected failed phase, got %+v", finalRec)
	}
	if finalRec.Error == nil || finalRec.Error.Code == "submit_uncertain" {
		t.Fatalf("captcha failure must not be mislabeled as submit_uncertain: %+v", finalRec.Error)
	}
	if !strings.Contains(finalRec.Error.Message, "captcha") && !strings.Contains(finalRec.Error.Message, "ERROR_ZERO_BALANCE") {
		t.Fatalf("expected clear captcha error message, got %+v", finalRec.Error)
	}
	if imageCalls.Load() != 0 {
		t.Fatalf("expected 0 image generation calls after captcha failure, got %d", imageCalls.Load())
	}
}

func TestFlowNetworkTimeoutReturnsSubmitUncertainAndNeverResubmitsToAccount2(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)

	key := make([]byte, vault.AES256KeySize)
	for i := range key {
		key[i] = byte(i + 10)
	}
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	for _, acc := range []struct{ id, email string }{
		{"flow-1", "acc1@example.com"},
		{"flow-2", "acc2@example.com"},
	} {
		_, _, err := flow.SaveSession(v, flow.SessionRecord{
			Email:     acc.email,
			AccountID: acc.id,
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "osid-" + acc.id, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
				{Name: "SID", Value: "sid-" + acc.id, Domain: ".google.com", Path: "/", Secure: true, Expires: now.Add(time.Hour).Unix()},
			},
		}, now)
		if err != nil {
			t.Fatal(err)
		}
	}

	var acc1GenCalls atomic.Int32
	var acc2Calls atomic.Int32
	releaseHang := make(chan struct{})
	projectUUID := uuid.NewString()

	flowSrv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"101","SNlM0e":"at-1","oPEP7c":"acc1@example.com"};</script></body></html>`))
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		if rpcID == "jHPbke" {
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
			return
		}
		acc1GenCalls.Add(1)
		select {
		case <-r.Context().Done():
		case <-releaseHang:
		}
	}))
	defer func() {
		close(releaseHang)
		flowSrv1.Close()
	}()

	flowSrv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		acc2Calls.Add(1)
		http.Error(w, "account 2 must never be called", http.StatusInternalServerError)
	}))
	defer flowSrv2.Close()

	captchaSrv, _ := startFakeYesCaptchaServer(t, "")
	flowAdp, err := flow.New(ctx, flow.Config{
		Vault:              v,
		JournalPath:        dbPath,
		ImageSubmitTimeout: 120 * time.Millisecond,
		Accounts: map[string]flow.AccountConfig{
			"flow-1": {BaseURL: flowSrv1.URL},
			"flow-2": {BaseURL: flowSrv2.URL},
		},
		CaptchaConfig: &flow.YesCaptchaConfig{
			BaseURL:      captchaSrv.URL,
			APIKey:       "yc-timeout-key",
			PollInterval: time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = flowAdp.Close() }()

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	caps := flowAdp.Capabilities()
	for idx, id := range []string{"flow-1", "flow-2"} {
		if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
			ID:             id,
			Provider:       flow.ProviderName,
			Alias:          id,
			Channel:        domain.ChannelWebSession,
			Enabled:        true,
			Priority:       idx + 1,
			MaxConcurrency: 1,
			Capabilities:   caps,
			Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	rt, err := Build(Config{
		Version:  "0.2.0-test",
		DBPath:   dbPath,
		Ledger:   sqlLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: flowAdp},
		EngineConfig: engine.Config{
			PollInterval: 5 * time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	submitted, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-no-double-deduct",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "a lighthouse in storm",
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	finalRec := waitAppJobTerminal(t, rt, submitted.JobID)
	if finalRec.Phase != domain.PhaseFailed {
		t.Fatalf("expected failed phase, got %+v", finalRec)
	}
	if finalRec.Error == nil || finalRec.Error.Code != "submit_uncertain" {
		t.Fatalf("expected submit_uncertain error code, got %+v", finalRec.Error)
	}
	if acc1GenCalls.Load() != 1 {
		t.Fatalf("expected account 1 to receive 1 generation call, got %d", acc1GenCalls.Load())
	}
	if acc2Calls.Load() != 0 {
		t.Fatalf("account 2 must receive 0 upstream calls after submit timeout, got %d", acc2Calls.Load())
	}
}

func TestFlowRestartRecoveryFromSQLiteJournalWithoutUpstreamCalls(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)
	seedFlowVaultSession(t, dataDir, "flow-1", "recover@example.com")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 200, G: 80, B: 40, A: 255})
	var rpcCalls atomic.Int32
	mediaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		rpcCalls.Add(1)
		http.Error(w, "upstream flow RPC must not be called during restart recovery", http.StatusInternalServerError)
	}))
	defer mediaSrv.Close()

	captchaSrv, captchaCalls := startFakeYesCaptchaServer(t, "")

	// Pre-populate SQLite journal with a completed generation, and engine store with a non-terminal
	// SubmitAttempted job (simulating crash after Flow completed but before engine finalized).
	j, err := flow.OpenJournal(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	idemKey := "idem-restart-recover-1"
	if err := j.ClaimInFlight(ctx, "flow-1", idemKey, "flow_job_prev", uuid.NewString(), "gemini-3.1-flash-image"); err != nil {
		t.Fatalf("ClaimInFlight: %v", err)
	}
	if err := j.MarkCompleted(ctx, idemKey, "flow_job_prev", []string{mediaSrv.URL + "/image/recovered.png"}); err != nil {
		t.Fatalf("MarkCompleted: %v", err)
	}
	if err := j.Close(); err != nil {
		t.Fatalf("j.Close: %v", err)
	}

	jobStore, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	now := time.Now().UTC()
	persistedJob := engine.Job{
		ID: "job_flow_restart_1",
		Spec: domain.JobSpec{
			IdempotencyKey: idemKey,
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "recover this image",
		},
		Phase:           domain.PhaseReconciling,
		Provider:        flow.ProviderName,
		AccountID:       "flow-1",
		BucketKind:      domain.BucketMonthlySub,
		SubmitAttempted: true,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if err := jobStore.Save(ctx, persistedJob); err != nil {
		t.Fatalf("jobStore.Save: %v", err)
	}
	if err := jobStore.Close(); err != nil {
		t.Fatalf("jobStore.Close: %v", err)
	}

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: mediaSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-recover-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Enabled:        true,
						MaxConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	finalRec := waitAppJobTerminal(t, rt, persistedJob.ID)
	if finalRec.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected recovered job to succeed, got %+v", finalRec)
	}
	if len(finalRec.MediaURLs) != 1 || !strings.Contains(finalRec.MediaURLs[0], "/v1/media/assets/") {
		t.Fatalf("expected stable Difflo asset URL after recovery, got %+v", finalRec.MediaURLs)
	}
	if rpcCalls.Load() != 0 {
		t.Fatalf("expected 0 Flow RPC calls during restart recovery, got %d", rpcCalls.Load())
	}
	if captchaCalls.Load() != 0 {
		t.Fatalf("expected 0 YesCaptcha calls during restart recovery, got %d", captchaCalls.Load())
	}

	assetReq := httptest.NewRequest(http.MethodGet, finalRec.MediaURLs[0], nil)
	assetRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(assetRec, assetReq)
	if assetRec.Code != http.StatusOK || !bytes.Equal(assetRec.Body.Bytes(), pngBytes) {
		t.Fatalf("expected recovered asset bytes (status=%d, len=%d)", assetRec.Code, assetRec.Body.Len())
	}
}

func TestEngineSubmitTimeoutRaisedWhenFlowEnabled(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()

	t.Run("flow_disabled_keeps_30s", func(t *testing.T) {
		rt, err := BuildFromConfig(ctx, config.Config{
			DataDir:    t.TempDir(),
			ListenAddr: "127.0.0.1:0",
		}, BuildOptions{Version: "0.2.0-test"})
		if err != nil {
			t.Fatalf("BuildFromConfig: %v", err)
		}
		defer func() { _ = rt.Close(ctx) }()

		if got := rt.Engine.SubmitTimeout(); got != 30*time.Second {
			t.Fatalf("expected 30s SubmitTimeout when Flow disabled, got %s", got)
		}
	})

	t.Run("flow_enabled_raises_timeout_to_cover_image_and_video", func(t *testing.T) {
		rt, err := BuildFromConfig(ctx, config.Config{
			DataDir:    t.TempDir(),
			ListenAddr: "127.0.0.1:0",
			Providers: map[string]config.ProviderConfig{
				"flow": {
					Accounts: []config.AccountConfig{
						{
							ID:      "flow-1",
							Enabled: true,
							Buckets: []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 100}},
						},
					},
				},
			},
		}, BuildOptions{Version: "0.2.0-test"})
		if err != nil {
			t.Fatalf("BuildFromConfig: %v", err)
		}
		defer func() { _ = rt.Close(ctx) }()

		got := rt.Engine.SubmitTimeout()
		if got < flow.DefaultImageSubmitTimeout || got < flow.DefaultVideoSubmitTimeout || got != flow.DefaultEngineSubmitTimeout {
			t.Fatalf("expected SubmitTimeout=%s (>=300s and >=1500s) when Flow enabled, got %s", flow.DefaultEngineSubmitTimeout, got)
		}
	})
}
