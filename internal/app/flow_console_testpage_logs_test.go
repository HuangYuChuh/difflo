package app

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image/color"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func waitForTestJob(t *testing.T, h http.Handler, bearerToken, jobID string) gateway.FlowTestJobView {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		req := httptest.NewRequest(http.MethodGet, "/console/api/flow/test-jobs/"+url.PathEscape(jobID), nil)
		if bearerToken != "" {
			req.Header.Set("Authorization", "Bearer "+bearerToken)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET test job %s returned %d: %s", jobID, rec.Code, rec.Body.String())
		}
		var view gateway.FlowTestJobView
		if err := json.Unmarshal(rec.Body.Bytes(), &view); err != nil {
			t.Fatalf("decode test job view: %v", err)
		}
		if view.Status == "succeeded" || view.Status == "failed" {
			return view
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for test job %s", jobID)
	return gateway.FlowTestJobView{}
}

func startAccountTrackingFlowImageServer(t *testing.T, pngBytes []byte) (*httptest.Server, *[]string, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var usedCookies []string
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		cookieHdr := r.Header.Get("Cookie")
		if r.Method == http.MethodGet {
			email := "alice@example.com"
			if strings.Contains(cookieHdr, "osid_bob") {
				email = "bob@example.com"
			}
			_, _ = fmt.Fprintf(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"777111","SNlM0e":"at-tp-1","oPEP7c":%q};</script></body></html>`, email)
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		if len(envelope) == 0 || len(envelope[0]) == 0 || len(envelope[0][0]) == 0 {
			http.Error(w, "bad rpc", http.StatusBadRequest)
			return
		}
		rpcID, _ := envelope[0][0][0].(string)
		switch rpcID {
		case "jHPbke":
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{uuid.NewString()}))))
		case "ogiZ0b":
			mu.Lock()
			usedCookies = append(usedCookies, cookieHdr)
			mu.Unlock()
			imgURL := fmt.Sprintf("%s/image/testpage-out.png", srv.URL)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &usedCookies, &mu
}

func TestFlowConsoleTestPageImageGenerationPinnedAccountAndAssetDownload(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	ctx := t.Context()
	dataDir := t.TempDir()
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 25, G: 130, B: 95, A: 255})
	flowSrv, usedCookies, mu := startAccountTrackingFlowImageServer(t, pngBytes)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-testpage-image-key",
					BaseURL:  captchaSrv.URL,
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	h := rt.Gateway.Handler()

	// Import Alice and Bob.
	for _, imp := range []string{
		`{"cookies":"__Secure-OSID=osid_alice_111111; SID=sid_alice_111111","alias":"Alice","tier":"Plus"}`,
		`{"cookies":"__Secure-OSID=osid_bob_222222; SID=sid_bob_222222","alias":"Bob","tier":"Ultra"}`,
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(imp)))
		if rec.Code != http.StatusCreated {
			t.Fatalf("import failed (%d): %s", rec.Code, rec.Body.String())
		}
	}

	// Pin Test Page generation specifically to Bob.
	genBody := `{"account_id":"bob@example.com","kind":"image","model":"gemini-3.1-flash-image","prompt":"quiet mountain lake","aspect_ratio":"16:9","resolution":"1k"}`
	genRec := httptest.NewRecorder()
	h.ServeHTTP(genRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/test-generate", strings.NewReader(genBody)))
	if genRec.Code != http.StatusAccepted {
		t.Fatalf("test-generate expected 202, got %d: %s", genRec.Code, genRec.Body.String())
	}
	var created gateway.FlowTestJobView
	if err := json.Unmarshal(genRec.Body.Bytes(), &created); err != nil {
		t.Fatalf("unmarshal created test job: %v", err)
	}

	final := waitForTestJob(t, h, "", created.JobID)
	if final.Status != "succeeded" || len(final.Assets) != 1 {
		t.Fatalf("expected succeeded test image job with 1 asset, got %+v (err=%s)", final, final.Error)
	}
	if final.AccountID != "bob@example.com" {
		t.Fatalf("expected account bob@example.com, got %s", final.AccountID)
	}

	mu.Lock()
	if len(*usedCookies) != 1 || !strings.Contains((*usedCookies)[0], "osid_bob_222222") {
		t.Fatalf("expected upstream Flow RPC to use Bob's cookie exclusively, got %+v", *usedCookies)
	}
	mu.Unlock()

	// Asset URL is downloadable via HTTP with exact PNG bytes.
	dlRec := httptest.NewRecorder()
	h.ServeHTTP(dlRec, httptest.NewRequest(http.MethodGet, final.Assets[0].URL, nil))
	if dlRec.Code != http.StatusOK {
		t.Fatalf("GET %s expected 200, got %d", final.Assets[0].URL, dlRec.Code)
	}
	if !bytes.Equal(dlRec.Body.Bytes(), pngBytes) {
		t.Fatalf("downloaded asset bytes mismatch: got %d want %d", dlRec.Body.Len(), len(pngBytes))
	}

	// Verify asset directory contains persisted file (skipping *.lock for Windows compatibility).
	assetsDir := filepath.Join(dataDir, "assets")
	entries, err := os.ReadDir(assetsDir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", assetsDir, err)
	}
	foundFile := false
	for _, entry := range entries {
		if entry.IsDir() || strings.HasSuffix(strings.ToLower(entry.Name()), ".lock") {
			continue
		}
		foundFile = true
	}
	if !foundFile {
		t.Fatalf("expected persisted asset file in %s", assetsDir)
	}

	// Request logs recorded exactly 1 succeeded entry for Bob.
	logsRec := httptest.NewRecorder()
	h.ServeHTTP(logsRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs", nil))
	if logsRec.Code != http.StatusOK {
		t.Fatalf("GET request-logs got %d: %s", logsRec.Code, logsRec.Body.String())
	}
	var logsResp struct {
		Logs  []gateway.FlowRequestLogView `json:"logs"`
		Total int                          `json:"total"`
	}
	if err := json.Unmarshal(logsRec.Body.Bytes(), &logsResp); err != nil {
		t.Fatalf("unmarshal logs: %v", err)
	}
	if logsResp.Total != 1 || len(logsResp.Logs) != 1 {
		t.Fatalf("expected exactly 1 request log entry, got total=%d len=%d", logsResp.Total, len(logsResp.Logs))
	}
	entry := logsResp.Logs[0]
	if entry.Model != "gemini-3.1-flash-image" || entry.Account != "bob@example.com" || entry.Status != "succeeded" || entry.DurationMS < 0 {
		t.Fatalf("unexpected request log entry: %+v", entry)
	}
}

func TestFlowConsoleTestPageVideoGenerationAndExternalAuth(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	const apiToken = "external_test_page_token_998877"
	ctx := t.Context()
	dataDir := t.TempDir()
	outputMP4 := makeFlowTestMP4("testpage-video-output-bytes")
	fb := startFakeFlowVideoServer(t, outputMP4)
	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "0.0.0.0:3426",
		APIToken:   apiToken,
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: fb.srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-testpage-video-key",
					BaseURL:  captchaSrv.URL,
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: fb.srv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	h := rt.Gateway.Handler()

	// External listener rejects unauthenticated requests on Test Page & Request Logs endpoints.
	for _, path := range []string{
		"/console/api/flow/test-models",
		"/console/api/flow/test-jobs",
		"/console/api/flow/request-logs",
		"/console/assets/testpage.js",
		"/console/assets/logs.js",
	} {
		unauth := httptest.NewRecorder()
		h.ServeHTTP(unauth, httptest.NewRequest(http.MethodGet, path, nil))
		if unauth.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401 on unauthenticated GET %s, got %d", path, unauth.Code)
		}
	}

	// Import account with Bearer token.
	impReq := httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(`{"cookies":"__Secure-OSID=osid_vid_tp_112233; SID=sid_vid_tp_445566","alias":"Video Tester","tier":"Ultra","video_concurrency":2}`))
	impReq.Header.Set("Authorization", "Bearer "+apiToken)
	impRec := httptest.NewRecorder()
	h.ServeHTTP(impRec, impReq)
	if impRec.Code != http.StatusCreated {
		t.Fatalf("import video account got %d: %s", impRec.Code, impRec.Body.String())
	}

	// Start video generation with Bearer token.
	genReq := httptest.NewRequest(http.MethodPost, "/console/api/flow/test-generate", strings.NewReader(`{"account_id":"flowvid@example.com","kind":"video","model":"veo-3.1-lite","prompt":"waves on shore","aspect_ratio":"16:9","resolution":"720p","duration_sec":4}`))
	genReq.Header.Set("Authorization", "Bearer "+apiToken)
	genRec := httptest.NewRecorder()
	h.ServeHTTP(genRec, genReq)
	if genRec.Code != http.StatusAccepted {
		t.Fatalf("test-generate video expected 202, got %d: %s", genRec.Code, genRec.Body.String())
	}
	var created gateway.FlowTestJobView
	_ = json.Unmarshal(genRec.Body.Bytes(), &created)

	final := waitForTestJob(t, h, apiToken, created.JobID)
	if final.Status != "succeeded" || len(final.Assets) != 1 {
		t.Fatalf("expected succeeded video test job with 1 asset, got %+v (err=%s)", final, final.Error)
	}

	assetURL := final.Assets[0].URL
	// Asset download also enforces api_token when configured.
	unauthAsset := httptest.NewRecorder()
	h.ServeHTTP(unauthAsset, httptest.NewRequest(http.MethodGet, assetURL, nil))
	if unauthAsset.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 on unauthenticated asset download %s, got %d", assetURL, unauthAsset.Code)
	}

	authAssetReq := httptest.NewRequest(http.MethodGet, assetURL, nil)
	authAssetReq.Header.Set("Authorization", "Bearer "+apiToken)
	authAssetRec := httptest.NewRecorder()
	h.ServeHTTP(authAssetRec, authAssetReq)
	if authAssetRec.Code != http.StatusOK {
		t.Fatalf("expected 200 on authenticated asset download %s, got %d", assetURL, authAssetRec.Code)
	}
	if !bytes.Equal(authAssetRec.Body.Bytes(), outputMP4) {
		t.Fatalf("downloaded video bytes mismatch: got %d want %d", authAssetRec.Body.Len(), len(outputMP4))
	}

	// Verify request log exists with video model and succeeded status.
	logsReq := httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs?model=veo-3.1-lite", nil)
	logsReq.Header.Set("Authorization", "Bearer "+apiToken)
	logsRec := httptest.NewRecorder()
	h.ServeHTTP(logsRec, logsReq)
	if logsRec.Code != http.StatusOK {
		t.Fatalf("GET request-logs got %d: %s", logsRec.Code, logsRec.Body.String())
	}
	var logsResp struct {
		Logs  []gateway.FlowRequestLogView `json:"logs"`
		Total int                          `json:"total"`
	}
	_ = json.Unmarshal(logsRec.Body.Bytes(), &logsResp)
	if logsResp.Total != 1 || logsResp.Logs[0].Status != "succeeded" || logsResp.Logs[0].Account != "flowvid@example.com" {
		t.Fatalf("unexpected video request logs: %+v", logsResp)
	}
}

func TestFlowRequestLogsRedactionAndRolling1000Limit(t *testing.T) {
	ctx := t.Context()
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)

	store, err := newFlowRequestLogStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("newFlowRequestLogStore: %v", err)
	}
	defer func() { _ = store.Close() }()

	const (
		rawCookie   = "osid_super_secret_cookie_887766"
		rawCaptcha  = "yc_super_secret_key_554433"
		rawProxyPwd = "proxy_super_secret_pass_221100"
	)
	rawErr := fmt.Sprintf(
		"upstream failed: Cookie: __Secure-OSID=%s; api_key=%s; proxy=http://alice:%s@127.0.0.1:8080",
		rawCookie, rawCaptcha, rawProxyPwd,
	)

	_, err = store.Record(ctx, flow.RequestLogEntry{
		Model:      "gemini-3.1-flash-image",
		Account:    "alice@example.com",
		Status:     "failed",
		DurationMS: 123,
		Error:      rawErr,
		Kind:       string(domain.MediaImage),
		Source:     "adapter",
	}, rawCookie, rawCaptcha, rawProxyPwd)
	if err != nil {
		t.Fatalf("Record redacted entry: %v", err)
	}

	// Verify secrets never appear on disk in SQLite DB file (skipping *.lock).
	assertDiskFilesLeakNoSecrets(t, dataDir, rawCookie, rawCaptcha, rawProxyPwd)

	srv := gateway.NewServer("127.0.0.1:0", "0.2.0-test", gateway.WithFlowRequestLogService(store))
	h := srv.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs?account=alice%40example.com&status=failed", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET request-logs got %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, sec := range []string{rawCookie, rawCaptcha, rawProxyPwd} {
		if strings.Contains(body, sec) {
			t.Fatalf("request-logs HTTP response leaked plaintext secret %q: %s", sec, body)
		}
	}

	// Insert 1050 more entries to verify strict 1000-entry rolling cap.
	const extra = 1050
	for i := 1; i <= extra; i++ {
		if _, err := store.Record(ctx, flow.RequestLogEntry{
			Model:      fmt.Sprintf("model-%04d", i),
			Account:    "pool@example.com",
			Status:     "succeeded",
			DurationMS: int64(i),
			Kind:       string(domain.MediaImage),
			Source:     "adapter",
		}); err != nil {
			t.Fatalf("Record(%d): %v", i, err)
		}
	}

	allRec := httptest.NewRecorder()
	h.ServeHTTP(allRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs?limit=1000", nil))
	if allRec.Code != http.StatusOK {
		t.Fatalf("GET request-logs?limit=1000 got %d: %s", allRec.Code, allRec.Body.String())
	}
	var allResp struct {
		Logs       []gateway.FlowRequestLogView `json:"logs"`
		Total      int                          `json:"total"`
		MaxEntries int                          `json:"max_entries"`
	}
	if err := json.Unmarshal(allRec.Body.Bytes(), &allResp); err != nil {
		t.Fatalf("unmarshal rolling logs: %v", err)
	}
	if allResp.Total != 1000 || len(allResp.Logs) != 1000 {
		t.Fatalf("expected exactly 1000 retained entries, got total=%d len=%d", allResp.Total, len(allResp.Logs))
	}
	if allResp.Logs[0].Model != "model-1050" {
		t.Fatalf("expected newest entry to be model-1050, got %s", allResp.Logs[0].Model)
	}
	if allResp.Logs[999].Model != "model-0051" {
		t.Fatalf("expected oldest retained entry to be model-0051, got %s", allResp.Logs[999].Model)
	}
}
