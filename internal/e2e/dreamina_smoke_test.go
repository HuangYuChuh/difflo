package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcp"
)

func TestDreaminaFullStackSmoke(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	fakeBin := buildFakeDreaminaCLI(ctx, t)
	netHarness := newTestNetwork(t, 30*time.Second)

	var pngDownloads atomic.Int32
	pngMux := http.NewServeMux()
	pngMux.HandleFunc("GET /assets/", func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, ".png") {
			http.NotFound(w, r)
			return
		}
		seq := pngDownloads.Add(1)
		img := image.NewRGBA(image.Rect(0, 0, 64, 64))
		img.Set(0, 0, color.RGBA{R: uint8(seq * 40), G: 120, B: 200, A: 255})
		var buf bytes.Buffer
		if err := png.Encode(&buf, img); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "image/png")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buf.Bytes())
	})
	pngSrv := netHarness.newHTTPTestServer(t, pngMux)

	workDir := t.TempDir()
	dataDir := filepath.Join(workDir, "difflo-data")
	accountHome := filepath.Join(workDir, "dreamina-acc-home")
	const (
		accountID      = "dreamina-smoke-1"
		expectedUserID = int64(1000000000000001)
		initialCredit  = 7125.0
		costPerJob     = 6.0
	)

	rawCfg := map[string]any{
		"data_dir":    dataDir,
		"listen_addr": "127.0.0.1:0",
		"providers": map[string]any{
			"dreamina": map[string]any{
				"binary": fakeBin,
				"accounts": []map[string]any{{
					"id":               accountID,
					"alias":            "Dreamina Smoke Account",
					"enabled":          true,
					"priority":         1,
					"max_concurrency":  2,
					"home_dir":         accountHome,
					"expected_user_id": expectedUserID,
					"extra_env": map[string]string{
						"FAKE_DREAMINA_MEDIA_BASE_URL": pngSrv.URL,
						"FAKE_DREAMINA_INITIAL_CREDIT": "7125",
						"FAKE_DREAMINA_CREDIT_COST":    "6",
					},
					"buckets": []map[string]any{{
						"kind":        "monthly_sub",
						"remaining":   0,
						"known_exact": false,
					}},
				}},
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(rawCfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal difflo config: %v", err)
	}
	cfgPath := filepath.Join(workDir, "difflo.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("write difflo config: %v", err)
	}

	loadedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	rt, err := app.BuildFromConfig(ctx, loadedCfg, app.BuildOptions{
		Version:         "0.2.0-smoke",
		MediaHTTPClient: netHarness.client,
	})
	if err != nil {
		t.Fatalf("app.BuildFromConfig: %v", err)
	}
	registerRuntimeCleanup(t, rt)
	baseURL := netHarness.startRuntimeServer(ctx, t, rt)

	if rt.LedgerBackend != app.LedgerBackendSQLite {
		t.Fatalf("expected sqlite ledger backend, got %q", rt.LedgerBackend)
	}
	if !strings.HasPrefix(rt.VaultSource, "file:") {
		t.Fatalf("expected file vault source, got %q", rt.VaultSource)
	}
	if _, err := os.Stat(filepath.Join(dataDir, config.MasterKeyFileName)); err != nil {
		t.Fatalf("expected master.key created for FileVault: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dataDir, config.LedgerDBFileName)); err != nil {
		t.Fatalf("expected difflo.db created for SQLiteLedger: %v", err)
	}

	quotaInit, err := rt.Quota(ctx, true)
	if err != nil {
		t.Fatalf("rt.Quota(syncLive=true): %v", err)
	}
	if len(quotaInit.SyncResults) != 1 || quotaInit.SyncResults[0].Status != "synced" {
		t.Fatalf("expected synced quota result, got %+v", quotaInit.SyncResults)
	}
	assertSQLiteBalance(ctx, t, rt, accountID, initialCredit, 0)

	createdJob := submitRESTImageJob(ctx, t, netHarness.client, baseURL, map[string]any{
		"idempotency_key": "smoke-rest-job-1",
		"kind":            "image",
		"model":           "5.0",
		"prompt":          "sunlit porcelain vase on oak table",
		"aspect_ratio":    "1:1",
		"resolution":      "2k",
	})

	type sseResult struct {
		events []gateway.JobEvent
		err    error
	}
	sseCtx, sseCancel := context.WithCancel(ctx)
	sseConnected := make(chan struct{})
	sseDone := make(chan sseResult, 1)
	go func() {
		events, sErr := readJobSSEStream(sseCtx, netHarness.client, baseURL, createdJob.JobID, sseConnected)
		sseDone <- sseResult{events: events, err: sErr}
	}()
	var sseOut sseResult
	var joinSSE sync.Once
	awaitSSE := func() sseResult {
		joinSSE.Do(func() {
			sseOut = <-sseDone
		})
		return sseOut
	}
	t.Cleanup(func() {
		sseCancel()
		_ = awaitSSE()
	})
	<-sseConnected

	finalRESTJob := pollJobUntilSucceeded(ctx, t, netHarness.client, baseURL, createdJob.JobID, 40*time.Millisecond)
	collectedSSE := awaitSSE()
	if collectedSSE.err != nil {
		t.Fatalf("SSE stream error: %v", collectedSSE.err)
	}
	if len(collectedSSE.events) == 0 {
		t.Fatal("expected at least one SSE event")
	}
	for _, ev := range collectedSSE.events {
		if ev.JobID != createdJob.JobID || ev.Timestamp.IsZero() {
			t.Fatalf("invalid SSE event metadata: %+v", ev)
		}
	}
	lastSSE := collectedSSE.events[len(collectedSSE.events)-1]
	if lastSSE.Phase != domain.PhaseSucceeded || lastSSE.Progress != 100 || len(lastSSE.MediaURLs) != 1 {
		t.Fatalf("unexpected terminal SSE event: %+v", lastSSE)
	}
	if finalRESTJob.Provider != "dreamina" || finalRESTJob.AccountID != accountID {
		t.Fatalf("unexpected routed provider/account: %+v", finalRESTJob)
	}
	if len(finalRESTJob.MediaURLs) != 1 || finalRESTJob.MediaURLs[0] != lastSSE.MediaURLs[0] {
		t.Fatalf("REST vs SSE media URL mismatch: rest=%v sse=%v", finalRESTJob.MediaURLs, lastSSE.MediaURLs)
	}
	if !strings.Contains(finalRESTJob.MediaURLs[0], "/v1/media/assets/ast_") {
		t.Fatalf("expected persisted local asset URL, got %q", finalRESTJob.MediaURLs[0])
	}

	restPNG := downloadBytes(ctx, t, netHarness.client, finalRESTJob.MediaURLs[0])
	pngCfg := assertValidPNGBytes(t, restPNG)
	if pngCfg.Width != 64 || pngCfg.Height != 64 {
		t.Fatalf("expected 64x64 PNG, got %dx%d", pngCfg.Width, pngCfg.Height)
	}
	assertSQLiteBalance(ctx, t, rt, accountID, initialCredit-costPerJob, 1)

	mcpOut := callMCPGenerateImage(ctx, t, netHarness.client, baseURL, "smoke-mcp-job-2")
	if mcpOut.Phase != domain.PhaseSucceeded || mcpOut.Provider != "dreamina" || mcpOut.AccountID != accountID || len(mcpOut.MediaURLs) != 1 {
		t.Fatalf("unexpected MCP generate_image output: %+v", mcpOut)
	}
	if mcpOut.MediaURLs[0] == finalRESTJob.MediaURLs[0] {
		t.Fatalf("expected distinct media URL for second job, got duplicate %q", mcpOut.MediaURLs[0])
	}
	mcpPNG := downloadBytes(ctx, t, netHarness.client, mcpOut.MediaURLs[0])
	assertValidPNGBytes(t, mcpPNG)
	if got := pngDownloads.Load(); got != 2 {
		t.Fatalf("expected 2 PNG downloads from local httptest.Server, got %d", got)
	}

	assertSQLiteBalance(ctx, t, rt, accountID, initialCredit-2*costPerJob, 2)
	verifyFakeDreaminaListTask(ctx, t, fakeBin, accountHome, 2)

	quotaFinal, err := rt.Quota(ctx, true)
	if err != nil || len(quotaFinal.SyncResults) != 1 || quotaFinal.SyncResults[0].Status != "synced" {
		t.Fatalf("final rt.Quota(syncLive=true) failed: err=%v results=%+v", err, quotaFinal.SyncResults)
	}
	assertSQLiteBalance(ctx, t, rt, accountID, initialCredit-2*costPerJob, 2)
}

func assertSQLiteBalance(ctx context.Context, t *testing.T, rt *app.Runtime, accountID string, wantRemaining float64, wantDailyUsed int) {
	t.Helper()
	snaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("SQLiteLedger.Snapshot: %v", err)
	}
	acc, bucket, ok := findAccountBucket(snaps, accountID, domain.BucketMonthlySub)
	if !ok {
		t.Fatalf("account %q monthly_sub bucket not found in snapshot %+v", accountID, snaps)
	}
	if acc.ActiveSlots != 0 {
		t.Fatalf("expected active_slots == 0, got %d", acc.ActiveSlots)
	}
	if !bucket.KnownExact || bucket.Remaining != wantRemaining || bucket.DailyUsed != wantDailyUsed {
		t.Fatalf("unexpected SQLite bucket state: got remaining=%.2f known_exact=%v daily_used=%d, want remaining=%.2f daily_used=%d",
			bucket.Remaining, bucket.KnownExact, bucket.DailyUsed, wantRemaining, wantDailyUsed)
	}
}

func callMCPGenerateImage(ctx context.Context, t *testing.T, client *http.Client, baseURL, idemKey string) mcp.GenerateImageOutput {
	t.Helper()
	rpcReq := map[string]any{
		"jsonrpc": "2.0",
		"id":      102,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "generate_image",
			"arguments": map[string]any{
				"prompt":          "minimal glass sculpture on travertine plinth",
				"model":           "5.0",
				"aspect_ratio":    "1:1",
				"resolution":      "2k",
				"idempotency_key": idemKey,
			},
			"_meta": map[string]any{
				"progressToken": "tok-" + idemKey,
			},
		},
	}
	body, err := json.Marshal(rpcReq)
	if err != nil {
		t.Fatalf("marshal MCP request: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/mcp", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build POST /mcp request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")

	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /mcp failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		t.Fatalf("expected 200 OK from POST /mcp, got %d: %s", resp.StatusCode, string(raw))
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("expected text/event-stream Content-Type from /mcp, got %q", ct)
	}

	var payloads []string
	scanner := newSSEScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			payloads = append(payloads, strings.TrimPrefix(line, "data: "))
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan /mcp SSE stream: %v", err)
	}
	if len(payloads) < 2 {
		t.Fatalf("expected progress notifications plus final RPC result on /mcp, got %d event(s)", len(payloads))
	}

	for _, rawNotif := range payloads[:len(payloads)-1] {
		var notif struct {
			Method string             `json:"method"`
			Params mcp.ProgressParams `json:"params"`
		}
		if err := json.Unmarshal([]byte(rawNotif), &notif); err != nil {
			t.Fatalf("decode /mcp progress notification: %v", err)
		}
		if notif.Method != "notifications/progress" || notif.Params.ProgressToken != "tok-"+idemKey {
			t.Fatalf("unexpected /mcp progress notification: %+v", notif)
		}
	}

	var finalResp struct {
		ID     int           `json:"id"`
		Error  *mcp.RPCError `json:"error"`
		Result struct {
			StructuredContent mcp.GenerateImageOutput `json:"structuredContent"`
			IsError           bool                    `json:"isError"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(payloads[len(payloads)-1]), &finalResp); err != nil {
		t.Fatalf("decode final /mcp RPC payload: %v", err)
	}
	if finalResp.Error != nil {
		t.Fatalf("unexpected JSON-RPC error from /mcp: %+v", finalResp.Error)
	}
	if finalResp.ID != 102 || finalResp.Result.IsError {
		t.Fatalf("unexpected MCP generate_image error response: %+v", finalResp)
	}
	return finalResp.Result.StructuredContent
}
