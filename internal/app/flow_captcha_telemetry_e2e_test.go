package app

import (
	"context"
	"encoding/json"
	"fmt"
	"image/color"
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
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func flowUnusualActivityBody(rpcID string) []byte {
	return []byte(flowBatchExecuteBody([]any{
		"wrb.fr", rpcID, nil, nil, nil,
		[]any{3, nil, []any{[]any{"type.googleapis.com/google.rpc.ErrorInfo", []any{"PUBLIC_ERROR_UNUSUAL_ACTIVITY"}}}},
		"generic",
	}))
}

func TestFlowZeroCreditFreeRejectAndEngineRestartRecovery(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "recover_zc.db")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 40, G: 160, B: 210, A: 255})
	flowSrv, _ := startFakeFlowZeroCreditServer(t, pngBytes, false)
	capSrv, _ := startFakeYesCaptchaServer(t, "")

	key, err := config.ResolveVaultKey(tmp)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(tmp, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	seedFlowVaultSession(t, tmp, "free-zero", "free-zero@example.com")
	seedFlowVaultSession(t, tmp, "ult-recover", "ult-recover@example.com")

	caps := flow.DefaultCapabilities()
	freeLedger, err := ledger.NewSQLiteLedger(filepath.Join(tmp, "free_check.db"))
	if err != nil {
		t.Fatalf("NewSQLiteLedger free: %v", err)
	}
	defer func() { _ = freeLedger.Close() }()
	if err := freeLedger.UpsertAccount(ctx, domain.AccountState{
		ID:           "free-zero",
		Provider:     flow.ProviderName,
		Tier:         domain.FlowTierFree,
		Enabled:      true,
		Buckets:      []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true}},
		Capabilities: caps,
	}); err != nil {
		t.Fatalf("UpsertAccount free-zero: %v", err)
	}
	freeAdp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: filepath.Join(tmp, "free_check.db"),
		Accounts:    map[string]flow.AccountConfig{"free-zero": {BaseURL: flowSrv.URL, Tier: domain.FlowTierFree}},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider: flow.CaptchaProviderYesCaptcha,
			BaseURL:  capSrv.URL,
			APIKey:   "yc-free-key",
		},
	})
	if err != nil {
		t.Fatalf("flow.New free: %v", err)
	}
	defer func() { _ = freeAdp.Close() }()
	rtFree, err := Build(Config{
		Addr:     "127.0.0.1:0",
		Ledger:   freeLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: freeAdp},
	})
	if err != nil {
		t.Fatalf("Build free runtime: %v", err)
	}
	defer func() { _ = rtFree.Close(ctx) }()

	if j, subErr := submitAndWaitFlowJob(ctx, t, rtFree.Engine, domain.JobSpec{
		IdempotencyKey: "zc-free-reject",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "pebble",
	}); subErr == nil && j.Phase != domain.PhaseFailed {
		t.Fatalf("expected zero-balance Free image job to be rejected, got phase=%s code=%s", j.Phase, j.ErrorCode)
	}

	// Seed a completed flow_submit_journal entry and a persisted PhaseCommitted engine job
	// before restart, then verify Build(..., autoRecover=true) recovers it with CreditCost=0
	// and zero shadow-ledger balance drift.
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger recover: %v", err)
	}
	if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
		ID:               "ult-recover",
		Provider:         flow.ProviderName,
		Tier:             domain.FlowTierUlt,
		Enabled:          true,
		MaxConcurrency:   2,
		ImageConcurrency: 2,
		Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 5, KnownExact: true}},
		Capabilities:     caps,
	}); err != nil {
		_ = sqlLedger.Close()
		t.Fatalf("UpsertAccount ult-recover: %v", err)
	}
	_ = sqlLedger.Close()

	jnl, err := flow.OpenJournal(ctx, dbPath)
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	idemKey := "recover-ult-img-1"
	upstreamJobID := "flow_recover_job_1"
	if err := jnl.ClaimInFlight(ctx, "ult-recover", idemKey, upstreamJobID, "proj-1", "gemini-3.1-flash-image-2k"); err != nil {
		_ = jnl.Close()
		t.Fatalf("ClaimInFlight: %v", err)
	}
	if err := jnl.MarkCompleted(ctx, idemKey, upstreamJobID, []string{flowSrv.URL + "/image/recovered.png"}); err != nil {
		_ = jnl.Close()
		t.Fatalf("MarkCompleted: %v", err)
	}
	_ = jnl.Close()

	jobStore, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}
	now := time.Now().UTC()
	persistedJob := engine.Job{
		ID: "job_recover_ult_1",
		Spec: domain.JobSpec{
			IdempotencyKey: idemKey,
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image-2k",
			Prompt:         "alpine sunrise",
			Resolution:     "2k",
		},
		Phase:           domain.PhaseCommitted,
		Provider:        flow.ProviderName,
		AccountID:       "ult-recover",
		BucketKind:      domain.BucketMonthlySub,
		SubmitAttempted: true,
		Receipt: &adapter.UpstreamReceipt{
			Provider:      flow.ProviderName,
			AccountID:     "ult-recover",
			UpstreamJobID: upstreamJobID,
		},
		CreatedAt: now,
		UpdatedAt: now,
	}
	if err := jobStore.Save(ctx, persistedJob); err != nil {
		_ = jobStore.Close()
		t.Fatalf("Save: %v", err)
	}
	_ = jobStore.Close()

	recoverAdp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: dbPath,
		Accounts:    map[string]flow.AccountConfig{"ult-recover": {BaseURL: flowSrv.URL, Tier: domain.FlowTierUlt}},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider: flow.CaptchaProviderYesCaptcha,
			BaseURL:  capSrv.URL,
			APIKey:   "yc-recover-key",
		},
	})
	if err != nil {
		t.Fatalf("flow.New recover: %v", err)
	}
	defer func() { _ = recoverAdp.Close() }()

	rtRecover, err := Build(Config{
		Addr:     "127.0.0.1:0",
		DBPath:   dbPath,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: recoverAdp},
		EngineConfig: engine.Config{
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build recover runtime: %v", err)
	}
	defer func() { _ = rtRecover.Close(ctx) }()

	deadline := time.Now().Add(10 * time.Second)
	var recovered engine.Job
	for time.Now().Before(deadline) {
		got, getErr := rtRecover.Engine.Get(persistedJob.ID)
		if getErr != nil {
			t.Fatalf("Engine.Get recovered job: %v", getErr)
		}
		recovered = got
		if recovered.Phase == domain.PhaseSucceeded || recovered.Phase == domain.PhaseFailed {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if recovered.Phase != domain.PhaseSucceeded {
		t.Fatalf("recovered job phase=%s, want succeeded (code=%s msg=%s)", recovered.Phase, recovered.ErrorCode, recovered.ErrorText)
	}
	if recovered.CreditCost != 0 {
		t.Fatalf("recovered job CreditCost=%v, want 0", recovered.CreditCost)
	}

	snaps, err := rtRecover.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after recover: %v", err)
	}
	for _, s := range snaps {
		if s.ID == "ult-recover" {
			if len(s.Buckets) == 0 || s.Buckets[0].Remaining != 5 {
				t.Fatalf("ult-recover balance drifted after restart recovery: %+v, want 5", s.Buckets)
			}
		}
	}
}

func TestFlowCaptchaRetryTelemetryMultiStageExhaustionVideoAndTestPage(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "telemetry_all.db")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 15, G: 110, B: 190, A: 255})
	mp4Bytes := makeFlowTestMP4("telemetry-vid")

	var (
		refFailsRemaining      atomic.Int32
		imgFailsRemaining      atomic.Int32
		upsampleFailsRemaining atomic.Int32
		videoFailsRemaining    atomic.Int32
		alwaysFailImg          atomic.Bool
		refSeq                 atomic.Int32
		projectUUID            = uuid.NewString()
	)

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/video/") {
			w.Header().Set("Content-Type", staging.MimeMP4)
			_, _ = w.Write(mp4Bytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"333444","SNlM0e":"at-tel-1","oPEP7c":"tel@example.com"};</script></body></html>`)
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
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
		case "maseQ":
			if refFailsRemaining.Add(-1) >= 0 {
				_, _ = w.Write(flowUnusualActivityBody("maseQ"))
				return
			}
			seq := refSeq.Add(1)
			imgUUID := fmt.Sprintf("11111111-2222-4333-8444-%012d", seq)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("maseQ", []any{fmt.Sprintf("%s/image/%s", srv.URL, imgUUID), projectUUID}))))
		case "ogiZ0b":
			if alwaysFailImg.Load() || imgFailsRemaining.Add(-1) >= 0 {
				_, _ = w.Write(flowUnusualActivityBody("ogiZ0b"))
				return
			}
			imgURL := fmt.Sprintf("%s/image/gen-%s.png", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case "SPrCad":
			if upsampleFailsRemaining.Add(-1) >= 0 {
				_, _ = w.Write(flowUnusualActivityBody("SPrCad"))
				return
			}
			imgURL := fmt.Sprintf("%s/image/up-%s.png", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("SPrCad", []any{imgURL}))))
		case "YhhmEf", "eb1hJf", "nprQif", "MZZa6b":
			if videoFailsRemaining.Add(-1) >= 0 {
				_, _ = w.Write(flowUnusualActivityBody(rpcID))
				return
			}
			vidURL := fmt.Sprintf("%s/video/out-%s.mp4", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame(rpcID, []any{vidURL}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	capSrv, _ := startFakeYesCaptchaServer(t, "")
	secretKey := "yc-very-secret-telemetry-key-987654"

	key, err := config.ResolveVaultKey(tmp)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(tmp, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	seedFlowVaultSession(t, tmp, "tel-acc", "tel@example.com")

	assets := staging.NewMemoryAssetStore()
	var refIDs []string
	for i := range 3 {
		refPNG := makeFlowTestPNG(t, color.RGBA{R: uint8(30 + i*50), G: 90, B: 140, A: 255})
		meta, saveErr := assets.Save(ctx, fmt.Sprintf("ref-%d.png", i), "image/png", refPNG)
		if saveErr != nil {
			t.Fatalf("assets.Save ref %d: %v", i, saveErr)
		}
		refIDs = append(refIDs, meta.AssetID)
	}

	logStore, err := newFlowRequestLogStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("newFlowRequestLogStore: %v", err)
	}
	defer func() { _ = logStore.Close() }()

	flowAdp, err := flow.New(ctx, flow.Config{
		BaseURL:     srv.URL,
		Vault:       fv,
		AssetStore:  assets,
		JournalPath: dbPath,
		Accounts:    map[string]flow.AccountConfig{"tel-acc": {BaseURL: srv.URL, Tier: domain.FlowTierUlt}},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider: flow.CaptchaProviderYesCaptcha,
			BaseURL:  capSrv.URL,
			APIKey:   secretKey,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = flowAdp.Close() }()

	// Case 1: Concurrent reference uploads (2 retries) + image gen (1 retry) + 2k upsample (1 retry) = 4 total retries.
	refFailsRemaining.Store(2)
	imgFailsRemaining.Store(1)
	upsampleFailsRemaining.Store(1)
	prepMulti, err := flowAdp.Prepare(ctx, "tel-acc", domain.JobSpec{
		IdempotencyKey: "tel-multi-stage",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-2k",
		Prompt:         "composite studio portrait",
		Resolution:     "2k",
		ReferenceIDs:   refIDs,
	})
	if err != nil {
		t.Fatalf("Prepare multi-stage: %v", err)
	}
	if _, err := flowAdp.Submit(ctx, prepMulti); err != nil {
		t.Fatalf("Submit multi-stage: %v", err)
	}

	// Case 2: Exhausted captcha retries (3 attempts = 2 retries) records status=failed and captcha_retries=2.
	alwaysFailImg.Store(true)
	prepExhaust, err := flowAdp.Prepare(ctx, "tel-acc", domain.JobSpec{
		IdempotencyKey: "tel-exhaust",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "exhaust retries",
	})
	if err != nil {
		t.Fatalf("Prepare exhaust: %v", err)
	}
	if _, err := flowAdp.Submit(ctx, prepExhaust); err == nil {
		t.Fatalf("expected exhausted captcha retries to fail")
	}
	alwaysFailImg.Store(false)

	// Case 3: Video submission retry (1 retry) records kind=video and captcha_retries=1.
	videoFailsRemaining.Store(1)
	prepVid, err := flowAdp.Prepare(ctx, "tel-acc", domain.JobSpec{
		IdempotencyKey: "tel-video",
		Kind:           domain.MediaVideo,
		Model:          "veo-3.1-lite",
		Prompt:         "ocean waves",
	})
	if err != nil {
		t.Fatalf("Prepare video: %v", err)
	}
	if _, err := flowAdp.Submit(ctx, prepVid); err != nil {
		t.Fatalf("Submit video: %v", err)
	}

	gwSrv := gateway.NewServer("127.0.0.1:0", "test", gateway.WithFlowRequestLogService(logStore))
	rec := httptest.NewRecorder()
	gwSrv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET request-logs = %d: %s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), secretKey) {
		t.Fatalf("request logs leaked captcha API key")
	}
	var resp struct {
		Logs []gateway.FlowRequestLogView `json:"logs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode request logs: %v", err)
	}
	if len(resp.Logs) != 3 {
		t.Fatalf("expected 3 adapter logs, got %d: %+v", len(resp.Logs), resp.Logs)
	}
	// Ordered newest-first: video (1), exhaust (2), multi-stage (4).
	if resp.Logs[0].Kind != "video" || resp.Logs[0].Status != "succeeded" || resp.Logs[0].Source != "adapter" || resp.Logs[0].CaptchaRetries != 1 {
		t.Fatalf("unexpected video log[0]: %+v", resp.Logs[0])
	}
	if resp.Logs[1].Status != "failed" || resp.Logs[1].Source != "adapter" || resp.Logs[1].CaptchaRetries != 2 {
		t.Fatalf("unexpected exhausted log[1]: %+v", resp.Logs[1])
	}
	if resp.Logs[2].Model != "gemini-3.1-flash-image-2k" || resp.Logs[2].Status != "succeeded" || resp.Logs[2].Source != "adapter" || resp.Logs[2].CaptchaRetries != 4 {
		t.Fatalf("unexpected multi-stage log[2]: %+v", resp.Logs[2])
	}

	// Case 4: Web console Test Page captures exact captcha_retries=2 under source=test_page.
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	tpDir := t.TempDir()
	rtTP, err := BuildFromConfig(ctx, config.Config{
		DataDir:    tpDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: srv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   secretKey,
					BaseURL:  capSrv.URL,
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: srv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig test_page: %v", err)
	}
	defer func() { _ = rtTP.Close(ctx) }()

	h := rtTP.Gateway.Handler()
	impRec := httptest.NewRecorder()
	impBody := `{"cookies":"__Secure-OSID=osid_tel_secret_12345; SID=sid_tel_secret_67890","alias":"Tel","tier":"Ult"}`
	h.ServeHTTP(impRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(impBody)))
	if impRec.Code != http.StatusCreated {
		t.Fatalf("import test_page account = %d: %s", impRec.Code, impRec.Body.String())
	}

	imgFailsRemaining.Store(2)
	genRec := httptest.NewRecorder()
	genBody := `{"account_id":"tel@example.com","kind":"image","model":"gemini-3.1-flash-image","prompt":"golden hour meadow","aspect_ratio":"16:9","resolution":"1k"}`
	h.ServeHTTP(genRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/test-generate", strings.NewReader(genBody)))
	if genRec.Code != http.StatusAccepted {
		t.Fatalf("test-generate = %d: %s", genRec.Code, genRec.Body.String())
	}
	var created gateway.FlowTestJobView
	if err := json.Unmarshal(genRec.Body.Bytes(), &created); err != nil {
		t.Fatalf("decode test job: %v", err)
	}
	finalJob := waitForTestJob(t, h, "", created.JobID)
	if finalJob.Status != "succeeded" {
		t.Fatalf("test_page job failed: %+v", finalJob)
	}

	tpLogsRec := httptest.NewRecorder()
	h.ServeHTTP(tpLogsRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs", nil))
	if tpLogsRec.Code != http.StatusOK {
		t.Fatalf("GET test_page request-logs = %d: %s", tpLogsRec.Code, tpLogsRec.Body.String())
	}
	tpBody := tpLogsRec.Body.String()
	if strings.Contains(tpBody, secretKey) || strings.Contains(tpBody, "osid_tel_secret_12345") {
		t.Fatalf("test_page request logs leaked secret: %s", tpBody)
	}
	var tpResp struct {
		Logs []gateway.FlowRequestLogView `json:"logs"`
	}
	if err := json.Unmarshal(tpLogsRec.Body.Bytes(), &tpResp); err != nil {
		t.Fatalf("decode test_page logs: %v", err)
	}
	if len(tpResp.Logs) != 1 {
		t.Fatalf("expected 1 test_page log, got %d: %+v", len(tpResp.Logs), tpResp.Logs)
	}
	if tpResp.Logs[0].Source != "test_page" || tpResp.Logs[0].Status != "succeeded" || tpResp.Logs[0].CaptchaRetries != 2 {
		t.Fatalf("unexpected test_page log: %+v", tpResp.Logs[0])
	}
}
