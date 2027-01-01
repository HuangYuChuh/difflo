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
	"sync"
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

func submitAndWaitFlowJob(ctx context.Context, t *testing.T, eng *engine.Engine, spec domain.JobSpec) (engine.Job, error) {
	t.Helper()
	job, err := eng.Submit(ctx, spec)
	if err != nil {
		return engine.Job{}, err
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		cur, getErr := eng.Get(job.ID)
		if getErr != nil {
			return engine.Job{}, getErr
		}
		switch cur.Phase {
		case domain.PhaseSucceeded, domain.PhaseFailed, domain.PhaseCanceled:
			return cur, nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for job %s", job.ID)
	return engine.Job{}, nil
}

func startFakeFlowZeroCreditServer(t *testing.T, pngBytes []byte, failFirstImageGen bool) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var imgCalls atomic.Int32
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"111222","SNlM0e":"at-zc-1","oPEP7c":"ult@example.com"};</script></body></html>`)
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
			n := imgCalls.Add(1)
			if failFirstImageGen && n == 1 {
				_, _ = w.Write([]byte(flowBatchExecuteBody([]any{"wrb.fr", "ogiZ0b", nil, nil, nil, []any{3, nil, []any{[]any{"type.googleapis.com/google.rpc.ErrorInfo", []any{"PUBLIC_ERROR_UNUSUAL_ACTIVITY"}}}}, "generic"})))
				return
			}
			imgURL := fmt.Sprintf("%s/image/out-%d.png", srv.URL, n)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case "SPrCad":
			imgURL := fmt.Sprintf("%s/image/upsampled-%s.png", srv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("SPrCad", []any{imgURL}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, &imgCalls
}

func TestFlowZeroCreditSQLiteEndToEnd(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "difflo.db")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 12, G: 180, B: 220, A: 255})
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
	seedFlowVaultSession(t, tmp, "ult-zero", "ult-zero@example.com")
	seedFlowVaultSession(t, tmp, "ultra-two", "ultra-two@example.com")
	seedFlowVaultSession(t, tmp, "plus-zero", "plus-zero@example.com")

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()

	caps := flow.DefaultCapabilities()
	accounts := []domain.AccountState{
		{
			ID:               "ult-zero",
			Provider:         flow.ProviderName,
			Tier:             domain.FlowTierUlt,
			Enabled:          true,
			MaxConcurrency:   2,
			ImageConcurrency: 2,
			Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true}},
			Capabilities:     caps,
		},
		{
			ID:               "ultra-two",
			Provider:         flow.ProviderName,
			Tier:             domain.FlowTierUltra,
			Enabled:          true,
			MaxConcurrency:   2,
			ImageConcurrency: 2,
			Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 2, KnownExact: true}},
			Capabilities:     caps,
		},
	}
	for _, a := range accounts {
		if err := sqlLedger.UpsertAccount(ctx, a); err != nil {
			t.Fatalf("UpsertAccount(%s): %v", a.ID, err)
		}
	}

	flowAdp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: dbPath,
		Accounts: map[string]flow.AccountConfig{
			"ult-zero":  {BaseURL: flowSrv.URL, Tier: domain.FlowTierUlt},
			"ultra-two": {BaseURL: flowSrv.URL, Tier: domain.FlowTierUltra},
			"plus-zero": {BaseURL: flowSrv.URL, Tier: domain.FlowTierPlus},
		},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider: flow.CaptchaProviderYesCaptcha,
			BaseURL:  capSrv.URL,
			APIKey:   "yc-test-key",
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = flowAdp.Close() }()

	rt, err := Build(Config{
		Addr:     "127.0.0.1:0",
		Ledger:   sqlLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: flowAdp},
		EngineConfig: engine.Config{
			DefaultEstimatedCost: 1.0,
		},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	// 1. Concurrent 1k & 4k image jobs complete with 0 credit cost and 0 balance drift.
	var wg sync.WaitGroup
	specs := []domain.JobSpec{
		{IdempotencyKey: "zc-img-1k", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "cat", Resolution: "1k"},
		{IdempotencyKey: "zc-img-4k", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-4k", Prompt: "dog", Resolution: "4k"},
	}
	jobs := make([]engine.Job, len(specs))
	errs := make([]error, len(specs))
	for i, sp := range specs {
		wg.Add(1)
		go func(idx int, spec domain.JobSpec) {
			defer wg.Done()
			job, submitErr := submitAndWaitFlowJob(ctx, t, rt.Engine, spec)
			jobs[idx] = job
			errs[idx] = submitErr
		}(i, sp)
	}
	wg.Wait()

	for i, j := range jobs {
		if errs[i] != nil {
			t.Fatalf("job %d failed: %v", i, errs[i])
		}
		if j.Phase != domain.PhaseSucceeded {
			t.Fatalf("job %d phase=%s, want succeeded (code=%s msg=%s)", i, j.Phase, j.ErrorCode, j.ErrorText)
		}
		if j.CreditCost != 0 {
			t.Fatalf("job %d CreditCost=%v, want 0", i, j.CreditCost)
		}
		acc := j.ReportedAccounting()
		if acc == nil || acc.Status != domain.CreditOfficial || acc.Amount == nil || *acc.Amount != 0 {
			t.Fatalf("job %d unexpected accounting: %+v", i, acc)
		}
	}

	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	balByID := make(map[string]float64, len(snaps))
	for _, s := range snaps {
		if len(s.Buckets) > 0 {
			balByID[s.ID] = s.Buckets[0].Remaining
		}
	}
	if balByID["ult-zero"] != 0 {
		t.Fatalf("ult-zero drifted: got %v, want 0", balByID["ult-zero"])
	}
	if balByID["ultra-two"] != 2 {
		t.Fatalf("ultra-two drifted: got %v, want 2", balByID["ultra-two"])
	}

	// 2. Reconcile on completed Ult/Ultra image job keeps CreditCost=0, CreditCostKnown=true.
	recStatus, err := flowAdp.Reconcile(ctx, jobs[0].AccountID, jobs[0].Spec.IdempotencyKey)
	if err != nil || !recStatus.CreditCostKnown || recStatus.CreditCost != 0 {
		t.Fatalf("Reconcile expected CreditCost=0 known=true, got %+v err=%v", recStatus, err)
	}

	// 3. Zero-balance Ult cannot submit video job; Plus zero cannot submit image job.
	vidLedger, err := ledger.NewSQLiteLedger(filepath.Join(tmp, "vid_check.db"))
	if err != nil {
		t.Fatalf("NewSQLiteLedger vid: %v", err)
	}
	defer func() { _ = vidLedger.Close() }()
	_ = vidLedger.UpsertAccount(ctx, domain.AccountState{
		ID: "ult-zero", Provider: flow.ProviderName, Tier: domain.FlowTierUlt, Enabled: true,
		Buckets:      []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true}},
		Capabilities: caps,
	})
	rtReject, err := Build(Config{
		Addr:     "127.0.0.1:0",
		Ledger:   vidLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: flowAdp},
	})
	if err != nil {
		t.Fatalf("Build reject runtime: %v", err)
	}
	defer func() { _ = rtReject.Close(ctx) }()

	if j, err := submitAndWaitFlowJob(ctx, t, rtReject.Engine, domain.JobSpec{
		IdempotencyKey: "zc-vid-reject", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "wave",
	}); err == nil && j.Phase != domain.PhaseFailed {
		t.Fatalf("expected zero-balance Ult video job to be rejected, got phase=%s code=%s msg=%s", j.Phase, j.ErrorCode, j.ErrorText)
	}

	plusLedger, err := ledger.NewSQLiteLedger(filepath.Join(tmp, "plus_check.db"))
	if err != nil {
		t.Fatalf("NewSQLiteLedger plus: %v", err)
	}
	defer func() { _ = plusLedger.Close() }()
	_ = plusLedger.UpsertAccount(ctx, domain.AccountState{
		ID: "plus-zero", Provider: flow.ProviderName, Tier: domain.FlowTierPlus, Enabled: true,
		Buckets:      []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 0, KnownExact: true}},
		Capabilities: caps,
	})
	rtPlusReject, err := Build(Config{
		Addr:     "127.0.0.1:0",
		Ledger:   plusLedger,
		Adapters: map[string]adapter.ProviderAdapter{flow.ProviderName: flowAdp},
	})
	if err != nil {
		t.Fatalf("Build plus reject runtime: %v", err)
	}
	defer func() { _ = rtPlusReject.Close(ctx) }()

	if j, err := submitAndWaitFlowJob(ctx, t, rtPlusReject.Engine, domain.JobSpec{
		IdempotencyKey: "zc-plus-reject", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "leaf",
	}); err == nil && j.Phase != domain.PhaseFailed {
		t.Fatalf("expected zero-balance Plus image job to be rejected, got phase=%s code=%s msg=%s", j.Phase, j.ErrorCode, j.ErrorText)
	}
}

func TestFlowCaptchaRetryTelemetryAdapterAndAPI(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "difflo_retry.db")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 200, G: 80, B: 40, A: 255})
	flowSrv, _ := startFakeFlowZeroCreditServer(t, pngBytes, true)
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
	seedFlowVaultSession(t, tmp, "ult-retry", "ult-retry@example.com")

	logStore, err := newFlowRequestLogStore(ctx, dbPath)
	if err != nil {
		t.Fatalf("newFlowRequestLogStore: %v", err)
	}
	defer func() { _ = logStore.Close() }()

	flowAdp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: dbPath,
		Accounts: map[string]flow.AccountConfig{
			"ult-retry": {BaseURL: flowSrv.URL, Tier: domain.FlowTierUlt},
		},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider: flow.CaptchaProviderYesCaptcha,
			BaseURL:  capSrv.URL,
			APIKey:   "yc-super-secret-key",
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = flowAdp.Close() }()

	prepared, err := flowAdp.Prepare(ctx, "ult-retry", domain.JobSpec{
		IdempotencyKey: "retry-telemetry-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "sunset",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	receipt, err := flowAdp.Submit(ctx, prepared)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if !receipt.CreditCostKnown || receipt.CreditCost != 0 {
		t.Fatalf("expected CreditCost=0 known=true, got %+v", receipt)
	}

	srv := gateway.NewServer("127.0.0.1:0", "test", gateway.WithFlowRequestLogService(logStore))
	req := httptest.NewRequest(http.MethodGet, "/console/api/flow/request-logs", nil)
	rec := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET request-logs = %d: %s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, "yc-super-secret-key") {
		t.Fatalf("request logs leaked secret: %s", body)
	}
	var resp struct {
		Logs []gateway.FlowRequestLogView `json:"logs"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode request-logs: %v", err)
	}
	if len(resp.Logs) != 1 {
		t.Fatalf("expected 1 log entry, got %d", len(resp.Logs))
	}
	if resp.Logs[0].Source != "adapter" || resp.Logs[0].Status != "succeeded" || resp.Logs[0].CaptchaRetries != 1 {
		t.Fatalf("unexpected log entry: %+v", resp.Logs[0])
	}
}
