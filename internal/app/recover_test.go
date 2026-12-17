package app

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func waitAppJobTerminal(t *testing.T, rt *Runtime, jobID string) *gateway.JobRecord {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch, unsub, err := rt.JobService.SubscribeJob(ctx, jobID)
	if err != nil {
		t.Fatalf("SubscribeJob(%s): %v", jobID, err)
	}
	defer unsub()

	for range ch {
	}
	rec, err := rt.JobService.GetJob(ctx, jobID)
	if err != nil {
		t.Fatalf("GetJob(%s): %v", jobID, err)
	}
	return rec
}

func TestBuildWithSQLiteDBPathAutoRecoversCommittedAndHistoricalJobsWithoutPortBind(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "difflo-build-recover.db")

	seedLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("seed NewSQLiteLedger: %v", err)
	}
	if err := seedLedger.UpsertAccount(ctx, testAccount("acc-primary", "mockprov", 1, 50.0)); err != nil {
		t.Fatalf("UpsertAccount primary: %v", err)
	}
	if err := seedLedger.UpsertAccount(ctx, testAccount("acc-secondary", "mockprov", 2, 50.0)); err != nil {
		t.Fatalf("UpsertAccount secondary: %v", err)
	}
	if err := seedLedger.Close(); err != nil {
		t.Fatalf("seedLedger.Close: %v", err)
	}

	var rt1Submits atomic.Int32
	inFlightRunning := make(chan struct{})
	var runningOnce sync.Once

	adp1 := &controllableAdapter{
		name: "mockprov",
		submitFn: func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			n := rt1Submits.Add(1)
			if n == 1 {
				return adapter.UpstreamReceipt{
					Provider:      prepared.Provider,
					AccountID:     prepared.AccountID,
					UpstreamJobID: "up-hist-1",
				}, nil
			}
			return adapter.UpstreamReceipt{
				Provider:      prepared.Provider,
				AccountID:     prepared.AccountID,
				UpstreamJobID: "up-inflight-2",
			}, nil
		},
		pollFn: func(pollCtx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			if receipt.UpstreamJobID == "up-hist-1" {
				return adapter.UpstreamStatus{
					Phase:      domain.PhaseSucceeded,
					Progress:   100,
					MediaURLs:  []string{"/v1/media/files/hist-done.png"},
					CreditCost: 4.0,
				}, nil
			}
			select {
			case <-inFlightRunning:
				<-pollCtx.Done()
				return adapter.UpstreamStatus{}, pollCtx.Err()
			default:
				runningOnce.Do(func() { close(inFlightRunning) })
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 55}, nil
			}
		},
	}

	rt1, err := Build(Config{
		Version:  "0.1.0-test",
		DBPath:   dbPath,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": adp1},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			DefaultEstimatedCost: 5.0,
		},
	})
	if err != nil {
		t.Fatalf("Build rt1: %v", err)
	}

	postJob := func(handler http.Handler, body string) gateway.JobRecord {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/media/jobs", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST /v1/media/jobs got %d: %s", rec.Code, rec.Body.String())
		}
		var out gateway.JobRecord
		if uErr := json.Unmarshal(rec.Body.Bytes(), &out); uErr != nil {
			t.Fatalf("decode JobRecord: %v", uErr)
		}
		return out
	}

	histCreated := postJob(rt1.Gateway.Handler(), `{"idempotency_key":"idem-app-hist","kind":"image","model":"flux-pro","prompt":"historical sunrise","route_mode":"order"}`)
	histFinal := waitAppJobTerminal(t, rt1, histCreated.JobID)
	if histFinal.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected histFinal succeeded, got %+v", histFinal)
	}

	inFlightCreated := postJob(rt1.Gateway.Handler(), `{"idempotency_key":"idem-app-inflight","kind":"image","model":"flux-pro","prompt":"inflight recovery","route_mode":"order"}`)
	<-inFlightRunning

	sub1, unsub1, err := rt1.JobService.SubscribeJob(ctx, inFlightCreated.JobID)
	if err != nil {
		t.Fatalf("SubscribeJob on rt1: %v", err)
	}
	for ev := range sub1 {
		if ev.Phase == domain.PhaseRunning && ev.Progress == 55 {
			break
		}
	}
	unsub1()

	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("rt1.Close: %v", err)
	}

	var rt2Submits, rt2Prepares, rt2Reconciles, rt2SecondaryCalls atomic.Int32
	adp2 := &controllableAdapter{
		name: "mockprov",
		prepareFn: func(_ context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			rt2Prepares.Add(1)
			if accountID == "acc-secondary" {
				rt2SecondaryCalls.Add(1)
			}
			return adapter.PreparedPayload{Provider: "mockprov", AccountID: accountID}, nil
		},
		submitFn: func(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
			rt2Submits.Add(1)
			if prepared.AccountID == "acc-secondary" {
				rt2SecondaryCalls.Add(1)
			}
			return adapter.UpstreamReceipt{Provider: "mockprov", AccountID: prepared.AccountID, UpstreamJobID: "unexpected"}, nil
		},
		reconFn: func(_ context.Context, accountID string, idemKey string) (adapter.UpstreamStatus, error) {
			rt2Reconciles.Add(1)
			if accountID == "acc-secondary" {
				rt2SecondaryCalls.Add(1)
			}
			if accountID != "acc-primary" || idemKey != "idem-app-inflight" {
				t.Errorf("unexpected Reconcile(%q, %q)", accountID, idemKey)
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/recovered-inflight.png"},
				CreditCost: 6.0,
			}, nil
		},
	}

	rt2, err := Build(Config{
		Version:  "0.1.0-test",
		DBPath:   dbPath,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": adp2},
		EngineConfig: engine.Config{
			PollInterval:         2 * time.Millisecond,
			DefaultEstimatedCost: 5.0,
		},
	})
	if err != nil {
		t.Fatalf("Build rt2: %v", err)
	}
	defer func() {
		if cErr := rt2.Close(ctx); cErr != nil {
			t.Fatalf("rt2.Close: %v", cErr)
		}
	}()

	recoveredFinal := waitAppJobTerminal(t, rt2, inFlightCreated.JobID)
	if recoveredFinal.Phase != domain.PhaseSucceeded || len(recoveredFinal.MediaURLs) != 1 || recoveredFinal.MediaURLs[0] != "/v1/media/files/recovered-inflight.png" {
		t.Fatalf("unexpected recoveredFinal: %+v", recoveredFinal)
	}

	if rt2Submits.Load() != 0 || rt2Prepares.Load() != 0 || rt2Reconciles.Load() != 1 || rt2SecondaryCalls.Load() != 0 {
		t.Fatalf("zero-double-deduction violated in rt2: prepares=%d submits=%d reconciles=%d secondary=%d",
			rt2Prepares.Load(), rt2Submits.Load(), rt2Reconciles.Load(), rt2SecondaryCalls.Load())
	}

	getHistReq := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+histCreated.JobID, nil)
	getHistRec := httptest.NewRecorder()
	rt2.Gateway.Handler().ServeHTTP(getHistRec, getHistReq)
	if getHistRec.Code != http.StatusOK {
		t.Fatalf("GET historical job after restart got %d: %s", getHistRec.Code, getHistRec.Body.String())
	}
	var gotHist gateway.JobRecord
	if err := json.Unmarshal(getHistRec.Body.Bytes(), &gotHist); err != nil {
		t.Fatalf("decode historical GET: %v", err)
	}
	if gotHist.JobID != histCreated.JobID || gotHist.Phase != domain.PhaseSucceeded {
		t.Fatalf("unexpected historical GET payload: %+v", gotHist)
	}

	dedupHist := postJob(rt2.Gateway.Handler(), `{"idempotency_key":"idem-app-hist","kind":"image","model":"flux-pro","prompt":"historical sunrise","route_mode":"order"}`)
	if dedupHist.JobID != histCreated.JobID {
		t.Fatalf("expected idempotent dedup for idem-app-hist -> %s, got %s", histCreated.JobID, dedupHist.JobID)
	}
	dedupRecovered := postJob(rt2.Gateway.Handler(), `{"idempotency_key":"idem-app-inflight","kind":"image","model":"flux-pro","prompt":"inflight recovery","route_mode":"order"}`)
	if dedupRecovered.JobID != inFlightCreated.JobID {
		t.Fatalf("expected idempotent dedup for idem-app-inflight -> %s, got %s", inFlightCreated.JobID, dedupRecovered.JobID)
	}

	snaps, err := rt2.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("rt2.Ledger.Snapshot: %v", err)
	}
	for _, s := range snaps {
		if s.ID == "acc-primary" {
			if s.ActiveSlots != 0 || s.Buckets[0].Remaining != 40.0 || s.Buckets[0].DailyUsed != 2 {
				t.Fatalf("expected acc-primary ActiveSlots=0 Remaining=40.0 DailyUsed=2, got %+v", s)
			}
		}
		if s.ID == "acc-secondary" {
			if s.ActiveSlots != 0 || s.Buckets[0].Remaining != 50.0 {
				t.Fatalf("expected acc-secondary untouched at 50.0, got %+v", s)
			}
		}
	}
}


func makeValidPNGBytes(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 16, 16))
	img.Set(0, 0, color.RGBA{R: 40, G: 180, B: 240, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode test png: %v", err)
	}
	return buf.Bytes()
}

func TestBuildFromConfigSQLiteRestartRecoversAfterAccountUpsertWithoutPortBind(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX shell script fake CLI test runs on Unix/macOS")
	}
	t.Setenv(config.MasterKeyEnvVar, "")

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	dataDir := filepath.Join(tmpDir, "difflo-data")
	acc1Home := filepath.Join(tmpDir, "acc1-home")
	acc2Home := filepath.Join(tmpDir, "acc2-home")
	if err := os.MkdirAll(acc1Home, 0o700); err != nil {
		t.Fatalf("mkdir acc1Home: %v", err)
	}
	if err := os.MkdirAll(acc2Home, 0o700); err != nil {
		t.Fatalf("mkdir acc2Home: %v", err)
	}

	submitCounterFile := filepath.Join(tmpDir, "submit.count")
	modeFile := filepath.Join(tmpDir, "cli.mode")
	if err := os.WriteFile(modeFile, []byte("block_poll"), 0o600); err != nil {
		t.Fatalf("write modeFile: %v", err)
	}

	upstreamPNGURL := "https://cdn.difflo.test/out.png"
	scriptPath := filepath.Join(tmpDir, "fake-dreamina.sh")
	scriptBody := `#!/bin/sh
cmd="$1"
shift
case "$cmd" in
  user_credit)
    echo '{"total_credit":100,"user_id":1001,"user_name":"test","vip_level":"pro"}'
    ;;
  text2image)
    cnt=0
    if [ -f "` + submitCounterFile + `" ]; then
      cnt=$(cat "` + submitCounterFile + `")
    fi
    cnt=$((cnt + 1))
    printf "%s" "$cnt" > "` + submitCounterFile + `"
    printf '{"submit_id":"sub-%s"}\n' "$cnt"
    ;;
  list_task)
    echo '[{"submit_id":"sub-1","gen_task_type":"text2image","gen_status":"success","fail_reason":"","commerce_info":{"credit_count":6}}]'
    ;;
  query_result)
    mode=$(cat "` + modeFile + `")
    if [ "$mode" = "block_poll" ]; then
      sleep 30
      exit 1
    fi
    echo '{"submit_id":"sub-1","gen_status":"success","fail_reason":"","result_json":{"images":[{"item_id":"1","image_url":"` + upstreamPNGURL + `","width":16,"height":16}],"videos":[]},"credit_count":6,"queue_info":{"queue_idx":0,"queue_status":"Finish","queue_length":0}}'
    ;;
  *)
    exit 2
    ;;
esac
`
	if err := os.WriteFile(scriptPath, []byte(scriptBody), 0o755); err != nil {
		t.Fatalf("write fake-dreamina.sh: %v", err)
	}

	pngBytes := makeValidPNGBytes(t)
	mediaClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": []string{"image/png"}},
				Body:       io.NopCloser(bytes.NewReader(pngBytes)),
				Request:    req,
			}, nil
		}),
	}

	cfg1 := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:3426",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Binary: scriptPath,
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-acc-1",
						Enabled:        true,
						Priority:       1,
						MaxConcurrency: 2,
						HomeDir:        acc1Home,
						ExpectedUserID: 1001,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt1, err := BuildFromConfig(ctx, cfg1, BuildOptions{
		Version:         "0.2.0-test",
		MediaHTTPClient: mediaClient,
	})
	if err != nil {
		t.Fatalf("BuildFromConfig rt1: %v", err)
	}

	committedRec, err := rt1.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-cfg-committed",
		Kind:           domain.MediaImage,
		Model:          "5.0",
		Prompt:         "ink mountain across restart",
		Resolution:     "2k",
	})
	if err != nil {
		t.Fatalf("SubmitJob committedRec: %v", err)
	}

	sub1, unsub1, err := rt1.JobService.SubscribeJob(ctx, committedRec.JobID)
	if err != nil {
		t.Fatalf("SubscribeJob rt1: %v", err)
	}
	for ev := range sub1 {
		if ev.Phase == domain.PhaseCommitted || ev.Phase == domain.PhaseRunning {
			break
		}
	}
	unsub1()

	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("rt1.Close: %v", err)
	}

	dbPath := filepath.Join(dataDir, config.LedgerDBFileName)
	seedStore, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("open seedStore: %v", err)
	}
	now := time.Now().UTC()
	if err := seedStore.Save(ctx, engine.Job{
		ID: "job-seeded-queued-before-upsert",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-cfg-queued",
			Kind:           domain.MediaImage,
			Model:          "5.0",
			Prompt:         "queued job requiring newly upserted account",
			Resolution:     "2k",
		},
		Phase:     domain.PhaseQueued,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("seed queued job: %v", err)
	}
	if err := seedStore.Close(); err != nil {
		t.Fatalf("seedStore.Close: %v", err)
	}

	if err := os.WriteFile(modeFile, []byte("succeed"), 0o600); err != nil {
		t.Fatalf("switch modeFile to succeed: %v", err)
	}

	cfg2 := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:3426",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Binary: scriptPath,
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-acc-1",
						Enabled:        false,
						Priority:       1,
						MaxConcurrency: 2,
						HomeDir:        acc1Home,
						ExpectedUserID: 1001,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
					{
						ID:             "dreamina-acc-2",
						Enabled:        true,
						Priority:       2,
						MaxConcurrency: 2,
						HomeDir:        acc2Home,
						ExpectedUserID: 1001,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 80, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt2, err := BuildFromConfig(ctx, cfg2, BuildOptions{
		Version:         "0.2.0-test",
		MediaHTTPClient: mediaClient,
	})
	if err != nil {
		t.Fatalf("BuildFromConfig rt2: %v", err)
	}
	defer func() {
		if cErr := rt2.Close(ctx); cErr != nil {
			t.Fatalf("rt2.Close: %v", cErr)
		}
	}()

	finalCommitted := waitAppJobTerminal(t, rt2, committedRec.JobID)
	if finalCommitted.Phase != domain.PhaseSucceeded || finalCommitted.AccountID != "dreamina-acc-1" {
		t.Fatalf("expected committedRec to reconcile on dreamina-acc-1 and succeed, got %+v", finalCommitted)
	}
	if len(finalCommitted.MediaURLs) != 1 || !strings.Contains(finalCommitted.MediaURLs[0], "/v1/media/assets/ast_") {
		t.Fatalf("expected persisted local asset URL on recovered job, got %+v", finalCommitted.MediaURLs)
	}

	finalQueued := waitAppJobTerminal(t, rt2, "job-seeded-queued-before-upsert")
	if finalQueued.Phase != domain.PhaseSucceeded || finalQueued.AccountID != "dreamina-acc-2" {
		t.Fatalf("expected queued job to route to newly upserted dreamina-acc-2 after UpsertAccount, got %+v", finalQueued)
	}

	rawSubmitCount, err := os.ReadFile(submitCounterFile)
	if err != nil {
		t.Fatalf("read submitCounterFile: %v", err)
	}
	if strings.TrimSpace(string(rawSubmitCount)) != "2" {
		t.Fatalf("expected exactly 2 total upstream text2image submits (no double deduction), got %q", string(rawSubmitCount))
	}

	idx := strings.Index(finalCommitted.MediaURLs[0], "/v1/media/assets/")
	if idx < 0 {
		t.Fatalf("missing /v1/media/assets/ path in %q", finalCommitted.MediaURLs[0])
	}
	assetPath := finalCommitted.MediaURLs[0][idx:]
	assetReq := httptest.NewRequest(http.MethodGet, assetPath, nil)
	assetRec := httptest.NewRecorder()
	rt2.Gateway.Handler().ServeHTTP(assetRec, assetReq)
	if assetRec.Code != http.StatusOK || !bytes.Equal(assetRec.Body.Bytes(), pngBytes) {
		t.Fatalf("GET persisted asset %s failed: code=%d len=%d", assetPath, assetRec.Code, assetRec.Body.Len())
	}

	snaps, err := rt2.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("rt2.Ledger.Snapshot: %v", err)
	}
	var checked int
	for _, s := range snaps {
		switch s.ID {
		case "dreamina-acc-1":
			checked++
			if s.ActiveSlots != 0 || s.Buckets[0].Remaining != 94.0 || s.Buckets[0].DailyUsed != 1 {
				t.Fatalf("dreamina-acc-1 credit conservation violated across BuildFromConfig restart: %+v", s)
			}
		case "dreamina-acc-2":
			checked++
			if s.ActiveSlots != 0 || s.Buckets[0].Remaining != 74.0 || s.Buckets[0].DailyUsed != 1 {
				t.Fatalf("dreamina-acc-2 unexpected ledger state: %+v", s)
			}
		}
	}
	if checked != 2 {
		t.Fatalf("expected both dreamina-acc-1 and dreamina-acc-2 in snapshot, got %+v", snaps)
	}
}
