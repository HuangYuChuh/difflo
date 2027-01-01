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
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func TestFlowTransientThrottleSQLiteConsoleAndQuotaSyncE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	var (
		genCalls   atomic.Int32
		quotaCalls atomic.Int32
	)
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"111222","SNlM0e":"at-th-1","oPEP7c":"throttle@example.com"};</script></body></html>`)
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
			genCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody([]any{
				"wrb.fr",
				"ogiZ0b",
				nil,
				nil,
				nil,
				[]any{8, nil, []any{[]any{"type.googleapis.com/google.rpc.ErrorInfo", []any{"PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}}}},
				"generic",
			})))
		case "nzlxg":
			quotaCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{420, "PAYGATE_TIER_TWO", nil, nil, nil, nil, time.Now().Add(24 * time.Hour).Unix()}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(flowSrv.Close)

	capSrv, _ := startFakeYesCaptchaServer(t, "")
	seedFlowVaultSession(t, dataDir, "flow-throttle-e2e", "throttle@example.com")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			flow.ProviderName: {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-throttle-e2e-key",
					BaseURL:  capSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:               "flow-throttle-e2e",
						Alias:            "throttle-e2e",
						Channel:          domain.ChannelWebSession,
						Tier:             "Ult",
						Enabled:          true,
						MaxConcurrency:   4,
						ImageConcurrency: 4,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 420, KnownExact: true},
						},
					},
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

	job, err := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
		IdempotencyKey: "flow-throttle-e2e-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "sunset mountain",
	})
	if err != nil {
		t.Fatalf("submitAndWaitFlowJob: %v", err)
	}
	if job.Phase != domain.PhaseFailed || job.ErrorCode != "flow_rate_limited" {
		t.Fatalf("expected PhaseFailed/flow_rate_limited, got phase=%s code=%q text=%q", job.Phase, job.ErrorCode, job.ErrorText)
	}
	if !strings.Contains(job.ErrorText, "PUBLIC_ERROR_USER_REQUESTS_THROTTLED") {
		t.Fatalf("expected sanitized upstream throttle detail in job error, got %q", job.ErrorText)
	}
	if genCalls.Load() != 1 {
		t.Fatalf("expected single upstream generate attempt without double submission, got %d", genCalls.Load())
	}

	snaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snaps) != 1 || !snaps[0].Enabled || snaps[0].ConsecutiveFailures != 0 || !snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil == nil {
		t.Fatalf("expected account enabled in timed cooldown with RequiresProbe=true, got %+v", snaps)
	}

	listRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/accounts = %d: %s", listRec.Code, listRec.Body.String())
	}
	var listed struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatalf("unmarshal accounts list: %v", err)
	}
	if len(listed.Accounts) != 1 || listed.Accounts[0].Status != gateway.FlowStatusCooldown || !listed.Accounts[0].Enabled {
		t.Fatalf("expected console status=cooldown and enabled=true, got %+v", listed.Accounts)
	}

	syncReport := rt.SyncQuotas(ctx)
	if len(syncReport) != 1 || syncReport[0].Status != "synced" {
		t.Fatalf("expected quota sync to continue while account is in cooldown, got %+v", syncReport)
	}
	if quotaCalls.Load() < 1 {
		t.Fatalf("expected upstream quota RPC to run during cooldown, got %d calls", quotaCalls.Load())
	}
}

func TestFlowAspectRatiosAndAtomicProbeFailFastE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 40, G: 120, B: 200, A: 255})

	var (
		genCalls     atomic.Int32
		gateProbe    atomic.Bool
		probeOnce    sync.Once
		probeEntered = make(chan struct{})
		releaseProbe = make(chan struct{})
	)
	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"333444","SNlM0e":"at-gate-1","oPEP7c":"gate@example.com"};</script></body></html>`)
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
			genCalls.Add(1)
			if gateProbe.Load() {
				probeOnce.Do(func() { close(probeEntered) })
				<-releaseProbe
			}
			imgURL := flowSrv.URL + "/image/out.png"
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case "nzlxg":
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{500, "PAYGATE_TIER_TIER1P5", nil, nil, nil, nil, time.Now().Add(24 * time.Hour).Unix()}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(flowSrv.Close)

	capSrv, capCalls := startFakeYesCaptchaServer(t, "")
	seedFlowVaultSession(t, dataDir, "flow-gate-e2e", "gate@example.com")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			flow.ProviderName: {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-gate-e2e-key",
					BaseURL:  capSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:               "flow-gate-e2e",
						Alias:            "gate-e2e",
						Channel:          domain.ChannelWebSession,
						Tier:             "Ultra",
						Enabled:          true,
						MaxConcurrency:   4,
						ImageConcurrency: 4,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true},
						},
					},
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
	wantSupported := []string{"1:1", "3:4", "4:3", "9:16", "16:9", "2:3", "3:2", "4:5", "5:4", "21:9", "1:4", "4:1"}
	removedRatios := []string{"1:8", "8:1"}
	resolutions := []string{"1k", "2k", "4k", "8k"}

	// 1. Web Console test-models catalog excludes 1:8 and 8:1 and lists all 12 supported ratios.
	catRec := httptest.NewRecorder()
	h.ServeHTTP(catRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/test-models", nil))
	if catRec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/test-models = %d: %s", catRec.Code, catRec.Body.String())
	}
	var cat gateway.FlowTestModelsCatalog
	if err := json.Unmarshal(catRec.Body.Bytes(), &cat); err != nil {
		t.Fatalf("unmarshal test-models: %v", err)
	}
	if len(cat.ImageAspectRatios) != len(wantSupported) {
		t.Fatalf("expected %d image aspect ratios, got %d: %v", len(wantSupported), len(cat.ImageAspectRatios), cat.ImageAspectRatios)
	}
	for _, bad := range removedRatios {
		if slices.Contains(cat.ImageAspectRatios, bad) {
			t.Fatalf("test-models catalog must exclude %q, got %v", bad, cat.ImageAspectRatios)
		}
	}

	// 2. Removed ratios (1:8, 8:1) fail fast across 1k/2k/4k/8k in /v1/media/quote and job submission with 0 upstream or captcha calls.
	baseCapCalls := capCalls.Load()
	for _, bad := range removedRatios {
		for _, res := range resolutions {
			qBody := fmt.Sprintf(`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"strip","aspect_ratio":%q,"resolution":%q}`, bad, res)
			qRec := httptest.NewRecorder()
			h.ServeHTTP(qRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(qBody)))
			if qRec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("quote %s@%s expected 422, got %d: %s", bad, res, qRec.Code, qRec.Body.String())
			}

			job, err := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
				IdempotencyKey: fmt.Sprintf("reject-%s-%s", bad, res),
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image",
				Prompt:         "strip",
				AspectRatio:    bad,
				Resolution:     res,
			})
			if err != nil {
				t.Fatalf("submitAndWaitFlowJob(%s@%s): %v", bad, res, err)
			}
			if job.Phase != domain.PhaseFailed || job.ErrorCode != "no_eligible_account" {
				t.Fatalf("job %s@%s expected failed/no_eligible_account, got phase=%s code=%q", bad, res, job.Phase, job.ErrorCode)
			}
		}
	}
	if genCalls.Load() != 0 || capCalls.Load() != baseCapCalls {
		t.Fatalf("expected 0 upstream Flow calls and 0 captcha calls for rejected ratios, got flow=%d captchaDelta=%d", genCalls.Load(), capCalls.Load()-baseCapCalls)
	}

	// 3. Remaining 12 supported ratios pass /v1/media/quote.
	for _, ratio := range wantSupported {
		qBody := fmt.Sprintf(`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"valid","aspect_ratio":%q,"resolution":"2k"}`, ratio)
		qRec := httptest.NewRecorder()
		h.ServeHTTP(qRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(qBody)))
		if qRec.Code != http.StatusOK {
			t.Fatalf("quote %s expected 200, got %d: %s", ratio, qRec.Code, qRec.Body.String())
		}
	}

	// 4. Active cooldown fails fast with no_eligible_account; cooldown-expired burst admits strictly 1 probe while concurrent arrivals fail fast.
	if err := rt.Ledger.MarkCooldown(ctx, "flow-gate-e2e", 80*time.Millisecond, "throttled"); err != nil {
		t.Fatalf("MarkCooldown: %v", err)
	}
	coolJob, err := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
		IdempotencyKey: "during-cooldown",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "during cooldown",
	})
	if err != nil {
		t.Fatalf("during-cooldown submit: %v", err)
	}
	if coolJob.Phase != domain.PhaseFailed || coolJob.ErrorCode != "no_eligible_account" || genCalls.Load() != 0 {
		t.Fatalf("expected fast fail no_eligible_account during cooldown with 0 upstream calls, got phase=%s code=%q calls=%d", coolJob.Phase, coolJob.ErrorCode, genCalls.Load())
	}

	time.Sleep(110 * time.Millisecond)
	gateProbe.Store(true)

	const burst = 8
	type jobOutcome struct {
		phase domain.JobPhase
		code  string
		err   error
	}
	outcomes := make(chan jobOutcome, burst)
	startBurst := make(chan struct{})
	var readyWG sync.WaitGroup
	readyWG.Add(burst)
	for i := 0; i < burst; i++ {
		go func(idx int) {
			readyWG.Done()
			<-startBurst
			j, jErr := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
				IdempotencyKey: fmt.Sprintf("probe-burst-%d", idx),
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image",
				Prompt:         "probe race",
			})
			outcomes <- jobOutcome{phase: j.Phase, code: j.ErrorCode, err: jErr}
		}(i)
	}
	readyWG.Wait()
	close(startBurst)

	select {
	case <-probeEntered:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for single winning probe to reach upstream Flow")
	}

	// While the 1 winning probe is still blocked in upstream Flow, all other burst-1 jobs must fail fast without queuing.
	fastFailed := 0
	for fastFailed < burst-1 {
		select {
		case out := <-outcomes:
			if out.err != nil || out.phase != domain.PhaseFailed || out.code != "no_eligible_account" {
				t.Fatalf("expected losing burst job to fail fast with no_eligible_account, got %+v", out)
			}
			fastFailed++
		case <-time.After(5 * time.Second):
			t.Fatalf("expected %d concurrent arrivals to fail fast while probe in flight, got %d", burst-1, fastFailed)
		}
	}
	if genCalls.Load() != 1 {
		t.Fatalf("expected strictly 1 upstream Flow call during probe burst, got %d", genCalls.Load())
	}

	gateProbe.Store(false)
	close(releaseProbe)

	winOut := <-outcomes
	if winOut.err != nil || winOut.phase != domain.PhaseSucceeded {
		t.Fatalf("expected winning probe job to succeed, got %+v", winOut)
	}

	snaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after probe recovery: %v", err)
	}
	if len(snaps) != 1 || snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil != nil {
		t.Fatalf("expected RequiresProbe and CooldownUntil cleared after probe commit, got %+v", snaps)
	}

	afterJob, err := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
		IdempotencyKey: "post-probe-normal",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "recovered",
	})
	if err != nil || afterJob.Phase != domain.PhaseSucceeded {
		t.Fatalf("expected normal job after probe commit to succeed, got job=%+v err=%v", afterJob, err)
	}
}
