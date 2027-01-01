package app

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"image/color"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func startForwardAuthProxy(t *testing.T, expectedUser, expectedPass string) (*httptest.Server, *atomic.Int32, *atomic.Int32) {
	t.Helper()
	var flowProxied atomic.Int32
	var captchaProxied atomic.Int32
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(expectedUser+":"+expectedPass))

	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != wantAuth {
			w.WriteHeader(http.StatusProxyAuthRequired)
			return
		}
		if r.URL.Path == "/createTask" || r.URL.Path == "/getTaskResult" {
			captchaProxied.Add(1)
		} else {
			flowProxied.Add(1)
		}
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		outReq.Header.Del("Proxy-Authorization")
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxy.Close)
	return proxy, &flowProxied, &captchaProxied
}

func TestFlowMultiAccountPoolEndToEnd(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	accountsMeta := []struct {
		id          string
		email       string
		paygateCode int
		credits     float64
		tier        domain.FlowTier
	}{
		{"flow-free", "free@example.com", 3, 50, domain.FlowTierFree},
		{"flow-plus", "plus@example.com", 1, 300, domain.FlowTierPlus},
		{"flow-ult", "ult@example.com", 2, 1000, domain.FlowTierUlt},
		{"flow-ultra", "ultra@example.com", 8, 2500, domain.FlowTierUltra},
	}
	for _, a := range accountsMeta {
		seedFlowVaultSession(t, dataDir, a.id, a.email)
	}

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 60, G: 140, B: 210, A: 255})
	var (
		modeMu      sync.Mutex
		accountMode = make(map[string]string)
		quotaHits   atomic.Int32
	)

	accountFromCookie := func(cookieHdr string) (string, string, int, float64) {
		for _, a := range accountsMeta {
			if strings.Contains(cookieHdr, "osid-test-"+a.id+"-12345") {
				return a.id, a.email, a.paygateCode, a.credits
			}
		}
		return "unknown", "unknown@example.com", 3, 0
	}

	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		accID, email, paygate, credits := accountFromCookie(r.Header.Get("Cookie"))
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprintf(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"555000","SNlM0e":"at-%s","oPEP7c":%q};</script></body></html>`, accID, email)
			return
		}

		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)

		modeMu.Lock()
		curMode := accountMode[accID]
		modeMu.Unlock()

		switch rpcID {
		case "nzlxg":
			quotaHits.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{credits, paygate, nil, nil, nil, nil, time.Now().Add(24 * time.Hour).Unix()}))))
		case "jHPbke":
			if curMode == "fail_500" {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("upstream transient 500"))
				return
			}
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{uuid.NewString()}))))
		case "ogiZ0b":
			if curMode == "rate_429" {
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte("HTTP 429 rate limited"))
				return
			}
			imgURL := fmt.Sprintf("%s/image/%s-%s.png", flowSrv.URL, accID, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		case "SPrCad", "LcEY2c":
			imgURL := fmt.Sprintf("%s/image/upsampled-%s-%s.png", flowSrv.URL, accID, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame(rpcID, []any{imgURL}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer flowSrv.Close()

	captchaSrv, _ := startFakeYesCaptchaServer(t, "")
	proxySrv, flowProxied, captchaProxied := startForwardAuthProxy(t, "pooluser", "poolsecret88")
	proxyHost := strings.TrimPrefix(proxySrv.URL, "http://")
	authProxyURL := fmt.Sprintf("%s://%s:%s@%s", "http", "pooluser", "poolsecret88", proxyHost)
	bypassTrue := true

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:    flowSrv.URL,
				BypassProxy: &bypassTrue,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-pool-key",
					BaseURL:  captchaSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{ID: "flow-free", Enabled: true, Priority: 1, ImageConcurrency: 1, VideoConcurrency: 1},
					{ID: "flow-plus", Enabled: true, Priority: 2, ImageConcurrency: 1, VideoConcurrency: 1},
					{ID: "flow-ult", Enabled: true, Priority: 3, ImageConcurrency: 1, VideoConcurrency: 1, ProxyURL: authProxyURL},
					{ID: "flow-ultra", Enabled: true, Priority: 4, ImageConcurrency: 2, VideoConcurrency: 1},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-pool"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = rt.Close(ctx)
		}
	}()

	// AC 1: StartBackground triggers immediate startup quota + tier sync (without waiting 5m).
	rt.StartBackground(ctx, BackgroundConfig{
		QuotaSyncInterval: 5 * time.Minute,
	})
	deadline := time.Now().Add(3 * time.Second)
	for quotaHits.Load() < 4 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	var report QuotaReport
	for time.Now().Before(deadline) {
		report, err = rt.Quota(ctx, false)
		if err != nil {
			t.Fatalf("rt.Quota: %v", err)
		}
		allSynced := len(report.Accounts) == 4
		for _, acc := range report.Accounts {
			if acc.Tier == domain.FlowTierUnknown || len(acc.Buckets) == 0 {
				allSynced = false
			}
		}
		if allSynced {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	byID := make(map[string]domain.AccountState, len(report.Accounts))
	for _, acc := range report.Accounts {
		byID[acc.ID] = acc
		rawJSON, _ := json.Marshal(acc)
		if strings.Contains(string(rawJSON), "pooluser") || strings.Contains(string(rawJSON), "poolsecret88") {
			t.Fatalf("account state leaked proxy credentials: %s", string(rawJSON))
		}
	}
	for _, meta := range accountsMeta {
		got := byID[meta.id]
		if got.Tier != meta.tier || got.Email != meta.email {
			t.Fatalf("account %s tier/email = (%s, %s), want (%s, %s)", meta.id, got.Tier, got.Email, meta.tier, meta.email)
		}
		if len(got.Buckets) != 1 || got.Buckets[0].Kind != domain.BucketMonthlySub || !got.Buckets[0].KnownExact || got.Buckets[0].Remaining != meta.credits {
			t.Fatalf("account %s buckets = %+v, want monthly_sub exact %v", meta.id, got.Buckets, meta.credits)
		}
		// AC 6: max_concurrency unset with per-kind concurrency set must not default MaxConcurrency to 1.
		if got.MaxConcurrency != 0 || got.ImageConcurrency < 1 || got.VideoConcurrency != 1 {
			t.Fatalf("account %s concurrency = max:%d img:%d vid:%d", meta.id, got.MaxConcurrency, got.ImageConcurrency, got.VideoConcurrency)
		}
	}

	// AC 6: Verify parallel image + video slot acquisition on flow-free (image_concurrency=1, video_concurrency=1).
	msAcq := rt.Ledger.(ledger.MediaSlotAcquirer)
	imgHold, err := msAcq.AcquireMediaSlot(ctx, "flow-free", domain.MediaImage, domain.BucketMonthlySub, 5, time.Minute)
	if err != nil {
		t.Fatalf("AcquireMediaSlot image: %v", err)
	}
	vidHold, err := msAcq.AcquireMediaSlot(ctx, "flow-free", domain.MediaVideo, domain.BucketMonthlySub, 5, time.Minute)
	if err != nil {
		t.Fatalf("AcquireMediaSlot video alongside image: %v", err)
	}
	_ = rt.Ledger.Release(ctx, imgHold.ID)
	_ = rt.Ledger.Release(ctx, vidHold.ID)

	// AC 2 & AC 5: 4K image skips Free (priority 1) and Plus (priority 2) with zero penalty and routes to Ult (priority 3) via per-account proxy.
	flowProxiedBefore := flowProxied.Load()
	j4K, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "pool-4k-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Resolution:     "4k",
		Prompt:         "crystal fjord",
		RouteMode:      domain.RouteOrder,
	})
	if err != nil {
		t.Fatalf("SubmitJob 4K: %v", err)
	}
	done4K := waitAppJobTerminal(t, rt, j4K.JobID)
	if done4K.Phase != domain.PhaseSucceeded || done4K.AccountID != "flow-ult" {
		t.Fatalf("expected 4K job on flow-ult, got %+v", done4K)
	}
	if flowProxied.Load() <= flowProxiedBefore || captchaProxied.Load() < 2 {
		t.Fatalf("expected both Flow (%d->%d) and YesCaptcha (%d) requests routed via flow-ult proxy",
			flowProxiedBefore, flowProxied.Load(), captchaProxied.Load())
	}

	// AC 2 & AC 3: 8K image routes only to Ultra; when Ultra hits 429, it auto-disables and next 8K job fails naming Ultra.
	modeMu.Lock()
	accountMode["flow-ultra"] = "rate_429"
	modeMu.Unlock()

	j8KRate, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "pool-8k-429",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-8k",
		Prompt:         "aurora borealis",
	})
	if err != nil {
		t.Fatalf("SubmitJob 8K 429: %v", err)
	}
	_ = waitAppJobTerminal(t, rt, j8KRate.JobID)

	after429, _ := rt.Quota(ctx, false)
	for _, acc := range after429.Accounts {
		if acc.ID == "flow-free" || acc.ID == "flow-plus" || acc.ID == "flow-ult" {
			if !acc.Enabled || acc.ConsecutiveFailures != 0 {
				t.Fatalf("tier-skipped account %s must have zero penalty, got %+v", acc.ID, acc)
			}
		}
		if acc.ID == "flow-ultra" {
			if acc.Enabled || !strings.Contains(acc.DisabledReason, "429") {
				t.Fatalf("expected flow-ultra auto-disabled on 429, got %+v", acc)
			}
		}
	}

	j8KNoTier, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "pool-8k-missing-tier",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Resolution:     "8k",
		Prompt:         "deep space nebula",
	})
	if err != nil {
		t.Fatalf("SubmitJob 8K no eligible tier: %v", err)
	}
	done8KNoTier := waitAppJobTerminal(t, rt, j8KNoTier.JobID)
	if done8KNoTier.Phase != domain.PhaseFailed || done8KNoTier.Error == nil || !strings.Contains(done8KNoTier.Error.Message, "Ultra") {
		t.Fatalf("expected explicit required tier Ultra error, got %+v", done8KNoTier)
	}

	// AC 4: Verify persisted auto-disable & synced tiers survive Runtime restart, and EnableAccount recovers routing.
	if err := rt.Close(ctx); err != nil {
		t.Fatalf("rt.Close before restart: %v", err)
	}
	closed = true

	rt2, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-pool-restarted"})
	if err != nil {
		t.Fatalf("BuildFromConfig restart: %v", err)
	}
	defer func() { _ = rt2.Close(ctx) }()

	restartedReport, err := rt2.Quota(ctx, false)
	if err != nil {
		t.Fatalf("rt2.Quota: %v", err)
	}
	for _, acc := range restartedReport.Accounts {
		if acc.ID == "flow-ultra" && (acc.Enabled || acc.Tier != domain.FlowTierUltra) {
			t.Fatalf("expected flow-ultra to remain auto-disabled with persisted Ultra tier across restart, got %+v", acc)
		}
	}

	modeMu.Lock()
	accountMode["flow-ultra"] = ""
	modeMu.Unlock()
	if err := rt2.EnableAccount(ctx, "flow-ultra"); err != nil {
		t.Fatalf("rt2.EnableAccount: %v", err)
	}

	j8KRecovered, err := rt2.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "pool-8k-recovered",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-8k",
		Prompt:         "recovered 8k mountain",
	})
	if err != nil {
		t.Fatalf("SubmitJob 8K recovered: %v", err)
	}
	done8KRecovered := waitAppJobTerminal(t, rt2, j8KRecovered.JobID)
	if done8KRecovered.Phase != domain.PhaseSucceeded || done8KRecovered.AccountID != "flow-ultra" {
		t.Fatalf("expected re-enabled flow-ultra to serve 8K request, got %+v", done8KRecovered)
	}
}
