package flow

import (
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func startForwardHTTPProxy(t *testing.T, expectedUser, expectedPass string) (*httptest.Server, func() []string) {
	t.Helper()
	var (
		mu       sync.Mutex
		requests []string
	)
	wantAuth := ""
	if expectedUser != "" || expectedPass != "" {
		wantAuth = "Basic " + base64.StdEncoding.EncodeToString([]byte(expectedUser+":"+expectedPass))
	}

	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if wantAuth != "" && r.Header.Get("Proxy-Authorization") != wantAuth {
			w.Header().Set("Proxy-Authenticate", `Basic realm="proxy"`)
			http.Error(w, "proxy auth required", http.StatusProxyAuthRequired)
			return
		}
		targetURL := r.URL.String()
		if !strings.HasPrefix(targetURL, "http://") && !strings.HasPrefix(targetURL, "https://") {
			targetURL = r.RequestURI
		}
		mu.Lock()
		requests = append(requests, r.Method+" "+targetURL)
		mu.Unlock()

		fwdReq, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		for k, vals := range r.Header {
			if strings.EqualFold(k, "Proxy-Authorization") || strings.EqualFold(k, "Proxy-Connection") {
				continue
			}
			for _, val := range vals {
				fwdReq.Header.Add(k, val)
			}
		}
		directClient := &http.Client{
			Timeout:   10 * time.Second,
			Transport: &http.Transport{Proxy: nil},
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
		resp, err := directClient.Do(fwdReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, vals := range resp.Header {
			for _, val := range vals {
				w.Header().Add(k, val)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxySrv.Close)

	return proxySrv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		out := make([]string, len(requests))
		copy(out, requests)
		return out
	}
}

func TestQuotaSyncsCreditsAndAllFourFlowTiers(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "acc-free", "free@example.com")
	seedFlowSession(t, v, "acc-plus", "plus@example.com")
	seedFlowSession(t, v, "acc-ult", "ult@example.com")
	seedFlowSession(t, v, "acc-ultra", "ultra@example.com")

	resetUnix := int64(1800000000)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "555", "at-q1")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		if rpcID != rpcGetCredits {
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
			return
		}
		cookieHdr := r.Header.Get("Cookie")
		switch {
		case strings.Contains(cookieHdr, "acc-free-"):
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGetCredits, []any{0, 3, nil, nil, nil, nil, []any{resetUnix, 0}}))))
		case strings.Contains(cookieHdr, "acc-plus-"):
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGetCredits, []any{500, 1, nil, nil, nil, nil, resetUnix}))))
		case strings.Contains(cookieHdr, "acc-ultra-"):
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGetCredits, map[string]any{
				"credits":         12000,
				"userPaygateTier": "PAYGATE_TIER_TIER1P5",
				"nextRefreshAt":   resetUnix,
			}))))
		case strings.Contains(cookieHdr, "acc-ult-"):
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGetCredits, []any{2500, "PAYGATE_TIER_TWO"}))))
		default:
			http.Error(w, "unknown cookie", http.StatusUnauthorized)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL: srv.URL,
		Vault:   v,
		Accounts: map[string]AccountConfig{
			"acc-free":  {},
			"acc-plus":  {},
			"acc-ult":   {},
			"acc-ultra": {},
		},
		Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	cases := []struct {
		id          string
		wantCredits float64
		wantTier    domain.FlowTier
		wantEmail   string
		wantReset   bool
	}{
		{"acc-free", 0, domain.FlowTierFree, "free@example.com", true},
		{"acc-plus", 500, domain.FlowTierPlus, "plus@example.com", true},
		{"acc-ult", 2500, domain.FlowTierUlt, "ult@example.com", false},
		{"acc-ultra", 12000, domain.FlowTierUltra, "ultra@example.com", true},
	}

	for _, tc := range cases {
		snap, err := adp.Quota(ctx, tc.id)
		if err != nil {
			t.Fatalf("Quota(%s): %v", tc.id, err)
		}
		if snap.AccountID != tc.id || snap.Tier != tc.wantTier || snap.Email != tc.wantEmail {
			t.Fatalf("Quota(%s) metadata = %+v, want tier=%s email=%s", tc.id, snap, tc.wantTier, tc.wantEmail)
		}
		if len(snap.Buckets) != 1 {
			t.Fatalf("Quota(%s) expected 1 bucket, got %+v", tc.id, snap.Buckets)
		}
		b := snap.Buckets[0]
		if b.Kind != domain.BucketMonthlySub || !b.KnownExact || b.Remaining != tc.wantCredits {
			t.Fatalf("Quota(%s) bucket = %+v, want monthly_sub exact %v", tc.id, b, tc.wantCredits)
		}
		if tc.wantReset && (b.ResetsAt == nil || b.ResetsAt.Unix() != resetUnix) {
			t.Fatalf("Quota(%s) ResetsAt = %v, want unix %d", tc.id, b.ResetsAt, resetUnix)
		}
		if gotCached := adp.AccountTier(tc.id); gotCached != tc.wantTier {
			t.Fatalf("AccountTier(%s) = %s, want %s", tc.id, gotCached, tc.wantTier)
		}
	}
}

func TestPrepareTierEligibilityChecks4K8KAndExtendedOmniVideo(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	for _, id := range []string{"unsynced", "free", "plus", "ult", "ultra"} {
		seedFlowSession(t, v, id, id+"@example.com")
	}

	adp, err := New(ctx, Config{
		BaseURL: DefaultBaseURL,
		Vault:   v,
		Accounts: map[string]AccountConfig{
			"unsynced": {},
			"free":     {Tier: domain.FlowTierFree},
			"plus":     {Tier: domain.FlowTierPlus},
			"ult":      {Tier: domain.FlowTierUlt},
			"ultra":    {Tier: domain.FlowTierUltra},
		},
		Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	spec2K := domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-2k", Prompt: "2k ok"}
	for _, id := range []string{"unsynced", "free", "plus", "ult", "ultra"} {
		if _, err := adp.Prepare(ctx, id, spec2K); err != nil {
			t.Fatalf("Prepare 2K on %s should succeed, got %v", id, err)
		}
	}

	spec4K := domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Resolution: "4k", Prompt: "4k test"}
	for _, id := range []string{"unsynced", "free", "plus"} {
		_, err := adp.Prepare(ctx, id, spec4K)
		if !errors.Is(err, adapter.ErrCandidateIneligible) {
			t.Fatalf("Prepare 4K on %s expected ErrCandidateIneligible, got %v", id, err)
		}
		if !strings.Contains(err.Error(), "Ult") {
			t.Fatalf("Prepare 4K error on %s must name required tier Ult, got %v", id, err)
		}
	}
	for _, id := range []string{"ult", "ultra"} {
		if _, err := adp.Prepare(ctx, id, spec4K); err != nil {
			t.Fatalf("Prepare 4K on %s should succeed, got %v", id, err)
		}
	}

	spec8K := domain.JobSpec{Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-8k", Prompt: "8k test"}
	for _, id := range []string{"unsynced", "free", "plus", "ult"} {
		_, err := adp.Prepare(ctx, id, spec8K)
		if !errors.Is(err, adapter.ErrCandidateIneligible) {
			t.Fatalf("Prepare 8K on %s expected ErrCandidateIneligible, got %v", id, err)
		}
		if !strings.Contains(err.Error(), "Ultra") {
			t.Fatalf("Prepare 8K error on %s must name required tier Ultra, got %v", id, err)
		}
	}
	if _, err := adp.Prepare(ctx, "ultra", spec8K); err != nil {
		t.Fatalf("Prepare 8K on ultra should succeed, got %v", err)
	}

	specOmni12s := domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", DurationSec: 12, Prompt: "12s video"}
	for _, id := range []string{"unsynced", "free"} {
		_, err := adp.Prepare(ctx, id, specOmni12s)
		if !errors.Is(err, adapter.ErrCandidateIneligible) {
			t.Fatalf("Prepare 12s omni-1.2-flash on %s expected ErrCandidateIneligible, got %v", id, err)
		}
		if !strings.Contains(err.Error(), "Plus") {
			t.Fatalf("Prepare 12s omni-1.2-flash error on %s must name required tier Plus, got %v", id, err)
		}
	}
	for _, id := range []string{"plus", "ult", "ultra"} {
		_, err := adp.Prepare(ctx, id, specOmni12s)
		if errors.Is(err, adapter.ErrCandidateIneligible) {
			t.Fatalf("Prepare 12s omni-1.2-flash on %s must pass tier gate (not ErrCandidateIneligible), got %v", id, err)
		}
	}
}

func TestPerAccountProxyAppliesToFlowAndCaptchaWithRedaction(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-proxied", "proxied@example.com")

	const (
		proxyUser = "proxyUserSecret11"
		proxyPass = "proxyPassSecret22"
	)
	proxySrv, recordedProxyReqs := startForwardHTTPProxy(t, proxyUser, proxyPass)
	proxyRawURL := "http://" + proxyUser + ":" + proxyPass + "@" + strings.TrimPrefix(proxySrv.URL, "http://")

	projectUUID := uuid.NewString()
	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			body := strings.ReplaceAll(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "777", "at-p1"), "user@example.com", "proxied@example.com")
			_, _ = w.Write([]byte(body))
			return
		}
		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcGetCredits:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGetCredits, []any{800, 2}))))
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), flowSrv.URL + "/image/proxied.png"}}}))))
		case rpcUpsampleImage2K4K:
			mediaID, _ := arg[0].(string)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaID, flowSrv.URL + "/image/proxied-4k.png"}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer flowSrv.Close()

	var captchaCalls atomic.Int32
	captchaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		captchaCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/createTask":
			_, _ = w.Write([]byte(`{"errorId":0,"taskId":"yc-proxy-task-1"}`))
		case "/getTaskResult":
			_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"yc-proxy-tok-1"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer captchaSrv.Close()

	bypass := true
	mgr, err := NewSessionManager(SessionManagerConfig{
		Vault:          v,
		DefaultBaseURL: flowSrv.URL,
		BypassProxy:    bypass,
		HTTPClient:     flowSrv.Client(),
		Accounts: []AccountTarget{
			{
				AccountID:   "flow-proxied",
				BaseURL:     flowSrv.URL,
				ProxyURL:    proxyRawURL,
				BypassProxy: bypass,
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSessionManager: %v", err)
	}

	adp, err := New(ctx, Config{
		BaseURL:     flowSrv.URL,
		BypassProxy: &bypass,
		Vault:       v,
		Sessions:    mgr,
		HTTPClient:  flowSrv.Client(),
		Accounts: map[string]AccountConfig{
			"flow-proxied": {ProxyURL: proxyRawURL},
		},
		CaptchaConfig: &YesCaptchaConfig{
			BaseURL:      captchaSrv.URL,
			APIKey:       "yc-proxy-api-key-99",
			PollInterval: time.Millisecond,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	// 1. Cookie rotation goes through account proxy.
	rotRes := mgr.RotateAll(ctx)
	if len(rotRes) != 1 || rotRes[0].Err != nil {
		t.Fatalf("RotateAll through proxy failed: %+v", rotRes)
	}

	// 2. Quota query goes through account proxy.
	snap, err := adp.Quota(ctx, "flow-proxied")
	if err != nil || snap.Tier != domain.FlowTierUlt || snap.Buckets[0].Remaining != 800 {
		t.Fatalf("Quota through proxy unexpected: snap=%+v err=%v", snap, err)
	}

	// 3. 4K generation (bootstrap + createProject + YesCaptcha createTask/getTaskResult + ogiZ0b) goes through account proxy.
	prep, err := adp.Prepare(ctx, "flow-proxied", domain.JobSpec{
		IdempotencyKey: "idem-proxy-4k",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image-4k",
		Prompt:         "proxied 4k mountain",
	})
	if err != nil {
		t.Fatalf("Prepare 4K: %v", err)
	}
	receipt, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit 4K through proxy: %v", err)
	}
	if receipt.UpstreamJobID == "" || captchaCalls.Load() < 2 {
		t.Fatalf("expected captcha create+poll and valid receipt, captchaCalls=%d receipt=%+v", captchaCalls.Load(), receipt)
	}

	reqs := recordedProxyReqs()
	var sawFlowBootstrap, sawFlowRPC, sawCaptchaCreate, sawCaptchaPoll bool
	for _, entry := range reqs {
		if strings.Contains(entry, flowSrv.URL+"/projects") {
			sawFlowBootstrap = true
		}
		if strings.Contains(entry, flowSrv.URL+batchExecutePath) {
			sawFlowRPC = true
		}
		if strings.Contains(entry, captchaSrv.URL+"/createTask") {
			sawCaptchaCreate = true
		}
		if strings.Contains(entry, captchaSrv.URL+"/getTaskResult") {
			sawCaptchaPoll = true
		}
	}
	if !sawFlowBootstrap || !sawFlowRPC || !sawCaptchaCreate || !sawCaptchaPoll {
		t.Fatalf("expected both Flow and Captcha traffic through account proxy; saw bootstrap=%v rpc=%v capCreate=%v capPoll=%v reqs=%v",
			sawFlowBootstrap, sawFlowRPC, sawCaptchaCreate, sawCaptchaPoll, reqs)
	}

	// 4. Close proxy to force connection failure and verify neither proxyUser nor proxyPass leaks in errors.
	proxySrv.Close()
	_, quotaErr := adp.Quota(ctx, "flow-proxied")
	if quotaErr == nil {
		t.Fatal("expected error after proxy closed")
	}
	if strings.Contains(quotaErr.Error(), proxyUser) || strings.Contains(quotaErr.Error(), proxyPass) {
		t.Fatalf("Quota error leaked proxy credentials: %v", quotaErr)
	}
}
