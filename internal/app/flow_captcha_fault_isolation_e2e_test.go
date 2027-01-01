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
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type atomicManualClock struct {
	mu  sync.Mutex
	cur time.Time
}

func newAtomicManualClock(t0 time.Time) *atomicManualClock {
	return &atomicManualClock{cur: t0.UTC()}
}

func (c *atomicManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur
}

func (c *atomicManualClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.cur = c.cur.Add(d)
	c.mu.Unlock()
}

func TestFlowCaptchaProviderOutageBurstZeroPenaltyAndImmediateRecoveryE2E(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "captcha_isolation.db")

	const (
		accountID  = "flow-cap-iso"
		apiKey     = "yc-secret-isolation-key-998877"
		cookieOSID = "osid-secret-cookie-iso-12345"
		cookieSID  = "sid-secret-cookie-iso-67890"
		proxyUser  = "capiso_user"
		proxyPass  = "capiso_pass_7766"
	)
	proxyCred := fmt.Sprintf("http://%s:%s@127.0.0.1:9099", proxyUser, proxyPass)
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 50, G: 130, B: 200, A: 255})
	projectUUID := uuid.NewString()

	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"555666","SNlM0e":"at-iso-1","oPEP7c":"iso@example.com"};</script></body></html>`)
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
		case "ogiZ0b":
			mediaUUID := uuid.NewString()
			imgURL := fmt.Sprintf("%s/image/%s.png", flowSrv.URL, mediaUUID)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{mediaUUID, imgURL}}}))))
		case "SPrCad":
			imgURL := fmt.Sprintf("%s/image/up-%s.png", flowSrv.URL, uuid.NewString())
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("SPrCad", []any{imgURL}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer flowSrv.Close()

	var (
		capModeMu      sync.Mutex
		capMode        = "zero_balance"
		tokSeq         atomic.Int32
		createTaskHits atomic.Int32
	)
	setCapMode := func(m string) {
		capModeMu.Lock()
		capMode = m
		capModeMu.Unlock()
	}
	getCapMode := func() string {
		capModeMu.Lock()
		defer capModeMu.Unlock()
		return capMode
	}

	var capSrv *httptest.Server
	capSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mode := getCapMode()
		switch r.URL.Path {
		case "/createTask":
			createTaskHits.Add(1)
			switch mode {
			case "zero_balance":
				_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"account zero balance for key %s via %s"}`, apiKey, proxyCred)
			case "invalid_key":
				_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_KEY_DOES_NOT_EXIST","errorDescription":"invalid key %s"}`, apiKey)
			case "http_404":
				w.WriteHeader(http.StatusNotFound)
				_, _ = fmt.Fprintf(w, `not found for %s`, apiKey)
			case "http_502":
				w.WriteHeader(http.StatusBadGateway)
				_, _ = fmt.Fprintf(w, `bad gateway upstream %s`, proxyCred)
			case "http_429":
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = fmt.Fprintf(w, `HTTP 429 too many requests from captcha provider key=%s`, apiKey)
			case "network_drop":
				if hj, ok := w.(http.Hijacker); ok {
					if conn, _, err := hj.Hijack(); err == nil {
						_ = conn.Close()
						return
					}
				}
				w.WriteHeader(http.StatusBadGateway)
			case "upsample_zero_balance":
				if tokSeq.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"errorId":0,"taskId":"task-base-ok"}`))
					return
				}
				_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"balance depleted during upsample %s"}`, apiKey)
			case "poll_timeout":
				_, _ = w.Write([]byte(`{"errorId":0,"taskId":"task-timeout"}`))
			default:
				_, _ = fmt.Fprintf(w, `{"errorId":0,"taskId":"task-%d"}`, tokSeq.Add(1))
			}
		case "/getTaskResult":
			if mode == "poll_timeout" {
				_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
				return
			}
			_, _ = fmt.Fprintf(w, `{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"solved-tok-secret-%d"}}`, tokSeq.Load())
		default:
			http.NotFound(w, r)
		}
	}))
	defer capSrv.Close()

	key, err := config.ResolveVaultKey(tmp)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(tmp, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
		AccountID: accountID,
		Email:     "iso@example.com",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: cookieOSID, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: time.Now().UTC().Add(24 * time.Hour).Unix()},
			{Name: "SID", Value: cookieSID, Domain: ".google.com", Path: "/", Expires: time.Now().UTC().Add(24 * time.Hour).Unix()},
		},
		UpdatedAt: time.Now().UTC(),
	}, time.Now().UTC()); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()
	if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
		ID:               accountID,
		Provider:         flow.ProviderName,
		Alias:            accountID,
		Channel:          domain.ChannelWebSession,
		Tier:             domain.FlowTierUlt,
		Enabled:          true,
		MaxConcurrency:   4,
		ImageConcurrency: 4,
		Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true}},
		Capabilities:     flow.DefaultCapabilities(),
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	adp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: dbPath,
		HTTPClient:  flowSrv.Client(),
		Accounts: map[string]flow.AccountConfig{
			accountID: {BaseURL: flowSrv.URL, Tier: domain.FlowTierUlt},
		},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider:        flow.CaptchaProviderYesCaptcha,
			BaseURL:         capSrv.URL,
			APIKey:          apiKey,
			HTTPClient:      capSrv.Client(),
			PollInterval:    2 * time.Millisecond,
			MaxPollAttempts: 2,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	var disabledCalled atomic.Bool
	eng := engine.New(sqlLedger, map[string]adapter.ProviderAdapter{flow.ProviderName: adp}, engine.Config{
		PollInterval:     5 * time.Millisecond,
		PrepareCooldown:  30 * time.Second,
		ThrottleCooldown: 90 * time.Second,
		OnAccountDisabled: func(string, string) {
			disabledCalled.Store(true)
		},
	})
	defer func() { _ = eng.Close(ctx) }()

	// Fire a burst across every third-party captcha outage mode (including solver HTTP 429 and post-commit upsample zero-balance).
	modes := []struct {
		mode       string
		model      string
		resolution string
	}{
		{mode: "zero_balance", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "zero_balance", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "zero_balance", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "invalid_key", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "http_404", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "http_502", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "http_429", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "network_drop", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "poll_timeout", model: "gemini-3.1-flash-image", resolution: "1k"},
		{mode: "upsample_zero_balance", model: "gemini-3.1-flash-image-2k", resolution: "2k"},
	}
	for i, tc := range modes {
		setCapMode(tc.mode)
		if tc.mode == "upsample_zero_balance" {
			tokSeq.Store(0)
		}
		hitsBefore := createTaskHits.Load()
		job, err := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
			IdempotencyKey: fmt.Sprintf("cap-outage-%d-%s", i, tc.mode),
			Kind:           domain.MediaImage,
			Model:          tc.model,
			Resolution:     tc.resolution,
			Prompt:         "mountain lake",
		})
		if err != nil {
			t.Fatalf("mode %s submit: %v", tc.mode, err)
		}
		if createTaskHits.Load() <= hitsBefore {
			t.Fatalf("mode %s did not reach captcha solver (account was unexpectedly blocked/cooled down)", tc.mode)
		}
		if job.Phase != domain.PhaseFailed || job.ErrorCode != "flow_captcha_provider_failed" {
			t.Fatalf("mode %s expected PhaseFailed/flow_captcha_provider_failed, got %+v", tc.mode, job)
		}
		for _, leaked := range []string{apiKey, cookieOSID, cookieSID, proxyUser, proxyPass, "solved-tok-secret-"} {
			if strings.Contains(job.ErrorText, leaked) {
				t.Fatalf("mode %s job.ErrorText leaked secret %q: %q", tc.mode, leaked, job.ErrorText)
			}
		}
	}

	// Also verify a concurrent burst of zero-balance outages inflicts zero penalty.
	setCapMode("zero_balance")
	var burstWG sync.WaitGroup
	for i := 0; i < 4; i++ {
		burstWG.Add(1)
		go func(idx int) {
			defer burstWG.Done()
			job, sErr := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
				IdempotencyKey: fmt.Sprintf("cap-burst-zb-%d", idx),
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image",
				Prompt:         "concurrent zero balance",
			})
			if sErr != nil {
				t.Errorf("burst %d submit: %v", idx, sErr)
				return
			}
			if job.Phase != domain.PhaseFailed || job.ErrorCode != "flow_captcha_provider_failed" {
				t.Errorf("burst %d expected PhaseFailed/flow_captcha_provider_failed, got %+v", idx, job)
			}
		}(i)
	}
	burstWG.Wait()

	if disabledCalled.Load() {
		t.Fatal("OnAccountDisabled must never be invoked for third-party captcha provider outages")
	}
	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("expected 1 account, got %d", len(snaps))
	}
	acc := snaps[0]
	if !acc.Enabled || acc.ConsecutiveFailures != 0 || acc.Health.CooldownUntil != nil || acc.Health.RequiresProbe {
		t.Fatalf("Flow account must remain completely unpenalized after captcha outages, got %+v", acc)
	}

	// Resolve captcha outage: next image generation succeeds immediately without EnableAccount.
	setCapMode("ok")
	okJob, err := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
		IdempotencyKey: "cap-recovered-ok",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "sunny alpine meadow",
	})
	if err != nil {
		t.Fatalf("Submit after captcha recovery: %v", err)
	}
	if okJob.Phase != domain.PhaseSucceeded || len(okJob.MediaURLs) != 1 {
		t.Fatalf("expected immediate success after captcha outage resolved, got %+v", okJob)
	}
}

func TestFlowExhaustedUnusualActivityTimedCooldownAndProbeRecoveryE2E(t *testing.T) {
	ctx := context.Background()
	tmp := t.TempDir()
	dbPath := filepath.Join(tmp, "unusual_activity_cooldown.db")

	const (
		accountID  = "flow-ua-cd"
		apiKey     = "yc-ua-secret-key-445566"
		cookieOSID = "osid-ua-secret-cookie-9988"
		cookieSID  = "sid-ua-secret-cookie-7766"
		proxyUser  = "ua_puser"
		proxyPass  = "ua_ppass_3322"
	)
	proxyCred := fmt.Sprintf("http://%s:%s@127.0.0.1:9098", proxyUser, proxyPass)
	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 180, G: 90, B: 60, A: 255})
	projectUUID := uuid.NewString()

	var (
		failUnusual atomic.Bool
		ogiCalls    atomic.Int32
		tokSeq      atomic.Int32
	)
	failUnusual.Store(true)

	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"777888","SNlM0e":"at-ua-1","oPEP7c":"ua@example.com"};</script></body></html>`)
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
		case "ogiZ0b":
			n := ogiCalls.Add(1)
			if failUnusual.Load() {
				msg := fmt.Sprintf("PUBLIC_ERROR_UNUSUAL_ACTIVITY tok=ua-tok-secret-%d cookie=%s proxy=%s key=%s", n, cookieOSID, proxyCred, apiKey)
				_, _ = w.Write([]byte(flowBatchExecuteBody([]any{
					"wrb.fr", "ogiZ0b", nil, nil, nil,
					[]any{7, "PERMISSION_DENIED", msg},
					"generic",
				})))
				return
			}
			mediaUUID := uuid.NewString()
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{mediaUUID, flowSrv.URL + "/image/" + mediaUUID + ".png"}}}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer flowSrv.Close()

	capSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/createTask":
			_, _ = fmt.Fprintf(w, `{"errorId":0,"taskId":"ua-task-%d"}`, tokSeq.Add(1))
		case "/getTaskResult":
			_, _ = fmt.Fprintf(w, `{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"ua-tok-secret-%d"}}`, tokSeq.Load())
		default:
			http.NotFound(w, r)
		}
	}))
	defer capSrv.Close()

	key, err := config.ResolveVaultKey(tmp)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(tmp, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
		AccountID: accountID,
		Email:     "ua@example.com",
		Cookies: []flow.StoredCookie{
			{Name: "__Secure-OSID", Value: cookieOSID, Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true, Expires: time.Now().UTC().Add(24 * time.Hour).Unix()},
			{Name: "SID", Value: cookieSID, Domain: ".google.com", Path: "/", Expires: time.Now().UTC().Add(24 * time.Hour).Unix()},
		},
		UpdatedAt: time.Now().UTC(),
	}, time.Now().UTC()); err != nil {
		t.Fatalf("SaveSession: %v", err)
	}

	t0 := time.Date(2026, 4, 21, 10, 0, 0, 0, time.UTC)
	clock := newAtomicManualClock(t0)
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath, ledger.WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()
	if err := sqlLedger.UpsertAccount(ctx, domain.AccountState{
		ID:               accountID,
		Provider:         flow.ProviderName,
		Alias:            accountID,
		Channel:          domain.ChannelWebSession,
		Tier:             domain.FlowTierUlt,
		Enabled:          true,
		MaxConcurrency:   4,
		ImageConcurrency: 4,
		Buckets:          []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true}},
		Capabilities:     flow.DefaultCapabilities(),
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	adp, err := flow.New(ctx, flow.Config{
		BaseURL:     flowSrv.URL,
		Vault:       fv,
		AssetStore:  staging.NewMemoryAssetStore(),
		JournalPath: dbPath,
		HTTPClient:  flowSrv.Client(),
		Clock:       clock.Now,
		Accounts: map[string]flow.AccountConfig{
			accountID: {BaseURL: flowSrv.URL, Tier: domain.FlowTierUlt},
		},
		CaptchaConfig: &flow.CaptchaConfig{
			Provider:        flow.CaptchaProviderYesCaptcha,
			BaseURL:         capSrv.URL,
			APIKey:          apiKey,
			HTTPClient:      capSrv.Client(),
			PollInterval:    2 * time.Millisecond,
			MaxPollAttempts: 3,
		},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	const cooldownDur = 90 * time.Second
	var disabledCalled atomic.Bool
	eng := engine.New(sqlLedger, map[string]adapter.ProviderAdapter{flow.ProviderName: adp}, engine.Config{
		PollInterval:     5 * time.Millisecond,
		ThrottleCooldown: cooldownDur,
		Clock:            clock.Now,
		OnAccountDisabled: func(string, string) {
			disabledCalled.Store(true)
		},
	})
	defer func() { _ = eng.Close(ctx) }()

	// Exhaust PUBLIC_ERROR_UNUSUAL_ACTIVITY across 4 cooldown cycles to prove it never permanently disables the account.
	for cycle := 1; cycle <= 4; cycle++ {
		if cycle > 1 {
			clock.Advance(cooldownDur + time.Second)
		}
		j, err := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
			IdempotencyKey: fmt.Sprintf("ua-exhaust-cycle-%d", cycle),
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "foggy harbor",
		})
		if err != nil {
			t.Fatalf("cycle %d Submit: %v", cycle, err)
		}
		if j.Phase != domain.PhaseFailed || j.ErrorCode != "flow_captcha_failed" {
			t.Fatalf("cycle %d expected PhaseFailed/flow_captcha_failed, got %+v", cycle, j)
		}
		for _, leaked := range []string{apiKey, cookieOSID, cookieSID, proxyUser, proxyPass, "ua-tok-secret-"} {
			if strings.Contains(j.ErrorText, leaked) {
				t.Fatalf("cycle %d job.ErrorText leaked secret %q: %q", cycle, leaked, j.ErrorText)
			}
		}

		snaps, err := sqlLedger.Snapshot(ctx)
		if err != nil {
			t.Fatalf("Snapshot cycle %d: %v", cycle, err)
		}
		acc := snaps[0]
		if !acc.Enabled || acc.ConsecutiveFailures != 0 || !acc.Health.RequiresProbe || acc.Health.CooldownUntil == nil {
			t.Fatalf("cycle %d expected enabled cooldown account with RequiresProbe=true and 0 failures, got %+v", cycle, acc)
		}
		wantUntil := clock.Now().Add(cooldownDur)
		if !acc.Health.CooldownUntil.Equal(wantUntil) {
			t.Fatalf("cycle %d CooldownUntil=%v, want %v", cycle, acc.Health.CooldownUntil, wantUntil)
		}

		reason, err := sqlLedger.CooldownReason(ctx, accountID)
		if err != nil {
			t.Fatalf("CooldownReason cycle %d: %v", cycle, err)
		}
		for _, leaked := range []string{apiKey, cookieOSID, cookieSID, proxyUser, proxyPass, "ua-tok-secret-"} {
			if strings.Contains(reason, leaked) {
				t.Fatalf("cycle %d CooldownReason leaked secret %q: %q", cycle, leaked, reason)
			}
		}
	}

	if disabledCalled.Load() {
		t.Fatal("OnAccountDisabled must not fire for exhausted PUBLIC_ERROR_UNUSUAL_ACTIVITY rejections")
	}

	// While still inside cooldown, a new request must fail fast with no_eligible_account (no upstream call).
	callsBeforeBlocked := ogiCalls.Load()
	blockedJob, err := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
		IdempotencyKey: "ua-blocked-during-cooldown",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "blocked during cooldown",
	})
	if err != nil {
		t.Fatalf("blocked submit: %v", err)
	}
	if blockedJob.Phase != domain.PhaseFailed || blockedJob.ErrorCode != "no_eligible_account" {
		t.Fatalf("expected no_eligible_account during cooldown, got %+v", blockedJob)
	}
	if ogiCalls.Load() != callsBeforeBlocked {
		t.Fatalf("expected zero upstream calls during cooldown, got %d new calls", ogiCalls.Load()-callsBeforeBlocked)
	}

	// After cooldown expires, a successful post-cooldown probe recovers the account automatically.
	clock.Advance(cooldownDur + time.Second)
	failUnusual.Store(false)
	probeJob, err := submitAndWaitFlowJob(ctx, t, eng, domain.JobSpec{
		IdempotencyKey: "ua-probe-recover",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "sunlit valley",
	})
	if err != nil {
		t.Fatalf("probe submit: %v", err)
	}
	if probeJob.Phase != domain.PhaseSucceeded || len(probeJob.MediaURLs) != 1 {
		t.Fatalf("expected post-cooldown probe to succeed, got %+v", probeJob)
	}

	snaps, err := sqlLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot after probe: %v", err)
	}
	if !snaps[0].Enabled || snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil != nil || snaps[0].ConsecutiveFailures != 0 {
		t.Fatalf("expected account fully recovered after probe success, got %+v", snaps[0])
	}
}
