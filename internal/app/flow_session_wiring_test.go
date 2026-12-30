package app

import (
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

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestBuildFromConfigFlowBackgroundRotationWiredToImageGeneration(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "wired@example.com")

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 30, G: 120, B: 220, A: 255})
	projectUUID := uuid.NewString()
	const rotatedOSID = "bg-rotated-osid-999999"

	var (
		mu              sync.Mutex
		seenGenCookies  []string
		expireNext      atomic.Bool
		rotatedCh       = make(chan struct{}, 1)
		rotatedSet      atomic.Bool
	)

	var flowSrv *httptest.Server
	flowSrv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/image/") {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
			return
		}
		if expireNext.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet {
			if !rotatedSet.Swap(true) {
				http.SetCookie(w, &http.Cookie{
					Name:     "__Secure-OSID",
					Value:    rotatedOSID,
					Path:     "/",
					Secure:   true,
					HttpOnly: true,
					MaxAge:   3600,
				})
				select {
				case rotatedCh <- struct{}{}:
				default:
				}
			}
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"555000","SNlM0e":"at-wired-1","oPEP7c":"wired@example.com"};</script></body></html>`))
			return
		}

		mu.Lock()
		seenGenCookies = append(seenGenCookies, r.Header.Get("Cookie"))
		mu.Unlock()

		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		switch rpcID {
		case "jHPbke":
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{projectUUID}))))
		case "ogiZ0b":
			imgURL := fmt.Sprintf("%s/image/wired-out.png", flowSrv.URL)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("ogiZ0b", []any{[]any{[]any{uuid.NewString(), imgURL}}}))))
		default:
			http.Error(w, "unknown rpc", http.StatusBadRequest)
		}
	}))
	defer flowSrv.Close()

	captchaSrv, _ := startFakeYesCaptchaServer(t, "")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:             flowSrv.URL,
				CookieRotateInterval: "15ms",
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-wired-key-1",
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

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	bgCfg := rt.DefaultBackgroundConfig()
	bgCfg.ReclaimInterval = 0
	bgCfg.QuotaSyncInterval = 0
	bgCfg.AssetPruneInterval = 0
	rt.StartBackground(ctx, bgCfg)

	select {
	case <-rotatedCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background Flow cookie rotation")
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		rec, loadErr := flow.LoadSessionByEmail(rt.Vault, "wired@example.com")
		if loadErr == nil && strings.Contains(flow.CookieHeaderForURL(rec.Cookies, "https://flow.google.com/projects", time.Now().UTC()), rotatedOSID) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	job, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-wired-rot-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "ocean cliff",
	})
	if err != nil {
		t.Fatalf("JobService.SubmitJob after rotation: %v", err)
	}
	finalJob := waitAppJobTerminal(t, rt, job.JobID)
	if finalJob.Phase != domain.PhaseSucceeded || len(finalJob.MediaURLs) == 0 {
		t.Fatalf("expected succeeded job with media URLs, got %+v", finalJob)
	}

	mu.Lock()
	gotCookies := append([]string(nil), seenGenCookies...)
	mu.Unlock()
	if len(gotCookies) == 0 {
		t.Fatal("expected Flow generation RPC calls")
	}
	for _, hdr := range gotCookies {
		if !strings.Contains(hdr, "__Secure-OSID="+rotatedOSID) {
			t.Fatalf("expected generation request to use background-rotated cookie, got %q", hdr)
		}
	}

	expireNext.Store(true)
	rt.FlowSessions.RotateAll(ctx)

	expJob, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-wired-expired-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "expired cookie request",
	})
	if err == nil {
		expFinal := waitAppJobTerminal(t, rt, expJob.JobID)
		if expFinal.Phase != domain.PhaseFailed || expFinal.Error == nil || !strings.Contains(expFinal.Error.Message, "flow-login") {
			t.Fatalf("expected failed job with flow-login re-import hint, got phase=%s err=%+v", expFinal.Phase, expFinal.Error)
		}
	} else if !strings.Contains(err.Error(), "flow-login") {
		t.Fatalf("expected submit error with flow-login re-import hint, got %v", err)
	}
}
