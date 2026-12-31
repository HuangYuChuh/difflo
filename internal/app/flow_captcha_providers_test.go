package app

import (
	"encoding/json"
	"image/color"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestCaptchaProviderNormalizationParityBetweenConfigAndFlow(t *testing.T) {
	t.Parallel()

	validInputs := []string{
		"",
		"   ",
		"yescaptcha", "YesCaptcha", "yes_captcha", "yes-captcha",
		"capsolver", "CapSolver", "cap_solver", "cap-solver",
		"captcha.run", "Captcha.Run", "captcharun", "captcha_run", "captcha-run",
		"2captcha", "2Captcha", "2_captcha", "2-captcha", "twocaptcha", "two_captcha", "two-captcha",
	}
	for _, raw := range validInputs {
		cfgNorm, cfgOK := config.NormalizeCaptchaProvider(raw)
		flowNorm, flowErr := flow.NormalizeCaptchaProvider(raw)
		if !cfgOK || flowErr != nil {
			t.Fatalf("NormalizeCaptchaProvider(%q) disagreed: cfg=(%q,%v) flow=(%q,%v)", raw, cfgNorm, cfgOK, flowNorm, flowErr)
		}
		if cfgNorm != flowNorm {
			t.Fatalf("NormalizeCaptchaProvider(%q) mismatch: config=%q flow=%q", raw, cfgNorm, flowNorm)
		}
	}

	invalidInputs := []string{"anticaptcha", "ezcaptcha", "browser", "personal", "unknown"}
	for _, raw := range invalidInputs {
		if _, cfgOK := config.NormalizeCaptchaProvider(raw); cfgOK {
			t.Fatalf("config.NormalizeCaptchaProvider(%q) unexpectedly succeeded", raw)
		}
		if _, flowErr := flow.NormalizeCaptchaProvider(raw); flowErr == nil {
			t.Fatalf("flow.NormalizeCaptchaProvider(%q) unexpectedly succeeded", raw)
		}
	}
}

func TestBuildFromConfigFlowAllFourCaptchaProvidersWired(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")

	providers := []struct {
		name         string
		cfgProvider  string
		taskType     string
		useVaultKey  bool
		secretKey    string
		startFakeSrv func(t *testing.T, secret, wantTask string, hits *atomic.Int32) *httptest.Server
	}{
		{
			name:        "yescaptcha",
			cfgProvider: "yes_captcha",
			taskType:    "RecaptchaV3TaskProxylessM1S7",
			secretKey:   "yc+app/secret=101&key",
			startFakeSrv: func(t *testing.T, secret, wantTask string, hits *atomic.Int32) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/createTask":
						var body map[string]any
						_ = json.NewDecoder(r.Body).Decode(&body)
						task, _ := body["task"].(map[string]any)
						if body["clientKey"] != secret || task["type"] != wantTask {
							http.Error(w, "contract mismatch", http.StatusBadRequest)
							return
						}
						_, _ = w.Write([]byte(`{"errorId":0,"taskId":"yc-app-1"}`))
					case "/getTaskResult":
						_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"tok-yc-app"}}`))
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(srv.Close)
				return srv
			},
		},
		{
			name:        "capsolver",
			cfgProvider: "Cap-Solver",
			taskType:    "ReCaptchaV3EnterpriseTaskProxyLess",
			useVaultKey: true,
			secretKey:   "cap+app/secret=202&key",
			startFakeSrv: func(t *testing.T, secret, wantTask string, hits *atomic.Int32) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/createTask":
						var body map[string]any
						_ = json.NewDecoder(r.Body).Decode(&body)
						task, _ := body["task"].(map[string]any)
						if body["clientKey"] != secret || task["type"] != wantTask {
							http.Error(w, "contract mismatch", http.StatusBadRequest)
							return
						}
						_, _ = w.Write([]byte(`{"errorId":0,"taskId":"cap-app-1"}`))
					case "/getTaskResult":
						_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"tok-cap-app","userAgent":"CapAppUA/1.0"}}`))
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(srv.Close)
				return srv
			},
		},
		{
			name:        "captcha_run",
			cfgProvider: "CaptchaRun",
			taskType:    "ReCaptchaV3",
			secretKey:   "cr+app/secret=303&key",
			startFakeSrv: func(t *testing.T, secret, wantTask string, hits *atomic.Int32) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					if r.Header.Get("Authorization") != "Bearer "+secret {
						http.Error(w, "unauthorized", http.StatusUnauthorized)
						return
					}
					w.Header().Set("Content-Type", "application/json")
					switch {
					case r.Method == http.MethodPost && r.URL.Path == "/v2/tasks":
						var body map[string]any
						_ = json.NewDecoder(r.Body).Decode(&body)
						if body["captchaType"] != wantTask {
							http.Error(w, "bad captchaType", http.StatusBadRequest)
							return
						}
						_, _ = w.Write([]byte(`{"taskId":"cr-app-1"}`))
					case r.Method == http.MethodGet && r.URL.Path == "/v2/tasks/cr-app-1":
						_, _ = w.Write([]byte(`{"taskId":"cr-app-1","status":"Success","response":{"gRecaptchaResponse":"tok-cr-app"}}`))
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(srv.Close)
				return srv
			},
		},
		{
			name:        "2captcha",
			cfgProvider: "TwoCaptcha",
			taskType:    "RecaptchaV3TaskProxyless",
			useVaultKey: true,
			secretKey:   "2cap+app/secret=404&key",
			startFakeSrv: func(t *testing.T, secret, wantTask string, hits *atomic.Int32) *httptest.Server {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					hits.Add(1)
					w.Header().Set("Content-Type", "application/json")
					switch r.URL.Path {
					case "/createTask":
						var body map[string]any
						_ = json.NewDecoder(r.Body).Decode(&body)
						task, _ := body["task"].(map[string]any)
						if body["clientKey"] != secret || task["type"] != wantTask {
							http.Error(w, "contract mismatch", http.StatusBadRequest)
							return
						}
						_, _ = w.Write([]byte(`{"errorId":0,"taskId":404001}`))
					case "/getTaskResult":
						_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"tok-2cap-app"}}`))
					default:
						http.NotFound(w, r)
					}
				}))
				t.Cleanup(srv.Close)
				return srv
			},
		},
	}

	for _, tc := range providers {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			dataDir := t.TempDir()
			seedFlowVaultSession(t, dataDir, "flow-1", "flow-"+tc.name+"@example.com")

			if tc.useVaultKey {
				key, err := config.ResolveVaultKey(dataDir)
				if err != nil {
					t.Fatal(err)
				}
				fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
				clear(key)
				if err != nil {
					t.Fatal(err)
				}
				if err := fv.Set("flow/captcha/"+tc.name, vault.NewSecretString(tc.secretKey)); err != nil {
					t.Fatal(err)
				}
			}

			var captchaHits atomic.Int32
			captchaSrv := tc.startFakeSrv(t, tc.secretKey, tc.taskType, &captchaHits)
			pngBytes := makeFlowTestPNG(t, color.RGBA{R: 50, G: 140, B: 210, A: 255})
			flowSrv, _, imageCalls := startFakeFlowServer(t, pngBytes)

			capCfg := &config.CaptchaConfig{
				Provider: tc.cfgProvider,
				BaseURL:  captchaSrv.URL,
				TaskType: tc.taskType,
			}
			if tc.useVaultKey {
				capCfg.VaultKey = "flow/captcha/" + tc.name
			} else {
				capCfg.APIKey = tc.secretKey
			}

			cfg := config.Config{
				DataDir:    dataDir,
				ListenAddr: "127.0.0.1:0",
				Providers: map[string]config.ProviderConfig{
					"flow": {
						Endpoint: flowSrv.URL,
						Captcha:  capCfg,
						Accounts: []config.AccountConfig{
							{
								ID:             "flow-1",
								Enabled:        true,
								MaxConcurrency: 1,
								Buckets: []config.BucketConfig{
									{Kind: domain.BucketMonthlySub, Remaining: 50, KnownExact: true},
								},
							},
						},
					},
				},
			}

			rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
			if err != nil {
				t.Fatalf("BuildFromConfig(%s): %v", tc.name, err)
			}
			defer func() { _ = rt.Close(ctx) }()

			submitted, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
				IdempotencyKey: "idem-app-" + tc.name,
				Kind:           domain.MediaImage,
				Model:          "gemini-3.1-flash-image",
				Prompt:         "watercolor harbor",
			})
			if err != nil {
				t.Fatalf("SubmitJob(%s): %v", tc.name, err)
			}
			finalRec := waitAppJobTerminal(t, rt, submitted.JobID)
			if finalRec.Phase != domain.PhaseSucceeded {
				t.Fatalf("expected succeeded job for %s, got %+v", tc.name, finalRec)
			}
			if captchaHits.Load() < 2 {
				t.Fatalf("expected >=2 captcha HTTP calls (create+poll) for %s, got %d", tc.name, captchaHits.Load())
			}
			if imageCalls.Load() != 1 {
				t.Fatalf("expected 1 image generation call for %s, got %d", tc.name, imageCalls.Load())
			}
		})
	}
}

func TestBuildFromConfigTwoCaptchaQueryFailureNeverLeaksKeyInJobError(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()
	seedFlowVaultSession(t, dataDir, "flow-1", "flow-2cap-leak@example.com")

	secret := "2cap+e2e/secret=909&leak%33"
	closedSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	pngBytes := makeFlowTestPNG(t, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	flowSrv, _, imageCalls := startFakeFlowServer(t, pngBytes)

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "2captcha",
					APIKey:   secret,
					BaseURL:  closedURL + "/in.php",
				},
				Accounts: []config.AccountConfig{
					{
						ID:             "flow-1",
						Enabled:        true,
						MaxConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 50, KnownExact: true},
						},
					},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	submitted, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		IdempotencyKey: "idem-2cap-no-leak",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "a misty forest",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	finalRec := waitAppJobTerminal(t, rt, submitted.JobID)
	if finalRec.Phase != domain.PhaseFailed || finalRec.Error == nil {
		t.Fatalf("expected failed job with error, got %+v", finalRec)
	}
	if finalRec.Error.Code == "submit_uncertain" {
		t.Fatalf("captcha failure must not be submit_uncertain: %+v", finalRec.Error)
	}
	for _, needle := range []string{secret, url.QueryEscape(secret), strings.ToLower(url.QueryEscape(secret))} {
		if strings.Contains(finalRec.Error.Message, needle) {
			t.Fatalf("job error leaked 2Captcha key %q in %q", needle, finalRec.Error.Message)
		}
	}
	if imageCalls.Load() != 0 {
		t.Fatalf("expected 0 image generation calls on captcha failure, got %d", imageCalls.Load())
	}
}
