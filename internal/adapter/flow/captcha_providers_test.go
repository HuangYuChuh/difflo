package flow

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

func assertNoKeyLeak(t *testing.T, err error, secret string) {
	t.Helper()
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, ErrCaptchaFailed) {
		t.Fatalf("expected ErrCaptchaFailed, got %v", err)
	}
	msg := err.Error()
	qe := url.QueryEscape(secret)
	pe := url.PathEscape(secret)
	htmlEsc := strings.ReplaceAll(secret, "&", "&amp;")
	for _, needle := range []string{
		secret,
		qe,
		strings.ToLower(qe),
		pe,
		strings.ToLower(pe),
		htmlEsc,
	} {
		if needle != "" && strings.Contains(msg, needle) {
			t.Fatalf("error message leaked secret variant %q in %q", needle, msg)
		}
	}
}

func TestNormalizeCaptchaProviderAndFactory(t *testing.T) {
	t.Parallel()

	cases := []struct {
		raw  string
		want string
	}{
		{"", CaptchaProviderYesCaptcha},
		{"   ", CaptchaProviderYesCaptcha},
		{"yescaptcha", CaptchaProviderYesCaptcha},
		{"  Yes_Captcha ", CaptchaProviderYesCaptcha},
		{"YES-CAPTCHA", CaptchaProviderYesCaptcha},
		{"capsolver", CaptchaProviderCapSolver},
		{"Cap_Solver", CaptchaProviderCapSolver},
		{"CAP-SOLVER", CaptchaProviderCapSolver},
		{"captcha.run", CaptchaProviderCaptchaRun},
		{"CaptchaRun", CaptchaProviderCaptchaRun},
		{"captcha_run", CaptchaProviderCaptchaRun},
		{"CAPTCHA-RUN", CaptchaProviderCaptchaRun},
		{"2captcha", CaptchaProviderTwoCaptcha},
		{"2_Captcha", CaptchaProviderTwoCaptcha},
		{"2-CAPTCHA", CaptchaProviderTwoCaptcha},
		{"twocaptcha", CaptchaProviderTwoCaptcha},
		{"Two_Captcha", CaptchaProviderTwoCaptcha},
		{"TWO-CAPTCHA", CaptchaProviderTwoCaptcha},
	}

	for _, tc := range cases {
		got, err := NormalizeCaptchaProvider(tc.raw)
		if err != nil {
			t.Fatalf("NormalizeCaptchaProvider(%q) unexpected error: %v", tc.raw, err)
		}
		if got != tc.want {
			t.Fatalf("NormalizeCaptchaProvider(%q) = %q, want %q", tc.raw, got, tc.want)
		}
		solver, err := NewCaptchaSolver(CaptchaConfig{
			Provider: tc.raw,
			APIKey:   "key-ok",
		})
		if err != nil {
			t.Fatalf("NewCaptchaSolver(%q) unexpected error: %v", tc.raw, err)
		}
		validator, ok := solver.(CaptchaConfigValidator)
		if !ok {
			t.Fatalf("solver for %q does not implement CaptchaConfigValidator", tc.raw)
		}
		if err := validator.ValidateConfigured(); err != nil {
			t.Fatalf("ValidateConfigured(%q): %v", tc.raw, err)
		}
	}

	for _, invalid := range []string{"anticaptcha", "ezcaptcha", "browser", "unknown"} {
		if _, err := NormalizeCaptchaProvider(invalid); !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed for NormalizeCaptchaProvider(%q), got %v", invalid, err)
		}
		if _, err := NewCaptchaSolver(CaptchaConfig{Provider: invalid, APIKey: "k"}); !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed for NewCaptchaSolver(%q), got %v", invalid, err)
		}
	}

	badURL := (&url.URL{
		Scheme: "ftp",
		User:   url.UserPassword("user", "badSecret999"),
		Host:   "127.0.0.1:21",
	}).String()
	for _, prov := range []string{
		CaptchaProviderYesCaptcha,
		CaptchaProviderCapSolver,
		CaptchaProviderCaptchaRun,
		CaptchaProviderTwoCaptcha,
	} {
		_, err := NewCaptchaSolver(CaptchaConfig{
			Provider: prov,
			BaseURL:  badURL,
			APIKey:   "k",
		})
		assertNoKeyLeak(t, err, "badSecret999")
	}
}

func TestYesCaptchaCustomTaskInjectedClientAndExhaustion(t *testing.T) {
	t.Parallel()

	var injectedHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Proxy-Probe") != "yescaptcha-proxy" {
			t.Errorf("missing proxy header")
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/createTask":
			var body map[string]any
			_ = json.NewDecoder(r.Body).Decode(&body)
			task, _ := body["task"].(map[string]any)
			if task["type"] != "RecaptchaV3TaskProxylessM1S7" || task["minScore"] != 0.7 {
				t.Errorf("unexpected custom YesCaptcha task: %+v", task)
			}
			_, _ = w.Write([]byte(`{"errorId":0,"taskId":"yc-custom-1"}`))
		case "/getTaskResult":
			_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"yc-tok-s7"}}`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	injectedClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			injectedHits.Add(1)
			cloned := req.Clone(req.Context())
			cloned.Header.Set("X-Proxy-Probe", "yescaptcha-proxy")
			return srv.Client().Transport.RoundTrip(cloned)
		}),
	}

	solver, err := NewCaptchaSolver(CaptchaConfig{
		Provider: "yes-captcha",
		BaseURL:  srv.URL,
		APIKey:   "yc-key",
		TaskType: "RecaptchaV3TaskProxylessM1S7",
		HTTPClient: &http.Client{
			Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
				return nil, errors.New("default client must not be used")
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	sol, err := solver.Solve(t.Context(), CaptchaRequest{
		WebsiteURL: DefaultBaseURL + "/project/p-yc",
		HTTPClient: injectedClient,
	})
	if err != nil || sol.Token != "yc-tok-s7" || injectedHits.Load() != 2 {
		t.Fatalf("unexpected YesCaptcha result sol=%+v err=%v hits=%d", sol, err, injectedHits.Load())
	}

	slotSecret := "yc+slot/secret=key&55%12"
	slotSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"ERROR_NO_SLOT_AVAILABLE","errorDescription":"no slot for ` + slotSecret + `"}`))
	}))
	defer slotSrv.Close()

	slotSolver, err := NewYesCaptchaSolver(YesCaptchaConfig{
		BaseURL:     slotSrv.URL,
		APIKey:      slotSecret,
		SlotBackoff: []time.Duration{time.Millisecond},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, slotErr := slotSolver.Solve(t.Context(), CaptchaRequest{})
	assertNoKeyLeak(t, slotErr, slotSecret)
}

func TestCapSolverContractPollingProxyAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("default_and_custom_task_type_polling_and_injected_http_client", func(t *testing.T) {
		for _, customTask := range []string{"", "ReCaptchaV3M1TaskProxyLess"} {
			wantTask := DefaultCapSolverTask
			if customTask != "" {
				wantTask = customTask
			}

			var createCalls atomic.Int32
			var pollCalls atomic.Int32
			var injectedHits atomic.Int32
			projectURL := DefaultBaseURL + "/project/p-cap"

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Proxy-Probe") != "via-account-proxy" {
					t.Errorf("expected injected HTTPClient header, got %q", r.Header.Get("X-Proxy-Probe"))
				}
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/createTask":
					if r.Method != http.MethodPost {
						t.Errorf("unexpected method %s", r.Method)
					}
					createCalls.Add(1)
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["clientKey"] != "cap-key-123" {
						t.Errorf("unexpected clientKey: %v", body["clientKey"])
					}
					if _, hasSoftID := body["softID"]; hasSoftID {
						t.Errorf("CapSolver must not send YesCaptcha softID")
					}
					task, _ := body["task"].(map[string]any)
					if task["type"] != wantTask || task["websiteURL"] != projectURL || task["websiteKey"] != DefaultRecaptchaSiteKey || task["pageAction"] != ImageGenerationAction || task["userAgent"] != "ReqUA/1.0" {
						t.Errorf("unexpected CapSolver task payload: %+v", task)
					}
					_, _ = w.Write([]byte(`{"errorId":0,"taskId":"cap-task-77"}`))
				case "/getTaskResult":
					n := pollCalls.Add(1)
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["clientKey"] != "cap-key-123" || body["taskId"] != "cap-task-77" {
						t.Errorf("unexpected getTaskResult body: %+v", body)
					}
					if n < 3 {
						_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
						return
					}
					_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"gRecaptchaResponse":"cap-solved-token","userAgent":"CapUA/136"}}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			defaultBrokenClient := &http.Client{
				Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
					return nil, errors.New("solver default client must not be used when req.HTTPClient is set")
				}),
			}
			injectedClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					injectedHits.Add(1)
					cloned := req.Clone(req.Context())
					cloned.Header.Set("X-Proxy-Probe", "via-account-proxy")
					return srv.Client().Transport.RoundTrip(cloned)
				}),
			}

			v := newTestVault(t)
			if err := v.Set("flow/capsolver", vault.NewSecretString("cap-key-123")); err != nil {
				t.Fatal(err)
			}

			solver, err := NewCaptchaSolver(CaptchaConfig{
				Provider:        "Cap_Solver",
				BaseURL:         srv.URL,
				VaultKey:        "flow/capsolver",
				Vault:           v,
				TaskType:        customTask,
				HTTPClient:      defaultBrokenClient,
				PollInterval:    2 * time.Millisecond,
				MaxPollAttempts: 5,
			})
			if err != nil {
				t.Fatalf("NewCaptchaSolver: %v", err)
			}

			sol, err := solver.Solve(t.Context(), CaptchaRequest{
				WebsiteURL: projectURL,
				WebsiteKey: DefaultRecaptchaSiteKey,
				PageAction: ImageGenerationAction,
				UserAgent:  "ReqUA/1.0",
				HTTPClient: injectedClient,
			})
			if err != nil {
				t.Fatalf("Solve failed: %v", err)
			}
			if sol.Token != "cap-solved-token" || sol.UserAgent != "CapUA/136" {
				t.Fatalf("unexpected solution: %+v", sol)
			}
			if createCalls.Load() != 1 || pollCalls.Load() != 3 || injectedHits.Load() != 4 {
				t.Fatalf("unexpected counts create=%d poll=%d injected=%d", createCalls.Load(), pollCalls.Load(), injectedHits.Load())
			}
		}
	})

	t.Run("errors_and_secret_redaction", func(t *testing.T) {
		secret := "cap+secret/key=2026&raw%42"
		for _, tc := range []struct {
			name    string
			handler http.HandlerFunc
		}{
			{
				name: "auth_error",
				handler: func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"ERROR_KEY_DENIED_ACCESS","errorDescription":"denied clientKey=` + secret + `"}`))
				},
			},
			{
				name: "zero_balance",
				handler: func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"balance 0 for ` + url.QueryEscape(secret) + `"}`))
				},
			},
			{
				name: "poll_task_failed",
				handler: func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/createTask" {
						_, _ = w.Write([]byte(`{"errorId":0,"taskId":"t1"}`))
						return
					}
					_, _ = w.Write([]byte(`{"errorId":0,"status":"failed","errorCode":"ERROR_CAPTCHA_UNSOLVABLE","errorDescription":"unsolvable ` + secret + `"}`))
				},
			},
			{
				name: "http_502_html_leak",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusBadGateway)
					_, _ = w.Write([]byte(`<html><body>gateway error for ` + strings.ReplaceAll(secret, "&", "&amp;") + `</body></html>`))
				},
			},
			{
				name: "poll_timeout",
				handler: func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/createTask" {
						_, _ = w.Write([]byte(`{"errorId":0,"taskId":"t2"}`))
						return
					}
					_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(tc.handler)
				defer srv.Close()

				solver, err := NewCaptchaSolver(CaptchaConfig{
					Provider:        CaptchaProviderCapSolver,
					BaseURL:         srv.URL,
					APIKey:          secret,
					PollInterval:    time.Millisecond,
					MaxPollAttempts: 2,
				})
				if err != nil {
					t.Fatal(err)
				}
				_, solveErr := solver.Solve(t.Context(), CaptchaRequest{})
				assertNoKeyLeak(t, solveErr, secret)
				if !strings.Contains(solveErr.Error(), CaptchaProviderCapSolver) {
					t.Fatalf("expected provider name in error: %v", solveErr)
				}
			})
		}
	})
}

func TestCaptchaRunContractPollingProxyAndErrors(t *testing.T) {
	t.Parallel()

	t.Run("default_and_custom_task_type_polling_and_injected_http_client", func(t *testing.T) {
		for _, customTask := range []string{"", "ReCaptchaV3Enterprise"} {
			wantTask := DefaultCaptchaRunTask
			if customTask != "" {
				wantTask = customTask
			}

			var createCalls atomic.Int32
			var pollCalls atomic.Int32
			var injectedHits atomic.Int32
			projectURL := DefaultBaseURL + "/project/p-cr"

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Proxy-Probe") != "captcharun-proxy" {
					t.Errorf("missing proxy header")
				}
				if r.Header.Get("Authorization") != "Bearer cr-token-secret-1" {
					t.Errorf("unexpected Authorization header: %q", r.Header.Get("Authorization"))
				}
				w.Header().Set("Content-Type", "application/json")

				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/v2/tasks":
					createCalls.Add(1)
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["captchaType"] != wantTask ||
						body["siteKey"] != DefaultRecaptchaSiteKey ||
						body["siteReferer"] != projectURL ||
						body["siteAction"] != ImageGenerationAction {
						t.Errorf("unexpected Captcha.run create payload: %+v", body)
					}
					_, _ = w.Write([]byte(`{"taskId":"cr-task-808"}`))
				case r.Method == http.MethodGet && r.URL.Path == "/v2/tasks/cr-task-808":
					if pollCalls.Add(1) < 3 {
						_, _ = w.Write([]byte(`{"taskId":"cr-task-808","status":"Working"}`))
						return
					}
					_, _ = w.Write([]byte(`{"taskId":"cr-task-808","status":"Success","response":{"gRecaptchaResponse":"cr-tok-777","userAgent":"CRBrowser/1.0"}}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			injectedClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					injectedHits.Add(1)
					cloned := req.Clone(req.Context())
					cloned.Header.Set("X-Proxy-Probe", "captcharun-proxy")
					return srv.Client().Transport.RoundTrip(cloned)
				}),
			}

			solver, err := NewCaptchaSolver(CaptchaConfig{
				Provider:        "captcha-run",
				BaseURL:         srv.URL,
				APIKey:          "cr-token-secret-1",
				TaskType:        customTask,
				PollInterval:    2 * time.Millisecond,
				MaxPollAttempts: 5,
				HTTPClient: &http.Client{
					Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
						return nil, errors.New("default HTTPClient must not be used")
					}),
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			sol, err := solver.Solve(t.Context(), CaptchaRequest{
				WebsiteURL: projectURL,
				WebsiteKey: DefaultRecaptchaSiteKey,
				PageAction: ImageGenerationAction,
				HTTPClient: injectedClient,
			})
			if err != nil {
				t.Fatalf("Solve failed: %v", err)
			}
			if sol.Token != "cr-tok-777" || sol.UserAgent != "CRBrowser/1.0" {
				t.Fatalf("unexpected solution: %+v", sol)
			}
			if createCalls.Load() != 1 || pollCalls.Load() != 3 || injectedHits.Load() != 4 {
				t.Fatalf("unexpected counts create=%d poll=%d injected=%d", createCalls.Load(), pollCalls.Load(), injectedHits.Load())
			}
		}
	})

	t.Run("errors_context_cancel_and_secret_redaction", func(t *testing.T) {
		secret := "cr+bearer/secret=8899&key%11"
		for _, tc := range []struct {
			name    string
			handler http.HandlerFunc
		}{
			{
				name: "http_401_unauthorized_echoing_bearer",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusUnauthorized)
					_, _ = w.Write([]byte(`{"error":"invalid token Authorization: Bearer ` + secret + `"}`))
				},
			},
			{
				name: "http_402_insufficient_balance",
				handler: func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(http.StatusPaymentRequired)
					_, _ = w.Write([]byte(`{"error":{"code":"INSUFFICIENT_BALANCE","message":"account ` + url.QueryEscape(secret) + ` has zero balance"}}`))
				},
			},
			{
				name: "poll_fail_status",
				handler: func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost {
						_, _ = w.Write([]byte(`{"id":9901}`))
						return
					}
					_, _ = w.Write([]byte(`{"id":9901,"status":"Fail","message":"solve failed for ` + secret + `"}`))
				},
			},
			{
				name: "poll_timeout",
				handler: func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodPost {
						_, _ = w.Write([]byte(`{"taskId":"t-timeout"}`))
						return
					}
					_, _ = w.Write([]byte(`{"taskId":"t-timeout","status":"Working"}`))
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				srv := httptest.NewServer(tc.handler)
				defer srv.Close()

				solver, err := NewCaptchaSolver(CaptchaConfig{
					Provider:        CaptchaProviderCaptchaRun,
					BaseURL:         srv.URL,
					APIKey:          secret,
					PollInterval:    time.Millisecond,
					MaxPollAttempts: 2,
				})
				if err != nil {
					t.Fatal(err)
				}
				_, solveErr := solver.Solve(t.Context(), CaptchaRequest{})
				assertNoKeyLeak(t, solveErr, secret)
				if !strings.Contains(solveErr.Error(), CaptchaProviderCaptchaRun) {
					t.Fatalf("expected provider name in error: %v", solveErr)
				}
			})
		}

		cancelCtx, cancel := context.WithCancel(t.Context())
		cancel()
		solver, err := NewCaptchaSolver(CaptchaConfig{
			Provider: CaptchaProviderCaptchaRun,
			APIKey:   secret,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, cancelErr := solver.Solve(cancelCtx, CaptchaRequest{})
		assertNoKeyLeak(t, cancelErr, secret)
	})
}

func TestAllCaptchaProvidersMissingKeyAndVaultValidation(t *testing.T) {
	t.Parallel()

	providers := []string{
		CaptchaProviderYesCaptcha,
		CaptchaProviderCapSolver,
		CaptchaProviderCaptchaRun,
		CaptchaProviderTwoCaptcha,
	}

	emptyVault := newTestVault(t)
	blankKeyVault := newTestVault(t)
	if err := blankKeyVault.Set("flow/blank", vault.NewSecretString("   ")); err != nil {
		t.Fatal(err)
	}

	for _, prov := range providers {
		for _, tc := range []struct {
			name string
			cfg  CaptchaConfig
		}{
			{
				name: prov + "_missing_api_key",
				cfg:  CaptchaConfig{Provider: prov},
			},
			{
				name: prov + "_vault_key_without_vault",
				cfg:  CaptchaConfig{Provider: prov, VaultKey: "flow/k"},
			},
			{
				name: prov + "_vault_secret_not_found",
				cfg:  CaptchaConfig{Provider: prov, VaultKey: "flow/missing", Vault: emptyVault},
			},
			{
				name: prov + "_vault_secret_blank",
				cfg:  CaptchaConfig{Provider: prov, VaultKey: "flow/blank", Vault: blankKeyVault},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				solver, err := NewCaptchaSolver(tc.cfg)
				if err != nil {
					t.Fatalf("NewCaptchaSolver: %v", err)
				}
				validator := solver.(CaptchaConfigValidator)
				if err := validator.ValidateConfigured(); !errors.Is(err, ErrCaptchaFailed) {
					t.Fatalf("ValidateConfigured expected ErrCaptchaFailed, got %v", err)
				}
				if _, err := solver.Solve(t.Context(), CaptchaRequest{}); !errors.Is(err, ErrCaptchaFailed) {
					t.Fatalf("Solve expected ErrCaptchaFailed, got %v", err)
				}
			})
		}
	}
}
