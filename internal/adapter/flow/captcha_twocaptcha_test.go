package flow

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestTwoCaptchaV2AndLegacyV1ContractAndQueryKeyRedaction(t *testing.T) {
	t.Parallel()

	t.Run("v2_json_api_default_and_custom_task_type_with_injected_client", func(t *testing.T) {
		for _, customTask := range []string{"", "RecaptchaV3EnterpriseTaskProxyless"} {
			wantTask := DefaultTwoCaptchaTask
			if customTask != "" {
				wantTask = customTask
			}

			var pollCalls atomic.Int32
			var injectedHits atomic.Int32
			projectURL := DefaultBaseURL + "/project/p-2c"

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Proxy-Probe") != "2captcha-proxy" {
					t.Errorf("missing injected proxy header")
				}
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/createTask":
					var body map[string]any
					_ = json.NewDecoder(r.Body).Decode(&body)
					if body["clientKey"] != "2cap-v2-key" {
						t.Errorf("unexpected clientKey: %v", body["clientKey"])
					}
					task, _ := body["task"].(map[string]any)
					if task["type"] != wantTask ||
						task["websiteURL"] != projectURL ||
						task["websiteKey"] != DefaultRecaptchaSiteKey ||
						task["pageAction"] != ImageGenerationAction ||
						task["isEnterprise"] != true ||
						task["minScore"] != 0.9 {
						t.Errorf("unexpected 2Captcha v2 task: %+v", task)
					}
					_, _ = w.Write([]byte(`{"errorId":0,"taskId":987654321}`))
				case "/getTaskResult":
					raw, _ := io.ReadAll(r.Body)
					if !strings.Contains(string(raw), `"taskId":987654321`) {
						t.Errorf("expected integer taskId preserved in JSON, got %s", string(raw))
					}
					if pollCalls.Add(1) == 1 {
						_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
						return
					}
					_, _ = w.Write([]byte(`{"errorId":0,"status":"ready","solution":{"token":"2cap-v2-tok","userAgent":"TwoCapUA/2.0"}}`))
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()

			injectedClient := &http.Client{
				Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
					injectedHits.Add(1)
					cloned := req.Clone(req.Context())
					cloned.Header.Set("X-Proxy-Probe", "2captcha-proxy")
					return srv.Client().Transport.RoundTrip(cloned)
				}),
			}

			solver, err := NewCaptchaSolver(CaptchaConfig{
				Provider:        "two_captcha",
				BaseURL:         srv.URL,
				APIKey:          "2cap-v2-key",
				TaskType:        customTask,
				PollInterval:    2 * time.Millisecond,
				MaxPollAttempts: 4,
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
			if sol.Token != "2cap-v2-tok" || sol.UserAgent != "TwoCapUA/2.0" {
				t.Fatalf("unexpected solution: %+v", sol)
			}
			if pollCalls.Load() != 2 || injectedHits.Load() != 3 {
				t.Fatalf("unexpected counts poll=%d injected=%d", pollCalls.Load(), injectedHits.Load())
			}
		}
	})

	t.Run("legacy_v1_query_protocol_polling_and_success", func(t *testing.T) {
		secret := "2cap+query/secret=key&v1%88"
		var polls atomic.Int32
		projectURL := DefaultBaseURL + "/project/p-v1"

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("key") != secret {
				t.Errorf("expected query key, got %q", r.URL.Query().Get("key"))
			}
			switch r.URL.Path {
			case "/in.php":
				if r.URL.Query().Get("method") != "userrecaptcha" ||
					r.URL.Query().Get("googlekey") != DefaultRecaptchaSiteKey ||
					r.URL.Query().Get("pageurl") != projectURL ||
					r.URL.Query().Get("action") != ImageGenerationAction {
					t.Errorf("unexpected in.php query: %s", r.URL.RawQuery)
				}
				_, _ = w.Write([]byte(`{"status":1,"request":"50970709412"}`))
			case "/res.php":
				if r.URL.Query().Get("id") != "50970709412" || r.URL.Query().Get("action") != "get" {
					t.Errorf("unexpected res.php query: %s", r.URL.RawQuery)
				}
				if polls.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"status":0,"request":"CAPCHA_NOT_READY"}`))
					return
				}
				_, _ = w.Write([]byte(`{"status":1,"request":"2cap-v1-solved-tok"}`))
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()

		solver, err := NewCaptchaSolver(CaptchaConfig{
			Provider:        CaptchaProviderTwoCaptcha,
			BaseURL:         srv.URL + "/in.php",
			APIKey:          secret,
			PollInterval:    2 * time.Millisecond,
			MaxPollAttempts: 4,
		})
		if err != nil {
			t.Fatal(err)
		}

		sol, err := solver.Solve(t.Context(), CaptchaRequest{
			WebsiteURL: projectURL,
			WebsiteKey: DefaultRecaptchaSiteKey,
			PageAction: ImageGenerationAction,
		})
		if err != nil {
			t.Fatalf("Solve legacy v1 failed: %v", err)
		}
		if sol.Token != "2cap-v1-solved-tok" {
			t.Fatalf("unexpected v1 token: %+v", sol)
		}
	})

	t.Run("url_error_http_error_and_business_error_never_leak_query_or_encoded_key", func(t *testing.T) {
		secret := "2cap+query/secret=key&leak%77"

		closedSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
		closedURL := closedSrv.URL
		closedSrv.Close()

		v1NetSolver, err := NewCaptchaSolver(CaptchaConfig{
			Provider: CaptchaProviderTwoCaptcha,
			BaseURL:  closedURL + "/in.php",
			APIKey:   secret,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, netErr := v1NetSolver.Solve(t.Context(), CaptchaRequest{})
		assertNoKeyLeak(t, netErr, secret)

		hangSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/in.php" {
				_, _ = w.Write([]byte(`{"status":1,"request":"555"}`))
				return
			}
			<-r.Context().Done()
		}))
		defer hangSrv.Close()

		v1TimeoutSolver, err := NewCaptchaSolver(CaptchaConfig{
			Provider:     CaptchaProviderTwoCaptcha,
			BaseURL:      hangSrv.URL,
			TaskType:     "userrecaptcha",
			APIKey:       secret,
			PollInterval: time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		shortCtx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		defer cancel()
		_, timeoutErr := v1TimeoutSolver.Solve(shortCtx, CaptchaRequest{})
		assertNoKeyLeak(t, timeoutErr, secret)

		httpErrSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("error for raw=" + secret + " encoded=" + r.URL.RawQuery))
		}))
		defer httpErrSrv.Close()

		v1HTTPSolver, err := NewCaptchaSolver(CaptchaConfig{
			Provider: CaptchaProviderTwoCaptcha,
			BaseURL:  httpErrSrv.URL + "/in.php",
			APIKey:   secret,
		})
		if err != nil {
			t.Fatal(err)
		}
		_, httpErr := v1HTTPSolver.Solve(t.Context(), CaptchaRequest{})
		assertNoKeyLeak(t, httpErr, secret)

		bizSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/in.php" {
				_, _ = w.Write([]byte(`{"status":0,"request":"ERROR_WRONG_USER_KEY","error_text":"invalid key ` + secret + `"}`))
				return
			}
			_, _ = w.Write([]byte(`{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"zero balance for ` + url.QueryEscape(secret) + `"}`))
		}))
		defer bizSrv.Close()

		for _, cfg := range []CaptchaConfig{
			{Provider: CaptchaProviderTwoCaptcha, BaseURL: bizSrv.URL, APIKey: secret},
			{Provider: CaptchaProviderTwoCaptcha, BaseURL: bizSrv.URL + "/in.php", APIKey: secret},
		} {
			s, err := NewCaptchaSolver(cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, bizErr := s.Solve(t.Context(), CaptchaRequest{})
			assertNoKeyLeak(t, bizErr, secret)
		}
	})
}

func TestCaptchaRedirectGuardImmediateSolveAndTaskIDValidation(t *testing.T) {
	t.Parallel()

	t.Run("redirect_not_followed_no_referer_or_bearer_leak", func(t *testing.T) {
		secret := "redir+secret/key=2026&tok%55"
		var evilHits atomic.Int32
		evilTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			evilHits.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		defer evilTarget.Close()

		redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, evilTarget.URL+"/collect", http.StatusFound)
		}))
		defer redirSrv.Close()

		for _, cfg := range []CaptchaConfig{
			{Provider: CaptchaProviderTwoCaptcha, BaseURL: redirSrv.URL + "/in.php", APIKey: secret},
			{Provider: CaptchaProviderCaptchaRun, BaseURL: redirSrv.URL, APIKey: secret},
		} {
			solver, err := NewCaptchaSolver(cfg)
			if err != nil {
				t.Fatal(err)
			}
			_, solveErr := solver.Solve(t.Context(), CaptchaRequest{})
			assertNoKeyLeak(t, solveErr, secret)
		}
		if evilHits.Load() != 0 {
			t.Fatalf("expected 0 requests forwarded to redirect target, got %d", evilHits.Load())
		}
	})

	t.Run("captcharun_immediate_create_solution_without_task_id", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"Success","response":{"gRecaptchaResponse":"cr-immediate-tok","userAgent":"CRImmediate/1.0"}}`))
		}))
		defer srv.Close()

		solver, err := NewCaptchaSolver(CaptchaConfig{
			Provider: CaptchaProviderCaptchaRun,
			BaseURL:  srv.URL,
			APIKey:   "cr-imm-key",
		})
		if err != nil {
			t.Fatal(err)
		}
		sol, err := solver.Solve(t.Context(), CaptchaRequest{})
		if err != nil {
			t.Fatalf("expected immediate Captcha.run solution, got %v", err)
		}
		if sol.Token != "cr-immediate-tok" || sol.UserAgent != "CRImmediate/1.0" || calls.Load() != 1 {
			t.Fatalf("unexpected immediate result sol=%+v calls=%d", sol, calls.Load())
		}
	})

	t.Run("task_id_rejects_float_scientific_zero_and_non_id", func(t *testing.T) {
		for _, bad := range []string{`0`, `0.0`, `0e0`, `123.45`, `1e5`, `-9`, `true`, `false`, `""`, `"   "`, `null`, `{}`, `[]`} {
			if _, _, ok := parseCaptchaTaskID(json.RawMessage(bad)); ok {
				t.Fatalf("parseCaptchaTaskID(%s) unexpectedly succeeded", bad)
			}
		}
		for _, good := range []string{`1`, `987654321`, `"task-uuid-1"`} {
			if _, _, ok := parseCaptchaTaskID(json.RawMessage(good)); !ok {
				t.Fatalf("parseCaptchaTaskID(%s) unexpectedly failed", good)
			}
		}
	})
}
