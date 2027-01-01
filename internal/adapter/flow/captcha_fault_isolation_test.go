package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func TestCaptchaProviderErrorsWrapExternalInfraAcrossAllProviders(t *testing.T) {
	t.Parallel()

	const secretKey = "cap-secret-key-xyz-9988"

	closedSrv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closedSrv.URL
	closedSrv.Close()

	providers := []string{
		CaptchaProviderYesCaptcha,
		CaptchaProviderCapSolver,
		CaptchaProviderCaptchaRun,
		CaptchaProviderTwoCaptcha,
	}

	modes := []string{
		"zero_balance",
		"invalid_key",
		"http_404",
		"http_503",
		"http_429",
		"poll_timeout",
		"network_error",
		"missing_key",
	}

	for _, provider := range providers {
		for _, mode := range modes {
			t.Run(provider+"/"+mode, func(t *testing.T) {
				var baseURL string
				var srv *httptest.Server
				switch mode {
				case "network_error":
					baseURL = closedURL
				case "missing_key":
					baseURL = "http://127.0.0.1:1"
				default:
					srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						w.Header().Set("Content-Type", "application/json")
						switch mode {
						case "zero_balance":
							_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_ZERO_BALANCE","errorDescription":"zero balance key=%s"}`, secretKey)
						case "invalid_key":
							_, _ = fmt.Fprintf(w, `{"errorId":1,"errorCode":"ERROR_KEY_DOES_NOT_EXIST","errorDescription":"invalid key=%s"}`, secretKey)
						case "http_404":
							w.WriteHeader(http.StatusNotFound)
							_, _ = fmt.Fprintf(w, `not found key=%s`, secretKey)
						case "http_503":
							w.WriteHeader(http.StatusServiceUnavailable)
							_, _ = fmt.Fprintf(w, `unavailable key=%s`, secretKey)
						case "http_429":
							w.WriteHeader(http.StatusTooManyRequests)
							_, _ = fmt.Fprintf(w, `HTTP 429 too many requests key=%s`, secretKey)
						case "poll_timeout":
							if strings.Contains(r.URL.Path, "createTask") || r.Method == http.MethodPost && strings.Contains(r.URL.Path, "/v2/tasks") {
								_, _ = w.Write([]byte(`{"errorId":0,"taskId":"t-timeout","status":"processing"}`))
								return
							}
							_, _ = w.Write([]byte(`{"errorId":0,"status":"processing"}`))
						}
					}))
					defer srv.Close()
					baseURL = srv.URL
				}

				apiKey := secretKey
				if mode == "missing_key" {
					apiKey = ""
				}
				solver, err := NewCaptchaSolver(CaptchaConfig{
					Provider:        provider,
					BaseURL:         baseURL,
					APIKey:          apiKey,
					PollInterval:    time.Millisecond,
					MaxPollAttempts: 2,
				})
				if err != nil {
					t.Fatalf("NewCaptchaSolver: %v", err)
				}

				_, solveErr := solver.Solve(t.Context(), CaptchaRequest{})
				if solveErr == nil {
					t.Fatalf("expected error for %s/%s", provider, mode)
				}
				if !errors.Is(solveErr, ErrCaptchaFailed) || !errors.Is(solveErr, ErrCaptchaProviderFailed) || !errors.Is(solveErr, adapter.ErrExternalInfraFailed) {
					t.Fatalf("expected ErrCaptchaFailed + ErrCaptchaProviderFailed + ErrExternalInfraFailed, got %v", solveErr)
				}
				if isRetryableCaptchaRejection(solveErr) {
					t.Fatalf("captcha provider error must not be treated as retryable unusual-activity rejection: %v", solveErr)
				}
				if strings.Contains(solveErr.Error(), secretKey) {
					t.Fatalf("error leaked captcha API key: %v", solveErr)
				}
			})
		}
	}
}

func TestCaptchaProviderVsUnusualActivityClassificationAndJournalCodes(t *testing.T) {
	t.Parallel()

	t.Run("provider_error_with_unusual_activity_text_stays_external_infra", func(t *testing.T) {
		err := wrapCaptchaProviderError(errors.New("solver echoed PUBLIC_ERROR_UNUSUAL_ACTIVITY and key=my-secret-123"), "my-secret-123")
		if !errors.Is(err, ErrCaptchaProviderFailed) || !errors.Is(err, adapter.ErrExternalInfraFailed) {
			t.Fatalf("expected ErrCaptchaProviderFailed + ErrExternalInfraFailed, got %v", err)
		}
		if isRetryableCaptchaRejection(err) {
			t.Fatalf("provider error must never trigger unusual-activity retry loop: %v", err)
		}
		if got := errorCodeFor(err); got != captchaProviderFailedErrorCode {
			t.Fatalf("errorCodeFor = %q, want %q", got, captchaProviderFailedErrorCode)
		}
		if strings.Contains(err.Error(), "my-secret-123") {
			t.Fatalf("leaked secret: %v", err)
		}
	})

	t.Run("unusual_activity_api_error_is_not_external_infra", func(t *testing.T) {
		apiErr := newUnusualActivityAPIError(http.StatusForbidden, "PUBLIC_ERROR_UNUSUAL_ACTIVITY", true)
		if !apiErr.IsUnusualActivity() {
			t.Fatalf("expected IsUnusualActivity() == true")
		}
		if errors.Is(apiErr, ErrCaptchaProviderFailed) || errors.Is(apiErr, adapter.ErrExternalInfraFailed) {
			t.Fatalf("unusual activity must not wrap ErrCaptchaProviderFailed/ErrExternalInfraFailed: %v", apiErr)
		}
		if got := errorCodeFor(apiErr); got != captchaFailedErrorCode {
			t.Fatalf("errorCodeFor = %q, want %q", got, captchaFailedErrorCode)
		}
	})

	t.Run("prepare_missing_solver_and_missing_key_wrap_external_infra", func(t *testing.T) {
		ctx := t.Context()
		v := newTestVault(t)
		seedFlowSession(t, v, "flow-prep", "prep@example.com")

		adpNoSolver, err := New(ctx, Config{
			BaseURL:  "http://127.0.0.1:1",
			Vault:    v,
			Accounts: map[string]AccountConfig{"flow-prep": {}},
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adpNoSolver.Close() }()

		_, prepErr := adpNoSolver.Prepare(ctx, "flow-prep", domain.JobSpec{
			IdempotencyKey: "prep-no-solver",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "sunset",
		})
		if !errors.Is(prepErr, ErrCaptchaProviderFailed) || !errors.Is(prepErr, adapter.ErrExternalInfraFailed) {
			t.Fatalf("expected Prepare nil solver to wrap ErrCaptchaProviderFailed + ErrExternalInfraFailed, got %v", prepErr)
		}

		adpMissingKey, err := New(ctx, Config{
			BaseURL:  "http://127.0.0.1:1",
			Vault:    v,
			Accounts: map[string]AccountConfig{"flow-prep": {}},
			CaptchaConfig: &CaptchaConfig{
				Provider: CaptchaProviderYesCaptcha,
				VaultKey: "flow/missing-key",
			},
		})
		if err != nil {
			t.Fatalf("flow.New missing key: %v", err)
		}
		defer func() { _ = adpMissingKey.Close() }()

		_, prepKeyErr := adpMissingKey.Prepare(ctx, "flow-prep", domain.JobSpec{
			IdempotencyKey: "prep-missing-key",
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image",
			Prompt:         "sunset",
		})
		if !errors.Is(prepKeyErr, ErrCaptchaProviderFailed) || !errors.Is(prepKeyErr, adapter.ErrExternalInfraFailed) {
			t.Fatalf("expected Prepare missing key to wrap ErrCaptchaProviderFailed + ErrExternalInfraFailed, got %v", prepKeyErr)
		}
	})

	t.Run("post_commit_retry_and_upsample_solver_failure_record_provider_error_code", func(t *testing.T) {
		ctx := t.Context()
		v := newTestVault(t)
		seedFlowSession(t, v, "flow-post", "post@example.com")
		projectUUID := uuid.NewString()
		mediaUUID := uuid.NewString()

		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "9", "at-9")))
				return
			}
			rpcID, _, _ := decodeBatchExecuteArg(t, r)
			switch rpcID {
			case rpcCreateProject:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
			case rpcGenerateImage:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, srv.URL + "/image/" + mediaUUID + ".png"}}}))))
			default:
				http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		var calls atomic.Int32
		solver := &stubCaptchaSolver{
			fn: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
				if calls.Add(1) == 1 {
					return CaptchaSolution{Token: "base-tok-secret-111"}, nil
				}
				return CaptchaSolution{}, errors.New("ERROR_ZERO_BALANCE during upsample base-tok-secret-111")
			},
		}
		adp, err := New(ctx, Config{
			BaseURL:    srv.URL,
			Vault:      v,
			AssetStore: staging.NewMemoryAssetStore(),
			Accounts:   map[string]AccountConfig{"flow-post": {Tier: domain.FlowTierUlt}},
			Captcha:    solver,
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		idem := "post-upsample-zero-balance"
		prep, err := adp.Prepare(ctx, "flow-post", domain.JobSpec{
			IdempotencyKey: idem,
			Kind:           domain.MediaImage,
			Model:          "gemini-3.1-flash-image-2k",
			Resolution:     "2k",
			Prompt:         "crystal prism",
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		_, subErr := adp.Submit(ctx, prep)
		if !errors.Is(subErr, ErrCaptchaProviderFailed) || !errors.Is(subErr, adapter.ErrExternalInfraFailed) {
			t.Fatalf("expected post-commit solver outage to wrap ErrCaptchaProviderFailed + ErrExternalInfraFailed, got %v", subErr)
		}
		if strings.Contains(subErr.Error(), "base-tok-secret-111") {
			t.Fatalf("Submit error leaked solved captcha token: %v", subErr)
		}

		st, recErr := adp.Reconcile(ctx, "flow-post", idem)
		if recErr != nil {
			t.Fatalf("Reconcile: %v", recErr)
		}
		if st.Phase != domain.PhaseFailed || st.ErrorCode != captchaProviderFailedErrorCode {
			t.Fatalf("expected Reconcile failed/%s, got %+v", captchaProviderFailedErrorCode, st)
		}
		if strings.Contains(st.ErrorText, "base-tok-secret-111") {
			t.Fatalf("Reconcile error text leaked solved captcha token: %q", st.ErrorText)
		}
	})
}
