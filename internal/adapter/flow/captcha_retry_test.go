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

func unusualActivityRPCBody(rpcID string, secret string) string {
	msg := "PUBLIC_ERROR_UNUSUAL_ACTIVITY " + secret
	return batchExecuteBody([]any{"wrb.fr", rpcID, nil, nil, nil, []any{7, "PERMISSION_DENIED", msg}, "generic"})
}

func TestClassifyUnusualActivityPriorityOverAuthAndBadRequest(t *testing.T) {
	t.Parallel()

	rpcErr := classifyRPCError([]any{7, "PERMISSION_DENIED", "PUBLIC_ERROR_UNUSUAL_ACTIVITY secret-tok"}, "secret-tok")
	if !errors.Is(rpcErr, ErrCaptchaFailed) {
		t.Fatalf("expected ErrCaptchaFailed for unusual activity RPC, got %v", rpcErr)
	}
	if errors.Is(rpcErr, ErrUnauthorized) || errors.Is(rpcErr, ErrBadRequest) {
		t.Fatalf("unusual activity must not classify as ErrUnauthorized or ErrBadRequest: %v", rpcErr)
	}
	if !isRetryableCaptchaRejection(rpcErr) {
		t.Fatalf("expected isRetryableCaptchaRejection=true for %v", rpcErr)
	}
	if strings.Contains(rpcErr.Error(), "secret-tok") {
		t.Fatalf("error leaked secret: %v", rpcErr)
	}

	httpErr := classifyHTTPError(http.StatusForbidden, []byte("PERMISSION_DENIED PUBLIC_ERROR_UNUSUAL_ACTIVITY secret-tok"), true, "secret-tok")
	if !errors.Is(httpErr, ErrCaptchaFailed) || !isRetryableCaptchaRejection(httpErr) {
		t.Fatalf("expected retryable ErrCaptchaFailed for 403 unusual activity, got %v", httpErr)
	}

	// Ordinary PERMISSION_DENIED and 401/403 must stay ErrUnauthorized.
	authRPCErr := classifyRPCError([]any{7, "PERMISSION_DENIED"})
	if !errors.Is(authRPCErr, ErrUnauthorized) || isRetryableCaptchaRejection(authRPCErr) {
		t.Fatalf("plain PERMISSION_DENIED must stay ErrUnauthorized, got %v", authRPCErr)
	}
	authHTTPErr := classifyHTTPError(http.StatusForbidden, []byte("forbidden"), true)
	if !errors.Is(authHTTPErr, ErrUnauthorized) || isRetryableCaptchaRejection(authHTTPErr) {
		t.Fatalf("plain 403 must stay ErrUnauthorized, got %v", authHTTPErr)
	}
}

func TestUnusualActivityRetryOnUploadImage(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "capup@example.com")
	store := staging.NewMemoryAssetStore()
	refMeta, _ := store.Save(ctx, "ref.png", staging.MimePNG, samplePNGBytes("ref-retry"))

	projectUUID := uuid.NewString()
	var uploadAttempts atomic.Int32
	var solveCount atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "1", "at-1")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcUploadImage:
			n := uploadAttempts.Add(1)
			if n <= 2 {
				_, _ = w.Write([]byte(unusualActivityRPCBody(rpcUploadImage, fmt.Sprintf("tok-%d", n))))
				return
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUploadImage, []any{srv.URL + "/image/" + uuid.NewString(), projectUUID}))))
		case rpcGenerateImage:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), srv.URL + "/image/final.png"}}}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{
		fn: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
			return CaptchaSolution{Token: fmt.Sprintf("tok-%d", solveCount.Add(1))}, nil
		},
	}
	adp, err := New(ctx, Config{
		BaseURL: srv.URL, Vault: v, AssetStore: store,
		Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: solver,
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cap-upload-ok", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image",
		Prompt: "with ref", ReferenceIDs: []string{refMeta.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if _, err := adp.Submit(ctx, prep); err != nil {
		t.Fatalf("expected upload retry to succeed on attempt 3, got %v", err)
	}
	if uploadAttempts.Load() != 3 {
		t.Fatalf("expected 3 maseQ attempts, got %d", uploadAttempts.Load())
	}
}

func TestUnusualActivityRetryOnGenerateImageAndExhaustion(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	projectUUID := uuid.NewString()

	for _, tc := range []struct {
		name      string
		failCount int32
		wantErr   bool
	}{
		{name: "retry_then_succeed", failCount: 2, wantErr: false},
		{name: "exhausted_3_attempts", failCount: 5, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := newTestVault(t)
			seedFlowSession(t, v, "flow-1", "capgen@example.com")
			var ogiCalls atomic.Int32
			var solveCount atomic.Int32

			var srv *httptest.Server
			srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "2", "at-2")))
					return
				}
				rpcID, _, _ := decodeBatchExecuteArg(t, r)
				switch rpcID {
				case rpcCreateProject:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
				case rpcGenerateImage:
					n := ogiCalls.Add(1)
					if n <= tc.failCount {
						_, _ = w.Write([]byte(unusualActivityRPCBody(rpcGenerateImage, fmt.Sprintf("gen-secret-%d", n))))
						return
					}
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{uuid.NewString(), srv.URL + "/image/ok.png"}}}))))
				default:
					http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
				}
			}))
			defer srv.Close()

			solver := &stubCaptchaSolver{
				fn: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					return CaptchaSolution{Token: fmt.Sprintf("gen-secret-%d", solveCount.Add(1))}, nil
				},
			}
			adp, err := New(ctx, Config{
				BaseURL: srv.URL, Vault: v,
				Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: solver,
			})
			if err != nil {
				t.Fatalf("flow.New: %v", err)
			}
			defer func() { _ = adp.Close() }()

			idem := "cap-gen-" + tc.name
			prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
				IdempotencyKey: idem, Kind: domain.MediaImage, Model: "gemini-3.1-flash-image", Prompt: "test",
			})
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			_, err = adp.Submit(ctx, prep)
			if tc.wantErr {
				if !errors.Is(err, ErrCaptchaFailed) {
					t.Fatalf("expected ErrCaptchaFailed on exhaustion, got %v", err)
				}
				if errors.Is(err, adapter.ErrSubmitUncertain) || errors.Is(err, ErrBadRequest) || errors.Is(err, ErrUnauthorized) {
					t.Fatalf("exhausted unusual activity must not wrap uncertain/bad_request/unauthorized: %v", err)
				}
				st, recErr := adp.Reconcile(ctx, "flow-1", idem)
				if recErr != nil || st.Phase != domain.PhaseFailed || st.ErrorCode != captchaFailedErrorCode {
					t.Fatalf("expected journal failed/flow_captcha_failed, got st=%+v err=%v", st, recErr)
				}
				if ogiCalls.Load() != 3 {
					t.Fatalf("expected exactly 3 ogiZ0b attempts, got %d", ogiCalls.Load())
				}
				for i := 1; i <= 3; i++ {
					tok := fmt.Sprintf("gen-secret-%d", i)
					if strings.Contains(err.Error(), tok) || strings.Contains(st.ErrorText, tok) {
						t.Fatalf("leaked captcha token %q", tok)
					}
				}
				return
			}
			if err != nil {
				t.Fatalf("expected retry to succeed, got %v", err)
			}
			if ogiCalls.Load() != 3 {
				t.Fatalf("expected 3 ogiZ0b attempts (2 retries), got %d", ogiCalls.Load())
			}
		})
	}
}

func TestUnusualActivityRetryOnUpsampleDoesNotRecallOgiZ0b(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "capup2@example.com")

	projectUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	var ogiCalls atomic.Int32
	var upCalls atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "3", "at-3")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateImage:
			ogiCalls.Add(1)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateImage, []any{[]any{[]any{mediaUUID, srv.URL + "/image/" + mediaUUID + "-1k.png"}}}))))
		case rpcUpsampleImage2K4K:
			n := upCalls.Add(1)
			if n <= 2 {
				_, _ = w.Write([]byte(unusualActivityRPCBody(rpcUpsampleImage2K4K, "up-tok-secret")))
				return
			}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcUpsampleImage2K4K, []any{mediaUUID, srv.URL + "/image/" + mediaUUID + "-2k.png"}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL: srv.URL, Vault: v,
		Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "cap-upsample-no-double-ogi", Kind: domain.MediaImage, Model: "gemini-3.1-flash-image-2k", Prompt: "glass vase",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	if _, err := adp.Submit(ctx, prep); err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if ogiCalls.Load() != 1 {
		t.Fatalf("upsample retry MUST NOT re-call ogiZ0b; got %d calls", ogiCalls.Load())
	}
	if upCalls.Load() != 3 {
		t.Fatalf("expected 3 SPrCad attempts, got %d", upCalls.Load())
	}
}

func TestUnusualActivityRetryOnVideoSubmitBeforeCommitOnly(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	projectUUID := uuid.NewString()
	opUUID := uuid.NewString()
	mediaNameUUID := uuid.NewString()

	t.Run("retry_before_op_id_succeeds", func(t *testing.T) {
		v := newTestVault(t)
		seedFlowSession(t, v, "flow-1", "capvid1@example.com")
		var subCalls atomic.Int32

		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "4", "at-4")))
				return
			}
			rpcID, _, _ := decodeBatchExecuteArg(t, r)
			switch rpcID {
			case rpcCreateProject:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
			case rpcGenerateVideoText:
				if subCalls.Add(1) <= 2 {
					_, _ = w.Write([]byte(unusualActivityRPCBody(rpcGenerateVideoText, "vid-tok-secret")))
					return
				}
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoText, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusProcessing, "", "")))))
			case rpcCheckVideoStatus:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusReady, srv.URL+"/video/ok.mp4", "")))))
			default:
				http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		adp, err := New(ctx, Config{
			BaseURL: srv.URL, Vault: v, VideoPollInterval: 5 * time.Millisecond,
			Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: &stubCaptchaSolver{},
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: "cap-vid-retry", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "wave", DurationSec: 4,
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if _, err := adp.Submit(ctx, prep); err != nil {
			t.Fatalf("expected video submit retry to succeed, got %v", err)
		}
		if subCalls.Load() != 3 {
			t.Fatalf("expected 3 video submit attempts, got %d", subCalls.Load())
		}
	})

	t.Run("never_resubmit_after_op_id_obtained", func(t *testing.T) {
		v := newTestVault(t)
		seedFlowSession(t, v, "flow-1", "capvid2@example.com")
		var subCalls atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "5", "at-5")))
				return
			}
			rpcID, _, _ := decodeBatchExecuteArg(t, r)
			switch rpcID {
			case rpcCreateProject:
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
			case rpcGenerateVideoText:
				subCalls.Add(1)
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoText, videoStatusRecordPayload(opUUID, projectUUID, mediaNameUUID, flowMediaStatusProcessing, "", "")))))
			case rpcCheckVideoStatus:
				// Simulate unusual activity AFTER operation ID was already created.
				_, _ = w.Write([]byte(unusualActivityRPCBody(rpcCheckVideoStatus, "poll-secret")))
			default:
				http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
			}
		}))
		defer srv.Close()

		adp, err := New(ctx, Config{
			BaseURL: srv.URL, Vault: v, VideoPollInterval: 5 * time.Millisecond,
			Accounts: map[string]AccountConfig{"flow-1": {}}, Captcha: &stubCaptchaSolver{},
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: "cap-vid-no-resubmit", Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "wave", DurationSec: 4,
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		if _, err := adp.Submit(ctx, prep); !errors.Is(err, ErrCaptchaFailed) {
			t.Fatalf("expected ErrCaptchaFailed from poll rejection, got %v", err)
		}
		if subCalls.Load() != 1 {
			t.Fatalf("MUST NOT resubmit video after obtaining operation ID; got %d submit calls", subCalls.Load())
		}
	})
}
