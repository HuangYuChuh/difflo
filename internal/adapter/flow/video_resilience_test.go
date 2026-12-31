package flow

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func TestVideoTimeoutUncertainAntiDoubleChargeAndRestartReconcile(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	dbPath := filepath.Join(t.TempDir(), "flow-video-journal.db")
	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "vid1@example.com")
	seedFlowSession(t, v, "flow-2", "vid2@example.com")

	projectUUID := uuid.NewString()
	opUUID := uuid.NewString()
	mediaUUID := uuid.NewString()
	var genVideoCalls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "404", "at-timeout")))
			return
		}
		rpcID, _, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
		case rpcGenerateVideoText:
			genVideoCalls.Add(1)
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoText, videoStatusRecordPayload(opUUID, projectUUID, mediaUUID, flowMediaStatusProcessing, "", "")))))
		case rpcCheckVideoStatus:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaUUID, flowMediaStatusProcessing, "", "")))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	solver := &stubCaptchaSolver{}
	adp1, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		JournalPath:        dbPath,
		VideoSubmitTimeout: 75 * time.Millisecond,
		VideoPollInterval:  15 * time.Millisecond,
		Accounts: map[string]AccountConfig{
			"flow-1": {},
			"flow-2": {},
		},
		Captcha: solver,
	})
	if err != nil {
		t.Fatalf("flow.New adp1: %v", err)
	}

	spec := domain.JobSpec{
		IdempotencyKey: "idem-video-timeout",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash",
		Prompt:         "slow motion waterfall",
		DurationSec:    8,
	}
	prep, err := adp1.Prepare(ctx, "flow-1", spec)
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	_, submitErr := adp1.Submit(ctx, prep)
	if !errors.Is(submitErr, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain on video timeout, got %v", submitErr)
	}
	if errors.Is(submitErr, adapter.ErrSubmitRejectedBeforeCommit) {
		t.Fatalf("video timeout after YhhmEf dispatch must not wrap ErrSubmitRejectedBeforeCommit")
	}
	if genVideoCalls.Load() != 1 {
		t.Fatalf("expected 1 YhhmEf call, got %d", genVideoCalls.Load())
	}

	captchaBefore := solver.calls.Load()
	if _, retryErr := adp1.Submit(ctx, prep); !errors.Is(retryErr, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected duplicate Submit on flow-1 to return ErrSubmitUncertain, got %v", retryErr)
	}
	prep2, err := adp1.Prepare(ctx, "flow-2", spec)
	if err != nil {
		t.Fatalf("Prepare flow-2: %v", err)
	}
	if _, crossErr := adp1.Submit(ctx, prep2); !errors.Is(crossErr, ErrJournalAffinity) {
		t.Fatalf("expected cross-account Submit with same idempotency key to fail with ErrJournalAffinity, got %v", crossErr)
	}
	if genVideoCalls.Load() != 1 || solver.calls.Load() != captchaBefore {
		t.Fatalf("journal guard must prevent any new RPC/captcha call: gen=%d captcha=%d->%d", genVideoCalls.Load(), captchaBefore, solver.calls.Load())
	}

	if err := adp1.journal.ClaimInFlight(ctx, "flow-1", "idem-video-done", "flow_vid_done", projectUUID, "veo-3.1-lite"); err != nil {
		t.Fatalf("ClaimInFlight: %v", err)
	}
	wantDoneURL := srv.URL + "/video/recovered-clip.mp4"
	if err := adp1.journal.MarkCompleted(ctx, "idem-video-done", "flow_vid_done", []string{wantDoneURL}); err != nil {
		t.Fatalf("MarkCompleted: %v", err)
	}
	if err := adp1.Close(); err != nil {
		t.Fatalf("adp1.Close: %v", err)
	}

	adp2, err := New(ctx, Config{
		BaseURL:     srv.URL,
		Vault:       v,
		JournalPath: dbPath,
		Accounts: map[string]AccountConfig{
			"flow-1": {},
			"flow-2": {},
		},
		Captcha: solver,
	})
	if err != nil {
		t.Fatalf("flow.New adp2: %v", err)
	}
	defer func() { _ = adp2.Close() }()

	if _, err := adp2.Reconcile(ctx, "flow-1", "idem-video-timeout"); !errors.Is(err, adapter.ErrSubmitUncertain) {
		t.Fatalf("expected ErrSubmitUncertain after restart, got %v", err)
	}
	doneStatus, err := adp2.Reconcile(ctx, "flow-1", "idem-video-done")
	if err != nil || doneStatus.Phase != domain.PhaseSucceeded || !slices.Equal(doneStatus.MediaURLs, []string{wantDoneURL}) {
		t.Fatalf("unexpected reconciled completed video status: %+v err=%v", doneStatus, err)
	}
}

func TestVideoErrorClassificationPreCommitAndSecretRedaction(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	projectUUID := uuid.NewString()
	opUUID := uuid.NewString()
	mediaUUID := uuid.NewString()

	t.Run("pre_commit_captcha_and_reference_upload_failures", func(t *testing.T) {
		v := newTestVault(t)
		seedFlowSession(t, v, "flow-1", "pre@example.com")
		store := staging.NewMemoryAssetStore()
		imgMeta, err := store.Save(ctx, "ref.png", staging.MimePNG, samplePNGBytes("ref"))
		if err != nil {
			t.Fatalf("save ref: %v", err)
		}

		yesCaptchaKey := "yc-secret-precommit-key-1122"
		yesFailSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"errorId":          1,
				"errorCode":        "ERROR_KEY_DOES_NOT_EXIST",
				"errorDescription": "invalid key " + yesCaptchaKey,
			})
		}))
		defer yesFailSrv.Close()

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet {
				_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "505", "at-pre")))
				return
			}
			rpcID, _, _ := decodeBatchExecuteArg(t, r)
			if rpcID == rpcCreateProject {
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
				return
			}
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("upload backend failure secret-osid-flow-1-998877"))
		}))
		defer srv.Close()

		// 1) YesCaptcha failure before commit must wrap ErrSubmitRejectedBeforeCommit & ErrCaptchaFailed and redact API key.
		adpCapFail, err := New(ctx, Config{
			BaseURL:    srv.URL,
			Vault:      v,
			AssetStore: store,
			Accounts:   map[string]AccountConfig{"flow-1": {}},
			CaptchaConfig: &YesCaptchaConfig{
				BaseURL:    yesFailSrv.URL,
				APIKey:     yesCaptchaKey,
				HTTPClient: yesFailSrv.Client(),
			},
		})
		if err != nil {
			t.Fatalf("flow.New adpCapFail: %v", err)
		}
		defer func() { _ = adpCapFail.Close() }()

		prepCap, err := adpCapFail.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: "idem-precommit-captcha",
			Kind:           domain.MediaVideo,
			Model:          "omni-1.2-flash",
			Prompt:         "forest",
		})
		if err != nil {
			t.Fatalf("Prepare captcha fail: %v", err)
		}
		_, capErr := adpCapFail.Submit(ctx, prepCap)
		if !errors.Is(capErr, adapter.ErrSubmitRejectedBeforeCommit) || !errors.Is(capErr, ErrCaptchaFailed) {
			t.Fatalf("expected ErrSubmitRejectedBeforeCommit + ErrCaptchaFailed, got %v", capErr)
		}
		if strings.Contains(capErr.Error(), yesCaptchaKey) {
			t.Fatalf("captcha error leaked YesCaptcha client key: %v", capErr)
		}

		// 2) Reference image upload failure before commit must wrap ErrSubmitRejectedBeforeCommit and keep journal clean.
		adp, err := New(ctx, Config{
			BaseURL:    srv.URL,
			Vault:      v,
			AssetStore: store,
			Accounts:   map[string]AccountConfig{"flow-1": {}},
			Captcha:    &stubCaptchaSolver{},
		})
		if err != nil {
			t.Fatalf("flow.New: %v", err)
		}
		defer func() { _ = adp.Close() }()

		prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
			IdempotencyKey: "idem-precommit-upload",
			Kind:           domain.MediaVideo,
			Model:          "veo-3.1-lite",
			Prompt:         "forest",
			ReferenceIDs:   []string{imgMeta.AssetID},
		})
		if err != nil {
			t.Fatalf("Prepare: %v", err)
		}
		_, err = adp.Submit(ctx, prep)
		if !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
			t.Fatalf("expected ErrSubmitRejectedBeforeCommit when maseQ fails, got %v", err)
		}
		if strings.Contains(err.Error(), "secret-osid-flow-1-998877") {
			t.Fatalf("pre-commit error leaked cookie secret: %v", err)
		}
		if _, recErr := adp.Reconcile(ctx, "flow-1", "idem-precommit-upload"); !errors.Is(recErr, ErrJournalNotFound) {
			t.Fatalf("expected ErrJournalNotFound after pre-commit failure, got %v", recErr)
		}
	})

	cases := []struct {
		name        string
		genStatus   int
		genBody     string
		pollErrCode string
		wantErr     error
		wantCode    string
		wantUncert  bool
	}{
		{name: "http_401_unauthorized", genStatus: http.StatusUnauthorized, genBody: "unauth", wantErr: ErrUnauthorized, wantCode: "flow_unauthorized"},
		{name: "http_403_forbidden", genStatus: http.StatusForbidden, genBody: "forbidden", wantErr: ErrUnauthorized, wantCode: "flow_unauthorized"},
		{name: "http_402_insufficient_quota", genStatus: http.StatusPaymentRequired, genBody: "quota exhausted", wantErr: ErrInsufficientQuota, wantCode: "flow_insufficient_quota"},
		{name: "http_429_rate_limited", genStatus: http.StatusTooManyRequests, genBody: "rate limit exceeded", wantErr: ErrRateLimited, wantCode: "flow_rate_limited"},
		{name: "http_400_bad_request", genStatus: http.StatusBadRequest, genBody: "invalid video parameter", wantErr: ErrBadRequest, wantCode: "flow_bad_request"},
		{name: "http_410_gone", genStatus: http.StatusGone, genBody: "deprecated model endpoint", wantErr: ErrBadRequest, wantCode: "flow_bad_request"},
		{name: "poll_public_error_rejection", genStatus: http.StatusOK, pollErrCode: "PUBLIC_ERROR_UNSAFE_VIDEO_PROMPT", wantErr: ErrBadRequest, wantCode: "flow_bad_request"},
		{name: "http_502_transient_maps_to_uncertain", genStatus: http.StatusBadGateway, genBody: "upstream 502 gateway error", wantErr: adapter.ErrSubmitUncertain, wantUncert: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			v := newTestVault(t)
			seedFlowSession(t, v, "flow-1", "err@example.com")
			captchaSecret := "secret-vid-captcha-token-999"
			proxySecret := "ProxyPassSecret8877"
			yesCaptchaKey := "yc-client-secret-key-5544"

			yesSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/createTask") {
					_ = json.NewEncoder(w).Encode(map[string]any{"errorId": 0, "taskId": "t-1"})
					return
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"errorId": 0,
					"status":  "ready",
					"solution": map[string]any{
						"gRecaptchaResponse": captchaSecret,
						"userAgent":          "FlowUA/1.0",
					},
				})
			}))
			defer yesSrv.Close()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "606", "at-err")))
					return
				}
				rpcID, _, _ := decodeBatchExecuteArg(t, r)
				switch rpcID {
				case rpcCreateProject:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))
				case rpcGenerateVideoText:
					if tc.genStatus >= 400 {
						w.WriteHeader(tc.genStatus)
						_, _ = w.Write([]byte(fmt.Sprintf("%s secret-osid-flow-1-998877 %s %s", tc.genBody, captchaSecret, proxySecret)))
						return
					}
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcGenerateVideoText, videoStatusRecordPayload(opUUID, projectUUID, mediaUUID, flowMediaStatusProcessing, "", "")))))
				case rpcCheckVideoStatus:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, videoStatusRecordPayload(opUUID, projectUUID, mediaUUID, 0, "", tc.pollErrCode)))))
				default:
					http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
				}
			}))
			defer srv.Close()

			proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				outReq := r.Clone(r.Context())
				outReq.RequestURI = ""
				resp, err := http.DefaultTransport.RoundTrip(outReq)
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
			defer proxySrv.Close()

			adp, err := New(ctx, Config{
				BaseURL:            srv.URL,
				Vault:              v,
				HTTPClient:         srv.Client(),
				VideoSubmitTimeout: 3 * time.Second,
				VideoPollInterval:  10 * time.Millisecond,
				Accounts: map[string]AccountConfig{
					"flow-1": {ProxyURL: "http://user:" + proxySecret + "@" + proxySrv.Listener.Addr().String()},
				},
				CaptchaConfig: &YesCaptchaConfig{
					BaseURL:      yesSrv.URL,
					APIKey:       yesCaptchaKey,
					HTTPClient:   yesSrv.Client(),
					PollInterval: 5 * time.Millisecond,
				},
			})
			if err != nil {
				t.Fatalf("flow.New: %v", err)
			}
			defer func() { _ = adp.Close() }()

			spec := domain.JobSpec{
				IdempotencyKey: "idem-vid-err-" + tc.name,
				Kind:           domain.MediaVideo,
				Model:          "omni-1.2-flash",
				Prompt:         "mountain sunrise",
				DurationSec:    4,
			}
			prep, err := adp.Prepare(ctx, "flow-1", spec)
			if err != nil {
				t.Fatalf("Prepare: %v", err)
			}
			_, err = adp.Submit(ctx, prep)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("expected error %v, got %v", tc.wantErr, err)
			}
			for _, secret := range []string{"secret-osid-flow-1-998877", "secret-sid-flow-1-665544", captchaSecret, proxySecret, yesCaptchaKey} {
				if strings.Contains(err.Error(), secret) {
					t.Fatalf("Submit error leaked secret %q: %v", secret, err)
				}
			}

			st, recErr := adp.Reconcile(ctx, "flow-1", spec.IdempotencyKey)
			if tc.wantUncert {
				if !errors.Is(recErr, adapter.ErrSubmitUncertain) {
					t.Fatalf("expected Reconcile ErrSubmitUncertain on 502, got %v", recErr)
				}
				return
			}
			if recErr != nil {
				t.Fatalf("Reconcile failed: %v", recErr)
			}
			if st.Phase != domain.PhaseFailed || st.ErrorCode != tc.wantCode {
				t.Fatalf("expected PhaseFailed code=%q, got %+v", tc.wantCode, st)
			}
			for _, secret := range []string{"secret-osid-flow-1-998877", "secret-sid-flow-1-665544", captchaSecret, proxySecret, yesCaptchaKey} {
				if strings.Contains(st.ErrorText, secret) {
					t.Fatalf("journal ErrorText leaked secret %q: %s", secret, st.ErrorText)
				}
			}
		})
	}
}

func TestVideoAs29sTransientRetriesOperationFilteringAndVeoLockGuard(t *testing.T) {
	t.Parallel()

	ctx := t.Context()

	if _, err := ResolveVideoModel(domain.JobSpec{
		Kind:         domain.MediaVideo,
		Model:        "veo_3_1_i2v_lite",
		Prompt:       "locked single frame model",
		DurationSec:  8,
		ReferenceIDs: []string{"ast_0123456789abcdef01234567"},
		Extra:        map[string]string{"video_mode": "r2v"},
	}, []string{staging.MimePNG}); !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected conflicting video_mode override on locked veo variant to fail with ErrInvalidParameter, got %v", err)
	}

	v := newTestVault(t)
	seedFlowSession(t, v, "flow-1", "retry@example.com")
	store := staging.NewMemoryAssetStore()
	vidMeta, err := store.Save(ctx, "src.mp4", staging.MimeMP4, sampleMP4Bytes("retry-extend-src"))
	if err != nil {
		t.Fatalf("save mp4: %v", err)
	}

	projectUUID := uuid.NewString()
	uploadedSourceUUID := uuid.NewString()
	foreignOpUUID := uuid.NewString()
	targetOpUUID := uuid.NewString()
	targetMediaUUID := uuid.NewString()

	var uploadAs29sCalls atomic.Int32
	var resolveVideoAs29sCalls atomic.Int32

	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(bootstrapHTML("boq_labs-ai-sandbox-frontend_20260401.01_p0", "707", "at-retry")))
			return
		}
		if strings.HasPrefix(r.URL.Path, flowVideoUploadPathPrefix) {
			switch r.Header.Get("X-Goog-Upload-Command") {
			case "start":
				w.Header().Set("X-Goog-Upload-URL", srv.URL+r.URL.Path+"?upload_id=retry-1")
				w.WriteHeader(http.StatusOK)
			case "upload, finalize":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"mediaId": uploadedSourceUUID,
					"media": map[string]any{
						"name": uploadedSourceUUID,
						"mediaMetadata": map[string]any{
							"mediaStatus": map[string]any{
								"mediaGenerationStatus": "MEDIA_GENERATION_STATUS_ACTIVE",
							},
						},
					},
				})
			}
			return
		}

		rpcID, arg, _ := decodeBatchExecuteArg(t, r)
		switch rpcID {
		case rpcCreateProject:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCreateProject, []any{projectUUID}))))

		case rpcResolveMedia:
			targetID, _ := arg[0].(string)
			if targetID == uploadedSourceUUID {
				switch uploadAs29sCalls.Add(1) {
				case 1:
					w.WriteHeader(http.StatusBadGateway)
					_, _ = w.Write([]byte("transient 502 on upload status"))
				case 2:
					// Record without status slot (hasStatus == false): must keep polling instead of treating as ready.
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{[]any{[]any{uploadedSourceUUID, projectUUID, uploadedSourceUUID}}}))))
				default:
					_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, videoStatusRecordPayload(uploadedSourceUUID, projectUUID, uploadedSourceUUID, flowMediaStatusReady, "", "")))))
				}
				return
			}
			if targetID != targetOpUUID {
				http.Error(w, "resolved wrong operation "+targetID, http.StatusBadRequest)
				return
			}
			switch resolveVideoAs29sCalls.Add(1) {
			case 1:
				w.WriteHeader(http.StatusBadGateway)
				_, _ = w.Write([]byte("transient 502 on video as29s"))
			case 2:
				// Empty URL before propagation finishes: must retry rather than failing immediately.
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{targetOpUUID}))))
			default:
				finalURL := fmt.Sprintf("%s/video/retried-%s.mp4", srv.URL, targetOpUUID)
				_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcResolveMedia, []any{targetOpUUID, finalURL}))))
			}

		case rpcExtendVideo:
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcExtendVideo, videoStatusRecordPayload(targetOpUUID, projectUUID, targetMediaUUID, flowMediaStatusProcessing, "", "")))))

		case rpcCheckVideoStatus:
			// Include an unrelated operation record with a failure code before the submitted targetOpUUID record.
			foreignMeta := make([]any, 9)
			foreignRec := []any{foreignOpUUID, projectUUID, uuid.NewString(), nil, nil, foreignMeta, "PUBLIC_ERROR_FOREIGN_OP"}
			targetMeta := make([]any, 9)
			targetMeta[8] = []any{flowMediaStatusReady}
			targetRec := []any{targetOpUUID, projectUUID, targetMediaUUID, nil, nil, targetMeta}
			_, _ = w.Write([]byte(batchExecuteBody(wrbFrame(rpcCheckVideoStatus, []any{[]any{foreignRec, targetRec}}))))

		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	defer srv.Close()

	adp, err := New(ctx, Config{
		BaseURL:            srv.URL,
		Vault:              v,
		AssetStore:         store,
		VideoSubmitTimeout: 5 * time.Second,
		VideoPollInterval:  10 * time.Millisecond,
		Accounts:           map[string]AccountConfig{"flow-1": {}},
		Captcha:            &stubCaptchaSolver{},
	})
	if err != nil {
		t.Fatalf("flow.New: %v", err)
	}
	defer func() { _ = adp.Close() }()

	prep, err := adp.Prepare(ctx, "flow-1", domain.JobSpec{
		IdempotencyKey: "idem-retry-as29s",
		Kind:           domain.MediaVideo,
		Model:          "omni-1.2-flash-extend",
		Prompt:         "continue smoothly",
		DurationSec:    4,
		ReferenceIDs:   []string{vidMeta.AssetID},
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}
	receipt, err := adp.Submit(ctx, prep)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	st, err := adp.Poll(ctx, receipt)
	if err != nil || st.Phase != domain.PhaseSucceeded || len(st.MediaURLs) != 1 {
		t.Fatalf("Poll unexpected: %+v err=%v", st, err)
	}
	if uploadAs29sCalls.Load() != 3 {
		t.Fatalf("expected 3 upload as29s polls (502 -> missing status -> ready), got %d", uploadAs29sCalls.Load())
	}
	if resolveVideoAs29sCalls.Load() != 3 {
		t.Fatalf("expected 3 video as29s lookups (502 -> empty URL -> resolved URL), got %d", resolveVideoAs29sCalls.Load())
	}
}
