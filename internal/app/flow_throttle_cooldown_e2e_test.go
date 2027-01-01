package app

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func TestFlowTransientThrottleSQLiteConsoleAndQuotaSyncE2E(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()

	var (
		genCalls   atomic.Int32
		quotaCalls atomic.Int32
	)
	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprint(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"111222","SNlM0e":"at-th-1","oPEP7c":"throttle@example.com"};</script></body></html>`)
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
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("jHPbke", []any{uuid.NewString()}))))
		case "ogiZ0b":
			genCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody([]any{
				"wrb.fr",
				"ogiZ0b",
				nil,
				nil,
				nil,
				[]any{8, nil, []any{[]any{"type.googleapis.com/google.rpc.ErrorInfo", []any{"PUBLIC_ERROR_USER_REQUESTS_THROTTLED"}}}},
				"generic",
			})))
		case "nzlxg":
			quotaCalls.Add(1)
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{420, "PAYGATE_TIER_TWO", nil, nil, nil, nil, time.Now().Add(24 * time.Hour).Unix()}))))
		default:
			http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
		}
	}))
	t.Cleanup(flowSrv.Close)

	capSrv, _ := startFakeYesCaptchaServer(t, "")
	seedFlowVaultSession(t, dataDir, "flow-throttle-e2e", "throttle@example.com")

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			flow.ProviderName: {
				Endpoint: flowSrv.URL,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   "yc-throttle-e2e-key",
					BaseURL:  capSrv.URL,
				},
				Accounts: []config.AccountConfig{
					{
						ID:               "flow-throttle-e2e",
						Alias:            "throttle-e2e",
						Channel:          domain.ChannelWebSession,
						Tier:             "Ult",
						Enabled:          true,
						MaxConcurrency:   4,
						ImageConcurrency: 4,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 420, KnownExact: true},
						},
					},
				},
			},
		},
	}, BuildOptions{
		Version:        "0.2.0-test",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	job, err := submitAndWaitFlowJob(ctx, t, rt.Engine, domain.JobSpec{
		IdempotencyKey: "flow-throttle-e2e-1",
		Kind:           domain.MediaImage,
		Model:          "gemini-3.1-flash-image",
		Prompt:         "sunset mountain",
	})
	if err != nil {
		t.Fatalf("submitAndWaitFlowJob: %v", err)
	}
	if job.Phase != domain.PhaseFailed || job.ErrorCode != "flow_rate_limited" {
		t.Fatalf("expected PhaseFailed/flow_rate_limited, got phase=%s code=%q text=%q", job.Phase, job.ErrorCode, job.ErrorText)
	}
	if !strings.Contains(job.ErrorText, "PUBLIC_ERROR_USER_REQUESTS_THROTTLED") {
		t.Fatalf("expected sanitized upstream throttle detail in job error, got %q", job.ErrorText)
	}
	if genCalls.Load() != 1 {
		t.Fatalf("expected single upstream generate attempt without double submission, got %d", genCalls.Load())
	}

	snaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if len(snaps) != 1 || !snaps[0].Enabled || snaps[0].ConsecutiveFailures != 0 || !snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil == nil {
		t.Fatalf("expected account enabled in timed cooldown with RequiresProbe=true, got %+v", snaps)
	}

	listRec := httptest.NewRecorder()
	rt.Gateway.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/accounts = %d: %s", listRec.Code, listRec.Body.String())
	}
	var listed struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listed); err != nil {
		t.Fatalf("unmarshal accounts list: %v", err)
	}
	if len(listed.Accounts) != 1 || listed.Accounts[0].Status != gateway.FlowStatusCooldown || !listed.Accounts[0].Enabled {
		t.Fatalf("expected console status=cooldown and enabled=true, got %+v", listed.Accounts)
	}

	syncReport := rt.SyncQuotas(ctx)
	if len(syncReport) != 1 || syncReport[0].Status != "synced" {
		t.Fatalf("expected quota sync to continue while account is in cooldown, got %+v", syncReport)
	}
	if quotaCalls.Load() < 1 {
		t.Fatalf("expected upstream quota RPC to run during cooldown, got %d calls", quotaCalls.Load())
	}
}
