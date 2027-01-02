package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type stubFlowConsoleForStatus struct {
	accounts []gateway.FlowAccountView
}

func (s stubFlowConsoleForStatus) ListAccounts(context.Context) ([]gateway.FlowAccountView, error) {
	return s.accounts, nil
}
func (s stubFlowConsoleForStatus) ImportAccount(context.Context, gateway.FlowAccountImportInput) (gateway.FlowAccountView, bool, error) {
	return gateway.FlowAccountView{}, false, gateway.ErrServiceUnavailable
}
func (s stubFlowConsoleForStatus) UpdateAccount(context.Context, string, gateway.FlowAccountPatchInput) (gateway.FlowAccountView, error) {
	return gateway.FlowAccountView{}, gateway.ErrServiceUnavailable
}
func (s stubFlowConsoleForStatus) SetAccountEnabled(context.Context, string, bool, string) (gateway.FlowAccountView, error) {
	return gateway.FlowAccountView{}, gateway.ErrServiceUnavailable
}
func (s stubFlowConsoleForStatus) DeleteAccount(context.Context, string) error {
	return gateway.ErrServiceUnavailable
}
func (s stubFlowConsoleForStatus) BatchImportAccounts(context.Context, []gateway.FlowBatchImportCandidate) (gateway.FlowBatchImportReport, error) {
	return gateway.FlowBatchImportReport{}, gateway.ErrServiceUnavailable
}
func (s stubFlowConsoleForStatus) ExportAccounts(context.Context, bool) (gateway.FlowAccountsExportBundle, error) {
	return gateway.FlowAccountsExportBundle{}, gateway.ErrServiceUnavailable
}

type stubKlingConsoleForStatus struct {
	accounts []gateway.KlingConsoleAccount
}

func (s stubKlingConsoleForStatus) ListKlingAccounts(context.Context) ([]gateway.KlingConsoleAccount, error) {
	return s.accounts, nil
}
func (s stubKlingConsoleForStatus) UpsertKlingAccount(context.Context, gateway.KlingAccountUpsertInput) (gateway.KlingConsoleAccount, error) {
	return gateway.KlingConsoleAccount{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) UpdateKlingAccount(context.Context, string, gateway.KlingAccountPatchInput) (gateway.KlingConsoleAccount, error) {
	return gateway.KlingConsoleAccount{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) SetKlingAccountEnabled(context.Context, string, bool) (gateway.KlingConsoleAccount, error) {
	return gateway.KlingConsoleAccount{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) DeleteKlingAccount(context.Context, string) error {
	return gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) RefreshKlingAccount(context.Context, string) (gateway.KlingConsoleAccount, error) {
	return gateway.KlingConsoleAccount{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) StartKlingOAuth(context.Context, string, bool) (gateway.KlingOAuthStartResult, error) {
	return gateway.KlingOAuthStartResult{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) GetKlingOAuthStatus(context.Context, string) (gateway.KlingOAuthStatusResult, error) {
	return gateway.KlingOAuthStatusResult{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) SubmitKlingOAuthCallback(context.Context, string, string) (gateway.KlingOAuthStatusResult, error) {
	return gateway.KlingOAuthStatusResult{}, gateway.ErrServiceUnavailable
}
func (s stubKlingConsoleForStatus) CancelKlingOAuth(context.Context, string) (gateway.KlingOAuthStatusResult, error) {
	return gateway.KlingOAuthStatusResult{}, gateway.ErrServiceUnavailable
}

type stubCaptchaStatusForStatus struct {
	view gateway.FlowCaptchaPoolStatusView
}

func (s stubCaptchaStatusForStatus) CaptchaPoolStatus(context.Context) gateway.FlowCaptchaPoolStatusView {
	return s.view
}

type stubUnifiedLogsForStatus struct {
	logs []gateway.FlowRequestLogView
}

func (s stubUnifiedLogsForStatus) ListUnifiedRequestLogs(context.Context, gateway.FlowRequestLogFilter) ([]gateway.FlowRequestLogView, int, error) {
	return s.logs, len(s.logs), nil
}

func buildStatusTestURL(scheme, host string) string {
	return (&url.URL{Scheme: scheme, Host: host}).String()
}

func TestCLIStatusSubprocessLoopbackProxyBypassHelper(t *testing.T) {
	cfgPath := os.Getenv("DIFFLO_TEST_STATUS_SUBPROC_CFG")
	if cfgPath == "" {
		return
	}
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"status", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
	if code != 0 {
		t.Fatalf("subprocess difflo status failed code=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	var rep statusReport
	if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || !rep.Ready || rep.Status != "ok" {
		t.Fatalf("subprocess invalid status report: err=%v rep=%+v", err, rep)
	}
}

func TestCLIStatusLiveLoopbackProxyBypassAuthWildcardsAndFailures(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	const (
		bearerToken = "StatusBearerAPITokenSecret1122"
		wrongToken  = "StatusWrongAPITokenSecret3344"
		capKey      = "StatusCaptchaKeySecret5566"
		proxyUser   = "StatusProxyUser7788"
		proxyPass   = "StatusProxyPass9900"
		flagCanary  = "StatusFlagSecretCanary2468"
	)
	canaries := []string{bearerToken, wrongToken, capKey, proxyUser, proxyPass, flagCanary}

	bogusProxy := buildStatusTestURL("http", "127.0.0.1:1")
	t.Setenv("HTTP_PROXY", bogusProxy)
	t.Setenv("HTTPS_PROXY", bogusProxy)
	t.Setenv("ALL_PROXY", bogusProxy)

	flowCredits := 1250.5
	klingCredits := 880.0
	rotTime := time.Date(2027, 1, 2, 4, 30, 0, 0, time.UTC)
	nextRot := rotTime.Add(30 * time.Minute)
	cdUntil := rotTime.Add(45 * time.Second)
	flowEmail := joinServeTestEmail("status-flow")

	gw := gateway.NewServer(
		"127.0.0.1:0",
		app.DefaultVersion,
		gateway.WithAPIToken(bearerToken),
		gateway.WithFlowConsoleService(stubFlowConsoleForStatus{
			accounts: []gateway.FlowAccountView{
				{
					ID:                "flow-ultra-1",
					Email:             flowEmail,
					Alias:             "Flow Ultra Primary",
					Tier:              "ultra",
					Credits:           &flowCredits,
					CreditsKnown:      true,
					CreditsDisplay:    "1250.5",
					Status:            gateway.FlowStatusActive,
					Enabled:           true,
					Proxy:             buildServeProxyURL(proxyUser, proxyPass, "127.0.0.1:18888"),
					ActiveSlots:       1,
					MaxConcurrency:    4,
					RotationStatus:    "healthy",
					LastRotatedAt:     &rotTime,
					NextRotationAt:    &nextRot,
					LastRotationError: "transient upstream retry key=" + capKey,
				},
			},
		}),
		gateway.WithKlingConsoleService(stubKlingConsoleForStatus{
			accounts: []gateway.KlingConsoleAccount{
				{
					ID:               "kling-cn-1",
					Alias:            "Kling Studio CN",
					Region:           "cn",
					Enabled:          true,
					AuthStatus:       "authenticated",
					AuthScope:        "generation.create",
					CanGenerate:      true,
					AvailableCredits: &klingCredits,
					MembershipType:   "pro",
					ActiveSlots:      2,
				},
			},
		}),
		gateway.WithFlowCaptchaStatusService(stubCaptchaStatusForStatus{
			view: gateway.FlowCaptchaPoolStatusView{
				Strategy: "failover",
				Providers: []gateway.FlowCaptchaProviderStatusView{
					{
						ID:                  "cap-primary",
						Name:                "cap-primary",
						Provider:            "yescaptcha",
						Enabled:             true,
						Priority:            1,
						Weight:              10,
						Status:              "cooldown",
						CooldownUntil:       &cdUntil,
						CooldownRemainingS:  45,
						CooldownReason:      "HTTP 429 rate limited api_key=" + capKey,
						ConsecutiveFailures: 3,
					},
					{
						ID:       "cap-backup",
						Name:     "cap-backup",
						Provider: "capsolver",
						Enabled:  true,
						Priority: 2,
						Weight:   5,
						Status:   "active",
					},
				},
			},
		}),
		gateway.WithUnifiedRequestLogService(stubUnifiedLogsForStatus{
			logs: []gateway.FlowRequestLogView{
				{
					ID:        3,
					Provider:  "kling",
					Region:    "cn",
					Model:     "kling-v2-master",
					Account:   "kling-cn-1",
					Status:    "failed",
					Error:     "TASK.PointNotEnough token=" + bearerToken,
					Kind:      "video",
					CreatedAt: rotTime.Add(2 * time.Minute),
				},
				{
					ID:        2,
					Provider:  "flow",
					Model:     "imagen-4",
					Account:   "flow-ultra-1",
					Status:    "failed",
					Error:     "captcha timeout key=" + capKey,
					Kind:      "image",
					CreatedAt: rotTime.Add(time.Minute),
				},
				{
					ID:        1,
					Provider:  "flow",
					Model:     "imagen-4",
					Account:   "flow-ultra-1",
					Status:    "succeeded",
					Kind:      "image",
					CreatedAt: rotTime,
				},
			},
		}),
	)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen loopback: %v", err)
	}
	_, port, err := net.SplitHostPort(ln.Addr().String())
	if err != nil {
		_ = ln.Close()
		t.Fatalf("SplitHostPort: %v", err)
	}
	httpSrv := &http.Server{Handler: gw.Handler()}
	srvDone := make(chan struct{})
	go func() {
		defer close(srvDone)
		_ = httpSrv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = httpSrv.Close()
		<-srvDone
	})

	writeCfg := func(t *testing.T, listenAddr, tok string) string {
		t.Helper()
		p := filepath.Join(t.TempDir(), "difflo.json")
		raw, mErr := json.Marshal(map[string]any{
			"listen_addr": listenAddr,
			"api_token":   tok,
			"providers": map[string]any{
				"flow": map[string]any{
					"captcha": map[string]any{
						"provider": "yescaptcha",
						"api_key":  capKey,
					},
				},
			},
		})
		if mErr != nil {
			t.Fatalf("marshal status config: %v", mErr)
		}
		if wErr := os.WriteFile(p, raw, 0o600); wErr != nil {
			t.Fatalf("write status config: %v", wErr)
		}
		return p
	}

	wantEndpoint := buildStatusTestURL("http", net.JoinHostPort("127.0.0.1", port))

	for _, listenSpec := range []string{
		":" + port,
		"0.0.0.0:" + port,
		"[::]:" + port,
		buildStatusTestURL("http", "0.0.0.0:"+port) + "/",
	} {
		cfgPath := writeCfg(t, listenSpec, bearerToken)
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"status", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("status (%s) exit=%d stderr=%s stdout=%s", listenSpec, code, stderr.String(), stdout.String())
		}
		assertNoSecretLeak(t, "status JSON "+listenSpec, stdout.String()+stderr.String(), canaries...)

		var rep statusReport
		if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil {
			t.Fatalf("decode status JSON (%s): %v\nraw=%s", listenSpec, err, stdout.String())
		}
		if !rep.Ready || rep.Status != "ok" || rep.Version != app.DefaultVersion || rep.Endpoint != wantEndpoint || !rep.AuthEnabled {
			t.Fatalf("unexpected status header (%s): %+v", listenSpec, rep)
		}
		if rep.AccountsSummary.Total != 2 || rep.AccountsSummary.Enabled != 2 || rep.AccountsSummary.FlowActive != 1 || rep.AccountsSummary.KlingReady != 1 {
			t.Fatalf("unexpected accounts_summary: %+v", rep.AccountsSummary)
		}
		if len(rep.FlowAccounts) != 1 || rep.FlowAccounts[0].RotationStatus != "healthy" || rep.FlowAccounts[0].LastRotatedAt == nil || !rep.FlowAccounts[0].LastRotatedAt.Equal(rotTime) {
			t.Fatalf("unexpected flow_accounts: %+v", rep.FlowAccounts)
		}
		if len(rep.KlingAccounts) != 1 || rep.KlingAccounts[0].ID != "kling-cn-1" || rep.KlingAccounts[0].AuthStatus != "authenticated" {
			t.Fatalf("unexpected kling_accounts: %+v", rep.KlingAccounts)
		}
		if rep.CaptchaPool.Strategy != "failover" || len(rep.CaptchaPool.Providers) != 2 || rep.CaptchaPool.Providers[0].Status != "cooldown" || rep.CaptchaPool.Providers[0].CooldownRemainingS != 45 {
			t.Fatalf("unexpected captcha_pool: %+v", rep.CaptchaPool)
		}
		if rep.RequestLogs.Total != 3 || rep.RequestLogs.SucceededCount != 1 || rep.RequestLogs.FailedCount != 2 || rep.RequestLogs.FailedByProvider["kling"] != 1 || rep.RequestLogs.FailedByProvider["flow"] != 1 || rep.RequestLogs.LatestFailure == nil {
			t.Fatalf("unexpected request_logs summary: %+v", rep.RequestLogs)
		}
	}

	{
		deadCfg := writeCfg(t, "127.0.0.1:1", bearerToken)
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{
			"status",
			"--config", deadCfg,
			"--addr", net.JoinHostPort("0.0.0.0", port),
			"--text",
		}, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("status --addr --text exit=%d stderr=%s", code, stderr.String())
		}
		textOut := stdout.String()
		assertNoSecretLeak(t, "status --text", textOut+stderr.String(), canaries...)
		for _, want := range []string{
			"Status: ok",
			wantEndpoint,
			"flow-ultra-1",
			"healthy",
			rotTime.Format(time.RFC3339),
			"kling-cn-1",
			"Captcha Pool: strategy=failover  providers=2",
			"cooldown",
			"45s",
			"Request Logs: total=3  inspected=3  succeeded=1  failed=2",
			"Latest Failure:",
		} {
			if !strings.Contains(textOut, want) {
				t.Fatalf("status --text missing %q in:\n%s", want, textOut)
			}
		}
	}

	{
		subCfg := writeCfg(t, ":"+port, bearerToken)
		cmd := exec.Command(os.Args[0], "-test.run=^TestCLIStatusSubprocessLoopbackProxyBypassHelper$")
		cmd.Env = append(os.Environ(),
			"DIFFLO_TEST_STATUS_SUBPROC_CFG="+subCfg,
			"HTTP_PROXY="+bogusProxy,
			"HTTPS_PROXY="+bogusProxy,
			"ALL_PROXY="+bogusProxy,
		)
		out, subErr := cmd.CombinedOutput()
		if subErr != nil {
			t.Fatalf("fresh subprocess proxy-bypass check failed: %v\n%s", subErr, string(out))
		}
	}

	{
		wrongAuthCfg := writeCfg(t, ":"+port, wrongToken)
		for _, extra := range [][]string{nil, {"--text"}} {
			var stdout, stderr bytes.Buffer
			args := append([]string{"status", "--config", wrongAuthCfg}, extra...)
			code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, serveHooks{})
			if code != 1 || stderr.Len() == 0 {
				t.Fatalf("expected exit 1 + stderr on 401 for %v, got code=%d stderr=%q", args, code, stderr.String())
			}
			assertNoSecretLeak(t, "status 401", stdout.String()+stderr.String(), canaries...)
			if len(extra) == 0 {
				var rep statusReport
				if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep.Ready || rep.Status != "unauthorized" {
					t.Fatalf("expected unauthorized JSON report, err=%v rep=%+v", err, rep)
				}
			}
		}
	}

	_ = httpSrv.Close()
	<-srvDone

	{
		offlineCfg := writeCfg(t, ":"+port, bearerToken)
		for _, extra := range [][]string{nil, {"--text"}} {
			var stdout, stderr bytes.Buffer
			args := append([]string{"status", "--config", offlineCfg}, extra...)
			code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, serveHooks{})
			if code != 1 || stderr.Len() == 0 {
				t.Fatalf("expected exit 1 + stderr when offline for %v, got code=%d stderr=%q", args, code, stderr.String())
			}
			assertNoSecretLeak(t, "status offline", stdout.String()+stderr.String(), canaries...)
			if len(extra) == 0 {
				var rep statusReport
				if err := json.Unmarshal(stdout.Bytes(), &rep); err != nil || rep.Ready || rep.Status != "offline" {
					t.Fatalf("expected offline JSON report, err=%v rep=%+v", err, rep)
				}
			}
		}
	}

	for _, badArgs := range [][]string{
		{"status", "--unknown=" + flagCanary},
		{"status", "--json", "--text"},
		{"status", "--format", "yaml"},
		{"status", "extra-arg"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), badArgs, strings.NewReader(""), &stdout, &stderr, serveHooks{})
		if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("expected exit 2 + empty stdout for %v, got code=%d stdout=%q stderr=%q", badArgs, code, stdout.String(), stderr.String())
		}
		assertNoSecretLeak(t, "status flag error", stdout.String()+stderr.String(), canaries...)
	}
}

func TestCLIServeThenStatusMinimalInstanceAndDataDirAutoDiscovery(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	const envTok = "MinimalServeStatusToken7788"
	t.Setenv(config.APITokenEnvVar, envTok)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var serveOut, serveErr bytes.Buffer
	readyCh := make(chan string, 1)
	doneCh := make(chan int, 1)

	go func() {
		doneCh <- run(ctx, []string{
			"serve",
			"--addr", "127.0.0.1:0",
			"--reclaim-interval", "0",
			"--quota-sync-interval", "0",
		}, strings.NewReader(""), &serveOut, &serveErr, serveHooks{
			onListening: func(addr string) { readyCh <- addr },
		})
	}()

	var boundAddr string
	select {
	case boundAddr = <-readyCh:
	case code := <-doneCh:
		t.Fatalf("minimal serve exited early code=%d stderr=%s", code, serveErr.String())
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for minimal serve")
	}

	var statusOut, statusErr bytes.Buffer
	code := run(context.Background(), []string{"status", "--addr", boundAddr}, strings.NewReader(""), &statusOut, &statusErr, serveHooks{})
	if code != 0 || statusErr.Len() != 0 {
		cancel()
		<-doneCh
		t.Fatalf("status against minimal live serve failed: code=%d stderr=%s stdout=%s", code, statusErr.String(), statusOut.String())
	}
	assertNoSecretLeak(t, "minimal serve+status", statusOut.String()+statusErr.String()+serveErr.String(), envTok)

	var rep statusReport
	if err := json.Unmarshal(statusOut.Bytes(), &rep); err != nil {
		cancel()
		<-doneCh
		t.Fatalf("decode minimal status JSON: %v", err)
	}
	if !rep.Ready || rep.Status != "ok" || !rep.AuthEnabled || len(rep.FlowAccounts) != 0 || len(rep.KlingAccounts) != 0 {
		cancel()
		<-doneCh
		t.Fatalf("unexpected minimal status report: %+v", rep)
	}

	cancel()
	if exitCode := <-doneCh; exitCode != 0 {
		t.Fatalf("minimal serve shutdown code=%d stderr=%s", exitCode, serveErr.String())
	}
}

