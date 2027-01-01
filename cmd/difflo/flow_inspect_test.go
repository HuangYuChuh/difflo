package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func seedCLIFlowSession(
	t *testing.T,
	dataDir string,
	accountID string,
	email string,
	osidVal string,
	sidVal string,
	expiresAt time.Time,
) {
	t.Helper()
	fv := openDataDirVault(t, dataDir)
	now := time.Now().UTC()
	if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
		Email:     email,
		AccountID: accountID,
		Cookies: []flow.StoredCookie{
			{
				Name:     "__Secure-OSID",
				Value:    osidVal,
				Domain:   "flow.google.com",
				HostOnly: true,
				Path:     "/",
				Secure:   true,
				Expires:  expiresAt.Unix(),
			},
			{
				Name:    "SID",
				Value:   sidVal,
				Domain:  ".google.com",
				Path:    "/",
				Secure:  true,
				Expires: expiresAt.Unix(),
			},
		},
	}, now); err != nil {
		t.Fatalf("SaveSession(%s): %v", accountID, err)
	}
}

func startCLIAuthProxy(t *testing.T, wantUser, wantPass string) *httptest.Server {
	t.Helper()
	wantAuth := "Basic " + base64.StdEncoding.EncodeToString([]byte(wantUser+":"+wantPass))
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Proxy-Authorization") != wantAuth {
			w.WriteHeader(http.StatusProxyAuthRequired)
			_, _ = fmt.Fprintf(w, "proxy auth required for %s:%s", wantUser, wantPass)
			return
		}
		outReq, err := http.NewRequestWithContext(r.Context(), r.Method, r.RequestURI, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		outReq.Header = r.Header.Clone()
		outReq.Header.Del("Proxy-Authorization")
		resp, err := http.DefaultTransport.RoundTrip(outReq)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxy.Close)
	return proxy
}

func flowTestBatchBody(rpcID string, payload any) string {
	rawPayload, _ := json.Marshal(payload)
	outer, _ := json.Marshal([][]any{{"wrb.fr", rpcID, string(rawPayload), nil, nil, nil, "generic"}})
	return fmt.Sprintf(")]}'\n\n%d\n%s\n", len(outer), string(outer))
}

func TestCLIFlowQuotaAndDoctorSuccessJSONAndText(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	const (
		proxyUser = "CLIProxyUserSecret1100"
		proxyPass = "CLIProxyPassSecret2200"
		capKey    = "CLICaptchaKeySecret3300"
	)
	proxyBasic := base64.StdEncoding.EncodeToString([]byte(proxyUser + ":" + proxyPass))

	type cliAcc struct {
		id          string
		email       string
		osid        string
		sid         string
		paygateCode int
		credits     float64
		tier        domain.FlowTier
		creditsText string
		useProxy    bool
	}
	accounts := []cliAcc{
		{"flow-free", "cli-free@example.com", "CLIOSIDFreeSecret101", "CLISIDFreeSecret201", 3, 0, domain.FlowTierFree, "0", false},
		{"flow-plus", "cli-plus@example.com", "CLIOSIDPlusSecret102", "CLISIDPlusSecret202", 1, 420.5, domain.FlowTierPlus, "420.5", false},
		{"flow-ult", "cli-ult@example.com", "CLIOSIDUltSecret103", "CLISIDUltSecret203", 2, 1200, domain.FlowTierUlt, "1200", true},
		{"flow-ultra", "cli-ultra@example.com", "CLIOSIDUltraSecret104", "CLISIDUltraSecret204", 8, 5000, domain.FlowTierUltra, "5000", false},
	}

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	canaries := []string{proxyUser, proxyPass, proxyUser + ":" + proxyPass, proxyBasic, capKey}
	future := time.Now().UTC().Add(24 * time.Hour)
	for _, a := range accounts {
		seedCLIFlowSession(t, dataDir, a.id, a.email, a.osid, a.sid, future)
		canaries = append(canaries, a.osid, a.sid)
	}

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookieHdr := r.Header.Get("Cookie")
		var cur *cliAcc
		for i := range accounts {
			if strings.Contains(cookieHdr, accounts[i].osid) {
				cur = &accounts[i]
				break
			}
		}
		if cur == nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"991100","SNlM0e":"at-cli","oPEP7c":"` + cur.email + `"};</script></body></html>`))
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var env [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &env)
		if len(env) == 0 || len(env[0]) == 0 || len(env[0][0]) == 0 || env[0][0][0] != "nzlxg" {
			http.Error(w, "bad rpc", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(flowTestBatchBody("nzlxg", []any{cur.credits, cur.paygateCode})))
	}))
	defer flowSrv.Close()

	proxySrv := startCLIAuthProxy(t, proxyUser, proxyPass)
	proxyHost := strings.TrimPrefix(proxySrv.URL, "http://")
	authProxyURL := fmt.Sprintf("http://%s:%s@%s", proxyUser, proxyPass, proxyHost)

	cfgAccounts := make([]map[string]any, 0, len(accounts))
	for i, a := range accounts {
		m := map[string]any{
			"id":       a.id,
			"enabled":  true,
			"priority": i + 1,
		}
		if a.useProxy {
			m["proxy_url"] = authProxyURL
		}
		cfgAccounts = append(cfgAccounts, m)
	}

	cfgPath := filepath.Join(dir, "difflo.json")
	cfgRaw, err := json.Marshal(map[string]any{
		"data_dir": dataDir,
		"providers": map[string]any{
			"flow": map[string]any{
				"endpoint":     flowSrv.URL,
				"bypass_proxy": true,
				"captcha": map[string]any{
					"provider": "yescaptcha",
					"api_key":  capKey,
				},
				"accounts": cfgAccounts,
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgRaw, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	hooks := serveHooks{flowHTTPClient: flowSrv.Client()}

	for _, extraArgs := range [][]string{nil, {"--json"}} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"quota", "--config", cfgPath}, extraArgs...)
		code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("quota %v exit=%d stderr=%s", extraArgs, code, stderr.String())
		}
		assertNoSecretLeak(t, "quota JSON stdout+stderr", stdout.String()+stderr.String(), canaries...)

		var qReport app.QuotaReport
		if err := json.Unmarshal(stdout.Bytes(), &qReport); err != nil {
			t.Fatalf("decode quota JSON: %v\nraw=%s", err, stdout.String())
		}
		if len(qReport.FlowAccounts) != 4 {
			t.Fatalf("expected 4 flow_accounts, got %+v", qReport.FlowAccounts)
		}
		for i, want := range accounts {
			fa := qReport.FlowAccounts[i]
			if fa.Email != want.email || fa.Tier != want.tier || fa.RemainingCredits == nil || *fa.RemainingCredits != want.credits || !fa.KnownExact {
				t.Fatalf("flow_accounts[%d] = %+v, want email=%s tier=%s credits=%v", i, fa, want.email, want.tier, want.credits)
			}
		}
	}

	for _, flagArg := range [][]string{{"--text"}, {"--format", "text"}, {"--json=false"}} {
		var stdout, stderr bytes.Buffer
		args := append([]string{"quota", "--config", cfgPath, "--sync=false"}, flagArg...)
		code := run(context.Background(), args, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("quota %v exit=%d stderr=%s", flagArg, code, stderr.String())
		}
		textOut := stdout.String()
		assertNoSecretLeak(t, "quota text stdout+stderr", textOut+stderr.String(), canaries...)
		for _, want := range accounts {
			if !strings.Contains(textOut, want.email) || !strings.Contains(textOut, string(want.tier)) || !strings.Contains(textOut, want.creditsText) {
				t.Fatalf("quota text missing (%s, %s, %s) in:\n%s", want.email, want.tier, want.creditsText, textOut)
			}
		}
	}

	{
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"doctor", "--config", cfgPath, "--json"}, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("doctor --json exit=%d stderr=%s", code, stderr.String())
		}
		assertNoSecretLeak(t, "doctor JSON stdout+stderr", stdout.String()+stderr.String(), canaries...)

		var dReport app.DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &dReport); err != nil {
			t.Fatalf("decode doctor JSON: %v\nraw=%s", err, stdout.String())
		}
		if !dReport.Ready || dReport.Status != "ok" || len(dReport.FlowAccounts) != 4 {
			t.Fatalf("unexpected doctor report: %+v", dReport)
		}
		for i, want := range accounts {
			chk := dReport.FlowAccounts[i]
			if chk.Email != want.email || !chk.Valid || chk.Status != "valid" {
				t.Fatalf("doctor flow_accounts[%d] = %+v, want valid %s", i, chk, want.email)
			}
		}
	}

	{
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"doctor", "--config", cfgPath, "--text"}, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 0 || stderr.Len() != 0 {
			t.Fatalf("doctor --text exit=%d stderr=%s", code, stderr.String())
		}
		textOut := stdout.String()
		assertNoSecretLeak(t, "doctor text stdout+stderr", textOut+stderr.String(), canaries...)
		for _, want := range accounts {
			if !strings.Contains(textOut, want.email) || !strings.Contains(textOut, "valid") {
				t.Fatalf("doctor --text missing %s/valid in:\n%s", want.email, textOut)
			}
		}
	}
}

func TestCLIFlowQuotaAndDoctorFailuresAndZeroLeakage(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")

	const (
		proxyUser   = "FailCLIProxyUser4411"
		proxyPass   = "FailCLIProxyPass5522"
		capKey      = `FailCLICaptcha"Key\6633`
		osidExpired = "FailCLIOSIDExpired7744"
		sidExpired  = "FailCLISIDExpired8855"
		osidNetFail = "FailCLIOSIDNetFail9966"
		sidNetFail  = "FailCLISIDNetFail0077"
		flagSecret  = "FlagSecretCanaryNeverEcho1188"
	)
	proxyBasic := base64.StdEncoding.EncodeToString([]byte(proxyUser + ":" + proxyPass))
	canaries := []string{
		proxyUser, proxyPass, proxyUser + ":" + proxyPass, proxyBasic,
		capKey, osidExpired, sidExpired, osidNetFail, sidNetFail, flagSecret,
		"flow:ok@",
	}

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	future := time.Now().UTC().Add(24 * time.Hour)
	seedCLIFlowSession(t, dataDir, "flow-expired", "expired-cli@example.com", osidExpired, sidExpired, future)
	seedCLIFlowSession(t, dataDir, "flow-proxy-err", "proxy-cli@example.com", osidNetFail, sidNetFail, future)

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprintf(w, "401 expired cookie=%s captcha=%s proxy=%s:%s", r.Header.Get("Cookie"), capKey, proxyUser, proxyPass)
	}))
	defer flowSrv.Close()

	rejectProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusProxyAuthRequired)
		_, _ = fmt.Fprintf(w, "407 rejected proxy auth=%s user=%s pass=%s cookie=%s key=%s",
			r.Header.Get("Proxy-Authorization"), proxyUser, proxyPass, r.Header.Get("Cookie"), capKey)
	}))
	defer rejectProxy.Close()
	badProxyHost := strings.TrimPrefix(rejectProxy.URL, "http://")
	badProxyURL := fmt.Sprintf("http://%s:%s@%s", proxyUser, proxyPass, badProxyHost)
	shortCredProxyURL := fmt.Sprintf("http://flow:ok@%s", badProxyHost)

	cfgPath := filepath.Join(dir, "difflo.json")
	cfgRaw, err := json.Marshal(map[string]any{
		"data_dir": dataDir,
		"providers": map[string]any{
			"flow": map[string]any{
				"endpoint":     flowSrv.URL,
				"bypass_proxy": true,
				"captcha": map[string]any{
					"provider": "capsolver",
					"api_key":  capKey,
				},
				"accounts": []map[string]any{
					{"id": "flow-expired", "enabled": true, "priority": 1},
					{"id": "flow-proxy-err", "enabled": true, "priority": 2, "proxy_url": badProxyURL},
					{"id": "flow-short-proxy", "enabled": false, "priority": 3, "proxy_url": shortCredProxyURL},
				},
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	if err := os.WriteFile(cfgPath, cfgRaw, 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	hooks := serveHooks{flowHTTPClient: flowSrv.Client()}

	{
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"quota", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 1 || stderr.Len() == 0 {
			t.Fatalf("expected quota exit 1 with stderr error, got code=%d stderr=%q", code, stderr.String())
		}
		assertNoSecretLeak(t, "failed quota JSON", stdout.String()+stderr.String(), canaries...)

		var qReport app.QuotaReport
		if err := json.Unmarshal(stdout.Bytes(), &qReport); err != nil {
			t.Fatalf("decode failed quota JSON: %v\nraw=%s", err, stdout.String())
		}
		if len(qReport.FlowAccounts) != 3 {
			t.Fatalf("expected 3 flow_accounts in failed quota report, got %d", len(qReport.FlowAccounts))
		}
		for _, fa := range qReport.FlowAccounts[:2] {
			if fa.Status != "error" || fa.Error == "" || fa.KnownExact || fa.RemainingCredits != nil {
				t.Fatalf("unexpected failed flow_account entry: %+v", fa)
			}
		}
		if !strings.HasPrefix(qReport.FlowAccounts[2].ProxyURL, "http://[REDACTED]@") {
			t.Fatalf("expected short proxy credentials redacted, got %q", qReport.FlowAccounts[2].ProxyURL)
		}

		stdout.Reset()
		stderr.Reset()
		codeText := run(context.Background(), []string{"quota", "--config", cfgPath, "--text"}, strings.NewReader(""), &stdout, &stderr, hooks)
		if codeText != 1 || stderr.Len() == 0 {
			t.Fatalf("expected quota --text exit 1, got code=%d stderr=%q", codeText, stderr.String())
		}
		assertNoSecretLeak(t, "failed quota text", stdout.String()+stderr.String(), canaries...)
		if !strings.Contains(stdout.String(), "expired-cli@example.com") || !strings.Contains(stdout.String(), "error") {
			t.Fatalf("expected expired email and error status in quota --text, got:\n%s", stdout.String())
		}
	}

	{
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), []string{"doctor", "--config", cfgPath}, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 1 || stderr.Len() == 0 {
			t.Fatalf("expected doctor exit 1 with stderr error, got code=%d stderr=%q", code, stderr.String())
		}
		assertNoSecretLeak(t, "failed doctor JSON", stdout.String()+stderr.String(), canaries...)

		var dReport app.DoctorReport
		if err := json.Unmarshal(stdout.Bytes(), &dReport); err != nil {
			t.Fatalf("decode failed doctor JSON: %v\nraw=%s", err, stdout.String())
		}
		if dReport.Ready || dReport.Status != "degraded" || len(dReport.FlowAccounts) != 3 {
			t.Fatalf("unexpected failed doctor report: %+v", dReport)
		}
		if dReport.FlowAccounts[0].Status != "cookie_expired" || dReport.FlowAccounts[1].Status != "network_error" || dReport.FlowAccounts[2].Status != "disabled" {
			t.Fatalf("expected cookie_expired, network_error, disabled, got %+v", dReport.FlowAccounts)
		}

		stdout.Reset()
		stderr.Reset()
		codeText := run(context.Background(), []string{"doctor", "--config", cfgPath, "--text"}, strings.NewReader(""), &stdout, &stderr, hooks)
		if codeText != 1 || stderr.Len() == 0 {
			t.Fatalf("expected doctor --text exit 1, got code=%d stderr=%q", codeText, stderr.String())
		}
		assertNoSecretLeak(t, "failed doctor text", stdout.String()+stderr.String(), canaries...)
		if !strings.Contains(stdout.String(), "cookie_expired") || !strings.Contains(stdout.String(), "network_error") {
			t.Fatalf("expected cookie_expired and network_error in doctor --text, got:\n%s", stdout.String())
		}
	}

	{
		wrongKey := bytes.Repeat([]byte{0x42}, vault.AES256KeySize)
		t.Setenv(config.MasterKeyEnvVar, hex.EncodeToString(wrongKey))

		for _, cmdArgs := range [][]string{
			{"quota", "--config", cfgPath},
			{"quota", "--config", cfgPath, "--text"},
			{"doctor", "--config", cfgPath},
			{"doctor", "--config", cfgPath, "--text"},
		} {
			var stdout, stderr bytes.Buffer
			code := run(context.Background(), cmdArgs, strings.NewReader(""), &stdout, &stderr, hooks)
			if code != 1 || stderr.Len() == 0 {
				t.Fatalf("expected exit 1 on wrong master key for %v, got code=%d stderr=%q", cmdArgs, code, stderr.String())
			}
			assertNoSecretLeak(t, "wrong master key "+strings.Join(cmdArgs, " "), stdout.String()+stderr.String(), canaries...)
		}
		t.Setenv(config.MasterKeyEnvVar, "")
	}

	for _, badArgs := range [][]string{
		{"quota", "--unknown=" + flagSecret},
		{"doctor", "--unknown=" + flagSecret},
		{"quota", "--json", "--text"},
		{"doctor", "--json", "--format", "text"},
		{"quota", "--format", "xml"},
	} {
		var stdout, stderr bytes.Buffer
		code := run(context.Background(), badArgs, strings.NewReader(""), &stdout, &stderr, hooks)
		if code != 2 || stdout.Len() != 0 || stderr.Len() == 0 {
			t.Fatalf("expected exit 2 + empty stdout for %v, got code=%d stdout=%q stderr=%q", badArgs, code, stdout.String(), stderr.String())
		}
		assertNoSecretLeak(t, "flag error", stdout.String()+stderr.String(), canaries...)
	}
}
