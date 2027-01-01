package app

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func seedCustomFlowVaultSession(
	t *testing.T,
	dataDir string,
	accountID string,
	email string,
	osidVal string,
	sidVal string,
	expiresAt time.Time,
) {
	t.Helper()
	key, err := config.ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	now := time.Now().UTC()
	_, _, err = flow.SaveSession(fv, flow.SessionRecord{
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
	}, now)
	if err != nil {
		t.Fatalf("SaveSession(%s): %v", accountID, err)
	}
}

func seedVaultSecret(t *testing.T, dataDir, secretKey, secretVal string) {
	t.Helper()
	key, err := config.ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault: %v", err)
	}
	if err := fv.Set(secretKey, vault.NewSecretString(secretVal)); err != nil {
		t.Fatalf("fv.Set(%s): %v", secretKey, err)
	}
}

func assertAppNoLeak(t *testing.T, label string, payload any, err error, canaries []string) {
	t.Helper()
	raw, mErr := json.Marshal(payload)
	if mErr != nil {
		t.Fatalf("marshal %s: %v", label, mErr)
	}
	combined := string(raw)
	if err != nil {
		combined += "\n" + err.Error()
	}
	for _, secret := range canaries {
		if secret == "" {
			continue
		}
		if strings.Contains(combined, secret) {
			t.Fatalf("%s leaked sensitive canary", label)
		}
	}
}

func TestFlowInspectQuotaAndOnlineDoctorSuccess(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	const (
		proxyUser     = "FlowProxyUserCanary7711"
		proxyPass     = "FlowProxyPassCanary8822"
		inlineCapKey  = "CaptchaInlineKeyCanary9933"
		vaultCapKey   = "CaptchaVaultKeyCanary4455"
		vaultCapEntry = "flow/captcha-test"
	)
	proxyBasicB64 := base64.StdEncoding.EncodeToString([]byte(proxyUser + ":" + proxyPass))

	type fixtureAccount struct {
		id          string
		email       string
		osid        string
		sid         string
		paygateCode int
		credits     float64
		wantTier    domain.FlowTier
		useProxy    bool
	}
	fixtures := []fixtureAccount{
		{
			id:          "flow-free",
			email:       "free.tier@example.com",
			osid:        "OSIDSecretCanaryFree1001",
			sid:         "SIDSecretCanaryFree2001",
			paygateCode: 3,
			credits:     0,
			wantTier:    domain.FlowTierFree,
		},
		{
			id:          "flow-plus",
			email:       "plus.tier@example.com",
			osid:        "OSIDSecretCanaryPlus1002",
			sid:         "SIDSecretCanaryPlus2002",
			paygateCode: 1,
			credits:     312.75,
			wantTier:    domain.FlowTierPlus,
		},
		{
			id:          "flow-ult",
			email:       "ult.tier@example.com",
			osid:        "OSIDSecretCanaryUlt1003",
			sid:         "SIDSecretCanaryUlt2003",
			paygateCode: 2,
			credits:     1000,
			wantTier:    domain.FlowTierUlt,
			useProxy:    true,
		},
		{
			id:          "flow-ultra",
			email:       "ultra.tier@example.com",
			osid:        "OSIDSecretCanaryUltra1004",
			sid:         "SIDSecretCanaryUltra2004",
			paygateCode: 8,
			credits:     2500,
			wantTier:    domain.FlowTierUltra,
		},
	}

	canaries := []string{proxyUser, proxyPass, proxyUser + ":" + proxyPass, proxyBasicB64, inlineCapKey, vaultCapKey}
	expiresAt := time.Now().UTC().Add(24 * time.Hour)
	for _, f := range fixtures {
		seedCustomFlowVaultSession(t, dataDir, f.id, f.email, f.osid, f.sid, expiresAt)
		canaries = append(canaries, f.osid, f.sid)
	}
	seedVaultSecret(t, dataDir, vaultCapEntry, vaultCapKey)

	var getHits atomic.Int32
	var quotaHits atomic.Int32
	resetUnix := time.Date(2027, 1, 15, 0, 0, 0, 0, time.UTC).Unix()

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookieHdr := r.Header.Get("Cookie")
		var matched *fixtureAccount
		for i := range fixtures {
			if strings.Contains(cookieHdr, fixtures[i].osid) && strings.Contains(cookieHdr, fixtures[i].sid) {
				matched = &fixtures[i]
				break
			}
		}
		if matched == nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.Method == http.MethodGet {
			getHits.Add(1)
			_, _ = fmt.Fprintf(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"777111","SNlM0e":"at-%s","oPEP7c":%q};</script></body></html>`, matched.id, matched.email)
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		if rpcID != "nzlxg" {
			http.Error(w, "unexpected rpc", http.StatusBadRequest)
			return
		}
		quotaHits.Add(1)
		_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{
			matched.credits, matched.paygateCode, nil, nil, nil, nil, resetUnix,
		}))))
	}))
	defer flowSrv.Close()

	proxySrv, flowProxied, _ := startForwardAuthProxy(t, proxyUser, proxyPass)
	proxyHost := strings.TrimPrefix(proxySrv.URL, "http://")
	authProxyURL := fmt.Sprintf("http://%s:%s@%s", proxyUser, proxyPass, proxyHost)
	bypassTrue := true

	accConfigs := make([]config.AccountConfig, 0, len(fixtures))
	for i, f := range fixtures {
		ac := config.AccountConfig{
			ID:       f.id,
			Enabled:  true,
			Priority: i + 1,
		}
		if f.useProxy {
			ac.ProxyURL = authProxyURL
		}
		accConfigs = append(accConfigs, ac)
	}

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:    flowSrv.URL,
				BypassProxy: &bypassTrue,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   inlineCapKey,
					VaultKey: vaultCapEntry,
				},
				Accounts: accConfigs,
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		InspectOnly:    true,
		Version:        "0.2.0-inspect-ok",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig(InspectOnly): %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	quotaReport, qErr := rt.Quota(ctx, true)
	if qErr != nil {
		t.Fatalf("rt.Quota: %v", qErr)
	}
	assertAppNoLeak(t, "QuotaReport success", quotaReport, qErr, canaries)

	if quotaHits.Load() != 4 {
		t.Fatalf("expected 4 live nzlxg quota RPCs, got %d", quotaHits.Load())
	}
	if len(quotaReport.FlowAccounts) != 4 {
		t.Fatalf("expected 4 FlowAccounts in QuotaReport, got %d", len(quotaReport.FlowAccounts))
	}
	for i, want := range fixtures {
		got := quotaReport.FlowAccounts[i]
		if got.AccountID != want.id || got.Email != want.email || got.Tier != want.wantTier {
			t.Fatalf("FlowAccounts[%d] = (%s, %s, %s), want (%s, %s, %s)",
				i, got.AccountID, got.Email, got.Tier, want.id, want.email, want.wantTier)
		}
		if !got.KnownExact || got.RemainingCredits == nil || *got.RemainingCredits != want.credits {
			t.Fatalf("FlowAccounts[%d] remaining_credits = %v (known_exact=%t), want %v",
				i, got.RemainingCredits, got.KnownExact, want.credits)
		}
		if got.Status != "synced" || !got.Enabled {
			t.Fatalf("FlowAccounts[%d] status=%q enabled=%t, want synced/true", i, got.Status, got.Enabled)
		}
		if want.useProxy && !strings.HasPrefix(got.ProxyURL, "http://[REDACTED]@") {
			t.Fatalf("expected redacted proxy URL on %s, got %q", want.id, got.ProxyURL)
		}
	}

	proxiedBeforeDoctor := flowProxied.Load()
	if proxiedBeforeDoctor < 2 {
		t.Fatalf("expected flow-ult quota bootstrap+RPC routed through proxy, got %d hits", proxiedBeforeDoctor)
	}

	docReport, docErr := rt.Doctor(ctx)
	if docErr != nil {
		t.Fatalf("rt.Doctor: %v (report=%+v)", docErr, docReport)
	}
	assertAppNoLeak(t, "DoctorReport success", docReport, docErr, canaries)

	if !docReport.Ready || docReport.Status != "ok" || docReport.AccountCount != 4 || len(docReport.FlowAccounts) != 4 {
		t.Fatalf("unexpected DoctorReport: %+v", docReport)
	}
	if flowProxied.Load() <= proxiedBeforeDoctor {
		t.Fatalf("expected online Doctor check for flow-ult to traverse account proxy (%d -> %d)", proxiedBeforeDoctor, flowProxied.Load())
	}
	for i, want := range fixtures {
		chk := docReport.FlowAccounts[i]
		if chk.AccountID != want.id || chk.Email != want.email || !chk.Valid || chk.Status != "valid" || chk.Error != "" {
			t.Fatalf("Doctor FlowAccounts[%d] = %+v, want valid %s", i, chk, want.email)
		}
	}
}

func TestFlowInspectFailureClassificationAndZeroSecretLeakage(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	const (
		proxyUser = "LeakTestProxyUser31415"
		proxyPass = "LeakTestProxyPass92653"
		capKey    = "LeakTestCaptchaKey58979"

		osidHTTP401  = "OSIDLeakCanaryHTTP401_AAAA1111"
		sidHTTP401   = "SIDLeakCanaryHTTP401_BBBB2222"
		osidRedirect = "OSIDLeakCanaryRedirect_CCCC3333"
		sidRedirect  = "SIDLeakCanaryRedirect_DDDD4444"
		osidLocalExp = "OSIDLeakCanaryLocalExp_EEEE5555"
		sidLocalExp  = "SIDLeakCanaryLocalExp_FFFF6666"
		osidProxyErr = "OSIDLeakCanaryProxyErr_GGGG7777"
		sidProxyErr  = "SIDLeakCanaryProxyErr_HHHH8888"
		osidNetDown  = "OSIDLeakCanaryNetDown_IIII9999"
		sidNetDown   = "SIDLeakCanaryNetDown_JJJJ0000"
	)
	proxyBasicB64 := base64.StdEncoding.EncodeToString([]byte(proxyUser + ":" + proxyPass))
	canaries := []string{
		proxyUser, proxyPass, proxyUser + ":" + proxyPass, proxyBasicB64, capKey,
		osidHTTP401, sidHTTP401,
		osidRedirect, sidRedirect,
		osidLocalExp, sidLocalExp,
		osidProxyErr, sidProxyErr,
		osidNetDown, sidNetDown,
	}

	future := time.Now().UTC().Add(24 * time.Hour)
	past := time.Now().UTC().Add(-2 * time.Hour)

	seedCustomFlowVaultSession(t, dataDir, "flow-401", "auth401@example.com", osidHTTP401, sidHTTP401, future)
	seedCustomFlowVaultSession(t, dataDir, "flow-redirect", "redirect@example.com", osidRedirect, sidRedirect, future)
	seedCustomFlowVaultSession(t, dataDir, "flow-local-exp", "localexp@example.com", osidLocalExp, sidLocalExp, past)
	seedCustomFlowVaultSession(t, dataDir, "flow-proxy-fail", "proxyfail@example.com", osidProxyErr, sidProxyErr, future)
	seedCustomFlowVaultSession(t, dataDir, "flow-net-down", "netdown@example.com", osidNetDown, sidNetDown, future)

	var (
		mu   sync.Mutex
		mode = "auth_and_proxy_failures"
	)

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookieHdr := r.Header.Get("Cookie")
		mu.Lock()
		_ = mode
		mu.Unlock()

		if strings.Contains(cookieHdr, osidRedirect) {
			http.Redirect(w, r, "https://accounts.google.com/ServiceLogin?continue=https://flow.google.com/projects", http.StatusFound)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprintf(w, "upstream rejected Cookie: %s captcha=%s proxy=%s:%s", cookieHdr, capKey, proxyUser, proxyPass)
	}))
	defer flowSrv.Close()

	badProxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = fmt.Fprintf(w, "proxy upstream failed auth=%s user=%s pass=%s cookie=%s key=%s",
			r.Header.Get("Proxy-Authorization"), proxyUser, proxyPass, r.Header.Get("Cookie"), capKey)
	}))
	defer badProxySrv.Close()
	badProxyHost := strings.TrimPrefix(badProxySrv.URL, "http://")
	badProxyURL := fmt.Sprintf("http://%s:%s@%s", proxyUser, proxyPass, badProxyHost)

	deadSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	deadURL := deadSrv.URL
	deadSrv.Close()

	bypassTrue := true
	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:    flowSrv.URL,
				BypassProxy: &bypassTrue,
				Captcha: &config.CaptchaConfig{
					Provider: "yescaptcha",
					APIKey:   capKey,
				},
				Accounts: []config.AccountConfig{
					{ID: "flow-401", Enabled: true, Priority: 1},
					{ID: "flow-redirect", Enabled: true, Priority: 2},
					{ID: "flow-local-exp", Enabled: true, Priority: 3},
					{ID: "flow-missing", Enabled: true, Priority: 4},
					{ID: "flow-proxy-fail", Enabled: true, Priority: 5, ProxyURL: badProxyURL},
					{ID: "flow-net-down", Enabled: true, Priority: 6, BaseURL: deadURL},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		InspectOnly:    true,
		Version:        "0.2.0-inspect-fail",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	quotaReport, qErr := rt.Quota(ctx, true)
	if qErr != nil {
		t.Fatalf("rt.Quota unexpected top-level error: %v", qErr)
	}
	assertAppNoLeak(t, "QuotaReport failures", quotaReport, qErr, canaries)

	if len(quotaReport.FlowAccounts) != 6 {
		t.Fatalf("expected 6 FlowAccounts in QuotaReport, got %d", len(quotaReport.FlowAccounts))
	}
	for _, fa := range quotaReport.FlowAccounts {
		if fa.Status != "error" || fa.Error == "" {
			t.Fatalf("expected explicit error status for %s, got %+v", fa.AccountID, fa)
		}
		if fa.KnownExact || fa.RemainingCredits != nil {
			t.Fatalf("failed quota sync for %s must never fabricate remaining credits, got %+v", fa.AccountID, fa)
		}
	}

	docReport, docErr := rt.Doctor(ctx)
	if docErr == nil {
		t.Fatalf("expected non-nil Doctor error when Flow online checks fail, got report=%+v", docReport)
	}
	assertAppNoLeak(t, "DoctorReport failures", docReport, docErr, canaries)

	if docReport.Ready || docReport.Status != "degraded" || docReport.Error == "" {
		t.Fatalf("expected degraded non-ready DoctorReport, got %+v", docReport)
	}
	wantStatuses := map[string]string{
		"flow-401":        "cookie_expired",
		"flow-redirect":   "cookie_expired",
		"flow-local-exp":  "cookie_expired",
		"flow-missing":    "cookie_missing",
		"flow-proxy-fail": "network_error",
		"flow-net-down":   "network_error",
	}
	if len(docReport.FlowAccounts) != len(wantStatuses) {
		t.Fatalf("expected %d FlowAccounts checks, got %d", len(wantStatuses), len(docReport.FlowAccounts))
	}
	for _, chk := range docReport.FlowAccounts {
		wantStatus := wantStatuses[chk.AccountID]
		if chk.Valid || chk.Status != wantStatus || chk.Error == "" {
			t.Fatalf("account %s check = %+v, want valid=false status=%q with non-empty error", chk.AccountID, chk, wantStatus)
		}
	}
}

func TestFlowInspectDisabledAccountSkipsOnlineCheckAndShortProxyPassRedacted(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	const (
		shortUser = "usr9"
		shortPass = "pw79"
		osidOK    = "OSIDActiveShortTest1122"
		sidOK     = "SIDActiveShortTest3344"
		osidDis   = "OSIDDisabledExpired5566"
		sidDis    = "SIDDisabledExpired7788"
	)
	canaries := []string{shortUser, shortPass, shortUser + ":" + shortPass, osidOK, sidOK, osidDis, sidDis}

	future := time.Now().UTC().Add(24 * time.Hour)
	past := time.Now().UTC().Add(-2 * time.Hour)
	seedCustomFlowVaultSession(t, dataDir, "flow-active", "active@example.com", osidOK, sidOK, future)
	seedCustomFlowVaultSession(t, dataDir, "flow-disabled", "disabled@example.com", osidDis, sidDis, past)

	var disabledHits atomic.Int32
	deadDisabledSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		disabledHits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer deadDisabledSrv.Close()

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			_, _ = w.Write([]byte(`<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"111","SNlM0e":"at-1","oPEP7c":"active@example.com"};</script></body></html>`))
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = fmt.Fprintf(w, "upstream echoed short proxy pass %s and user %s\nwith\ttab", shortPass, shortUser)
	}))
	defer flowSrv.Close()

	proxySrv, _, _ := startForwardAuthProxy(t, shortUser, shortPass)
	shortProxyURL := fmt.Sprintf("http://%s:%s@%s", shortUser, shortPass, strings.TrimPrefix(proxySrv.URL, "http://"))
	bypassTrue := true

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint:    flowSrv.URL,
				BypassProxy: &bypassTrue,
				Accounts: []config.AccountConfig{
					{ID: "flow-active", Enabled: true, Priority: 1, ProxyURL: shortProxyURL},
					{ID: "flow-disabled", Enabled: false, Priority: 2, BaseURL: deadDisabledSrv.URL},
				},
			},
		},
	}

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
		InspectOnly:    true,
		Version:        "0.2.0-short-disabled",
		FlowHTTPClient: flowSrv.Client(),
	})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	docReport, docErr := rt.Doctor(ctx)
	if docErr != nil {
		t.Fatalf("expected healthy Doctor when only enabled Flow account is valid, got err=%v report=%+v", docErr, docReport)
	}
	assertAppNoLeak(t, "DoctorReport disabled+shortProxy", docReport, docErr, canaries)
	if !docReport.Ready || docReport.Status != "ok" || len(docReport.FlowAccounts) != 2 {
		t.Fatalf("unexpected DoctorReport: %+v", docReport)
	}
	if docReport.FlowAccounts[0].Status != "valid" || !docReport.FlowAccounts[0].Valid {
		t.Fatalf("expected flow-active valid, got %+v", docReport.FlowAccounts[0])
	}
	if docReport.FlowAccounts[1].Status != "disabled" || docReport.FlowAccounts[1].Valid || docReport.FlowAccounts[1].Email != "disabled@example.com" {
		t.Fatalf("expected flow-disabled status=disabled with resolved email, got %+v", docReport.FlowAccounts[1])
	}
	if disabledHits.Load() != 0 {
		t.Fatalf("disabled Flow account must not make outbound HTTP requests during Doctor, got %d", disabledHits.Load())
	}

	quotaReport, qErr := rt.Quota(ctx, true)
	assertAppNoLeak(t, "QuotaReport short proxy pass leak check", quotaReport, qErr, canaries)
}
