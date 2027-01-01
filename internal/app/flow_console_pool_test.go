package app

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func seedPersistedConsoleCatalog(t *testing.T, dataDir string, cat persistedFlowCatalog) {
	t.Helper()
	key, err := config.ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("ResolveVaultKey: %v", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(dataDir, flowConsoleCatalogFileName), key)
	clear(key)
	if err != nil {
		t.Fatalf("NewFileVault(%s): %v", flowConsoleCatalogFileName, err)
	}
	raw, err := json.Marshal(cat)
	if err != nil {
		t.Fatalf("Marshal catalog: %v", err)
	}
	if err := fv.Set(flowConsoleCatalogKey, vault.NewSecretString(string(raw))); err != nil {
		t.Fatalf("Set catalog: %v", err)
	}
}

func fetchConsoleAccountMap(t *testing.T, h http.Handler) map[string]gateway.FlowAccountView {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /console/api/flow/accounts got %d: %s", rec.Code, rec.Body.String())
	}
	var resp struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode console accounts response: %v", err)
	}
	byID := make(map[string]gateway.FlowAccountView, len(resp.Accounts))
	for _, a := range resp.Accounts {
		byID[a.ID] = a
	}
	return byID
}

func TestFlowConsolePreservesConfigTierMaxConcurrencyZeroAndLiveQuotaSync(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	seedFlowVaultSession(t, dataDir, "flow-cfg-plus", "cfgplus@example.com")
	seedFlowVaultSession(t, dataDir, "flow-unsynced", "unsynced@example.com")

	seedPersistedConsoleCatalog(t, dataDir, persistedFlowCatalog{
		Version: 1,
		Accounts: []flowConsoleRecord{
			{
				ID:               "flow-cfg-plus",
				Email:            "cfgplus@example.com",
				Alias:            "Persisted Plus Alias",
				Enabled:          true,
				Tier:             "unknown",
				Priority:         1,
				ImageConcurrency: 2,
				VideoConcurrency: 1,
			},
		},
	})

	flowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cookieHdr := r.Header.Get("Cookie")
		email := "unsynced@example.com"
		paygate := 8
		credits := 2500.0
		if strings.Contains(cookieHdr, "flow-cfg-plus") {
			email = "cfgplus@example.com"
			paygate = 1
			credits = 320.0
		}
		if r.Method == http.MethodGet {
			_, _ = fmt.Fprintf(w, `<!doctype html><html><body><script>window.WIZ_global_data={"cfb2h":"boq_labs-ai-sandbox-frontend_20260401.01_p0","FdrFJe":"555111","SNlM0e":"at-sync","oPEP7c":%q};</script></body></html>`, email)
			return
		}
		rawBody, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(rawBody))
		var envelope [][][]any
		_ = json.Unmarshal([]byte(vals.Get("f.req")), &envelope)
		rpcID, _ := envelope[0][0][0].(string)
		if rpcID == "nzlxg" {
			_, _ = w.Write([]byte(flowBatchExecuteBody(flowWRBFrame("nzlxg", []any{credits, paygate, nil, nil, nil, nil, time.Now().Add(24 * time.Hour).Unix()}))))
			return
		}
		http.Error(w, "unexpected rpc "+rpcID, http.StatusBadRequest)
	}))
	defer flowSrv.Close()

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: flowSrv.URL,
				Accounts: []config.AccountConfig{
					{
						ID:               "flow-cfg-plus",
						Tier:             "Plus",
						Enabled:          true,
						Priority:         1,
						ImageConcurrency: 2,
						VideoConcurrency: 1,
					},
					{
						ID:             "flow-unsynced",
						Enabled:        true,
						Priority:       2,
						MaxConcurrency: 3,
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

	snap, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Ledger.Snapshot: %v", err)
	}
	ledgerByID := make(map[string]domain.AccountState, len(snap))
	for _, st := range snap {
		ledgerByID[st.ID] = st
	}

	plusLedger := ledgerByID["flow-cfg-plus"]
	if plusLedger.Tier != domain.FlowTierPlus {
		t.Fatalf("flow-cfg-plus ledger Tier = %q, want %q", plusLedger.Tier, domain.FlowTierPlus)
	}
	if plusLedger.MaxConcurrency != 0 || plusLedger.ImageConcurrency != 2 || plusLedger.VideoConcurrency != 1 {
		t.Fatalf("flow-cfg-plus concurrency = max:%d img:%d vid:%d, want max:0 img:2 vid:1",
			plusLedger.MaxConcurrency, plusLedger.ImageConcurrency, plusLedger.VideoConcurrency)
	}

	unsyncedLedger := ledgerByID["flow-unsynced"]
	if unsyncedLedger.Tier != domain.FlowTierUnknown {
		t.Fatalf("flow-unsynced initial ledger Tier = %q, want empty/unknown", unsyncedLedger.Tier)
	}
	if unsyncedLedger.MaxConcurrency != 3 {
		t.Fatalf("flow-unsynced MaxConcurrency = %d, want 3", unsyncedLedger.MaxConcurrency)
	}

	h := rt.Gateway.Handler()
	viewsBefore := fetchConsoleAccountMap(t, h)
	if viewsBefore["flow-cfg-plus"].Tier != "Plus" || viewsBefore["flow-cfg-plus"].MaxConcurrency != 0 {
		t.Fatalf("console view before sync for flow-cfg-plus = %+v, want Tier=Plus MaxConcurrency=0", viewsBefore["flow-cfg-plus"])
	}
	if viewsBefore["flow-unsynced"].Tier != "unknown" || viewsBefore["flow-unsynced"].MaxConcurrency != 3 {
		t.Fatalf("console view before sync for flow-unsynced = %+v, want Tier=unknown MaxConcurrency=3", viewsBefore["flow-unsynced"])
	}

	msAcq := rt.Ledger.(ledger.MediaSlotAcquirer)
	imgHold, err := msAcq.AcquireMediaSlot(ctx, "flow-cfg-plus", domain.MediaImage, domain.BucketMonthlySub, 1, time.Minute)
	if err != nil {
		t.Fatalf("AcquireMediaSlot image: %v", err)
	}
	vidHold, err := msAcq.AcquireMediaSlot(ctx, "flow-cfg-plus", domain.MediaVideo, domain.BucketMonthlySub, 1, time.Minute)
	if err != nil {
		t.Fatalf("AcquireMediaSlot video: %v", err)
	}
	viewsHeld := fetchConsoleAccountMap(t, h)
	if viewsHeld["flow-cfg-plus"].ActiveSlots != 2 || viewsHeld["flow-cfg-plus"].MaxConcurrency != 0 {
		t.Fatalf("expected active_slots=2 max_concurrency=0 on flow-cfg-plus, got %+v", viewsHeld["flow-cfg-plus"])
	}
	_ = rt.Ledger.Release(ctx, imgHold.ID)
	_ = rt.Ledger.Release(ctx, vidHold.ID)

	syncRes := rt.SyncQuotas(ctx)
	if len(syncRes) != 2 {
		t.Fatalf("SyncQuotas results = %+v, want 2 accounts", syncRes)
	}
	viewsAfter := fetchConsoleAccountMap(t, h)
	if viewsAfter["flow-unsynced"].Tier != "Ultra" || viewsAfter["flow-unsynced"].Email != "unsynced@example.com" {
		t.Fatalf("expected live-synced Tier=Ultra Email=unsynced@example.com in console view, got %+v", viewsAfter["flow-unsynced"])
	}
	if !viewsAfter["flow-unsynced"].CreditsKnown || viewsAfter["flow-unsynced"].Credits == nil || *viewsAfter["flow-unsynced"].Credits != 2500 {
		t.Fatalf("expected live-synced Credits=2500 in console view, got %+v", viewsAfter["flow-unsynced"])
	}

	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/flow-unsynced", strings.NewReader(`{"alias":"Synced Ultra Studio"}`)))
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH flow-unsynced got %d: %s", patchRec.Code, patchRec.Body.String())
	}
	quote8K := httptest.NewRecorder()
	h.ServeHTTP(quote8K, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"gemini-3.1-flash-image-8k","prompt":"nebula"}`)))
	if quote8K.Code != http.StatusOK || !strings.Contains(quote8K.Body.String(), `"flow-unsynced"`) {
		t.Fatalf("expected 8K quote routed to flow-unsynced after alias patch, got %d: %s", quote8K.Code, quote8K.Body.String())
	}

	clearTierRec := httptest.NewRecorder()
	h.ServeHTTP(clearTierRec, httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/flow-unsynced", strings.NewReader(`{"tier":"unknown"}`)))
	if clearTierRec.Code != http.StatusOK {
		t.Fatalf("PATCH clear tier to unknown got %d: %s", clearTierRec.Code, clearTierRec.Body.String())
	}
	viewsCleared := fetchConsoleAccountMap(t, h)
	if viewsCleared["flow-unsynced"].Tier != "unknown" {
		t.Fatalf("expected explicit PATCH tier=unknown to clear tier, got %+v", viewsCleared["flow-unsynced"])
	}
}

func TestFlowConsoleAutoDisableVisibilityAndReEnableClearsLedgerFailures(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")
	ctx := t.Context()
	dataDir := t.TempDir()

	seedFlowVaultSession(t, dataDir, "flow-auto-1", "auto1@example.com")
	stubSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer stubSrv.Close()

	rt, err := BuildFromConfig(ctx, config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"flow": {
				Endpoint: stubSrv.URL,
				Accounts: []config.AccountConfig{
					{
						ID:               "flow-auto-1",
						Tier:             "Plus",
						Enabled:          true,
						ImageConcurrency: 1,
						VideoConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
		},
	}, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	mgr, ok := rt.Ledger.(ledger.AccountStatusManager)
	if !ok {
		t.Fatalf("expected rt.Ledger (%T) to implement ledger.AccountStatusManager", rt.Ledger)
	}
	h := rt.Gateway.Handler()

	const leakedToken = "ya29.a0AfH6SMBxAutoDisableLeakSecret998877"
	for i := 1; i <= ledger.DefaultAutoDisableFailureThreshold; i++ {
		count, disabled, fErr := mgr.RecordAccountFailure(ctx, "flow-auto-1", false, "upstream 500 Authorization: Bearer "+leakedToken)
		if fErr != nil {
			t.Fatalf("RecordAccountFailure #%d: %v", i, fErr)
		}
		if i == ledger.DefaultAutoDisableFailureThreshold && (!disabled || count != 3) {
			t.Fatalf("expected auto-disabled on failure #3, got count=%d disabled=%v", count, disabled)
		}
	}

	viewsAfter3 := fetchConsoleAccountMap(t, h)
	v3 := viewsAfter3["flow-auto-1"]
	if v3.Enabled || v3.Status != gateway.FlowStatusDisabled {
		t.Fatalf("expected console view disabled after 3 failures, got %+v", v3)
	}
	if !strings.Contains(v3.DisabledReason, "auto-disabled") || strings.Contains(v3.DisabledReason, leakedToken) {
		t.Fatalf("unexpected or unredacted disabled_reason: %q", v3.DisabledReason)
	}

	patchRec := httptest.NewRecorder()
	h.ServeHTTP(patchRec, httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/flow-auto-1", strings.NewReader(`{"alias":"Auto One","enabled":false}`)))
	if patchRec.Code != http.StatusOK {
		t.Fatalf("PATCH disabled account got %d: %s", patchRec.Code, patchRec.Body.String())
	}
	viewsPatched := fetchConsoleAccountMap(t, h)
	if viewsPatched["flow-auto-1"].Enabled || !strings.Contains(viewsPatched["flow-auto-1"].DisabledReason, "auto-disabled") {
		t.Fatalf("expected auto-disabled reason preserved across alias edit, got %+v", viewsPatched["flow-auto-1"])
	}

	enRec := httptest.NewRecorder()
	h.ServeHTTP(enRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/flow-auto-1/enable", nil))
	if enRec.Code != http.StatusOK {
		t.Fatalf("POST .../enable got %d: %s", enRec.Code, enRec.Body.String())
	}
	snap1, err := rt.Ledger.Snapshot(ctx)
	if err != nil || len(snap1) != 1 {
		t.Fatalf("Snapshot after enable: len=%d err=%v", len(snap1), err)
	}
	if !snap1[0].Enabled || snap1[0].DisabledReason != "" || snap1[0].ConsecutiveFailures != 0 {
		t.Fatalf("expected ledger enabled with 0 consecutive failures and empty disabled_reason, got %+v", snap1[0])
	}
	viewsEnabled := fetchConsoleAccountMap(t, h)
	if !viewsEnabled["flow-auto-1"].Enabled || viewsEnabled["flow-auto-1"].Status != gateway.FlowStatusActive || viewsEnabled["flow-auto-1"].DisabledReason != "" {
		t.Fatalf("expected console view active after enable, got %+v", viewsEnabled["flow-auto-1"])
	}

	if _, disabled, fErr := mgr.RecordAccountFailure(ctx, "flow-auto-1", true, "HTTP 429 rate limited"); fErr != nil || !disabled {
		t.Fatalf("RecordAccountFailure 429: disabled=%v err=%v", disabled, fErr)
	}
	views429 := fetchConsoleAccountMap(t, h)
	if views429["flow-auto-1"].Enabled || views429["flow-auto-1"].Status != gateway.FlowStatusDisabled || !strings.Contains(views429["flow-auto-1"].DisabledReason, "429") {
		t.Fatalf("expected 429 auto-disable reflected in console list, got %+v", views429["flow-auto-1"])
	}

	enRec2 := httptest.NewRecorder()
	h.ServeHTTP(enRec2, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/flow-auto-1/enable", nil))
	if enRec2.Code != http.StatusOK {
		t.Fatalf("second POST .../enable got %d: %s", enRec2.Code, enRec2.Body.String())
	}
	quoteRec := httptest.NewRecorder()
	h.ServeHTTP(quoteRec, httptest.NewRequest(http.MethodPost, "/v1/media/quote", strings.NewReader(`{"kind":"image","model":"gemini-3.1-flash-image","prompt":"sunrise"}`)))
	if quoteRec.Code != http.StatusOK || !strings.Contains(quoteRec.Body.String(), `"flow-auto-1"`) {
		t.Fatalf("expected re-enabled flow-auto-1 routable on /v1/media/quote, got %d: %s", quoteRec.Code, quoteRec.Body.String())
	}

	disRec := httptest.NewRecorder()
	h.ServeHTTP(disRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/flow-auto-1/disable", strings.NewReader(`{"reason":"scheduled rotation pause"}`)))
	if disRec.Code != http.StatusOK {
		t.Fatalf("POST .../disable got %d: %s", disRec.Code, disRec.Body.String())
	}
	snapDis, err := rt.Ledger.Snapshot(ctx)
	if err != nil || len(snapDis) != 1 {
		t.Fatalf("Snapshot after manual disable: len=%d err=%v", len(snapDis), err)
	}
	if snapDis[0].Enabled || snapDis[0].DisabledReason != "scheduled rotation pause" {
		t.Fatalf("expected ledger DisabledReason='scheduled rotation pause', got %+v", snapDis[0])
	}

	const rawPatchSecret = "ya29.a0AfH6SMBxPatchReasonSecret554433"
	patchReasonRec := httptest.NewRecorder()
	h.ServeHTTP(patchReasonRec, httptest.NewRequest(http.MethodPatch, "/console/api/flow/accounts/flow-auto-1",
		strings.NewReader(fmt.Sprintf(`{"disabled_reason":"paused token=%s"}`, rawPatchSecret))))
	if patchReasonRec.Code != http.StatusOK {
		t.Fatalf("PATCH disabled_reason got %d: %s", patchReasonRec.Code, patchReasonRec.Body.String())
	}
	if strings.Contains(patchReasonRec.Body.String(), rawPatchSecret) {
		t.Fatalf("PATCH disabled_reason leaked raw secret: %s", patchReasonRec.Body.String())
	}
	assertDiskFilesLeakNoSecrets(t, dataDir, leakedToken, rawPatchSecret)
}

func TestAssertDiskFilesLeakNoSecretsSkipsLockFiles(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "safe.json"), []byte(`{"ok":true}`), 0o600); err != nil {
		t.Fatalf("write safe.json: %v", err)
	}
	for _, lockName := range []string{"difflo.db.executor.lock", "FLOW_ACCOUNTS.ENC.LOCK"} {
		p := filepath.Join(dir, lockName)
		if err := os.WriteFile(p, []byte("locked"), 0o600); err != nil {
			t.Fatalf("write %s: %v", lockName, err)
		}
		if runtime.GOOS != "windows" && os.Geteuid() != 0 {
			if err := os.Chmod(p, 0o000); err != nil {
				t.Fatalf("chmod 0000 %s: %v", lockName, err)
			}
			t.Cleanup(func() { _ = os.Chmod(p, 0o600) })
		}
	}

	assertDiskFilesLeakNoSecrets(t, dir, "superSecretValue123")
}
