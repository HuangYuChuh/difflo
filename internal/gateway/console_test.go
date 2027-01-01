package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeFlowConsoleAccount struct {
	id               string
	email            string
	alias            string
	tier             string
	credits          *float64
	status           FlowAccountStatus
	enabled          bool
	disabledReason   string
	statusReason     string
	rawProxyURL      string
	priority         int
	imageConcurrency int
	videoConcurrency int
	rawCookies       string
	updatedAt        time.Time
}

type fakeFlowConsoleService struct {
	mu       sync.Mutex
	accounts map[string]*fakeFlowConsoleAccount
	order    []string
}

func newFakeFlowConsoleService() *fakeFlowConsoleService {
	return &fakeFlowConsoleService{
		accounts: make(map[string]*fakeFlowConsoleAccount),
	}
}

func (f *fakeFlowConsoleService) toView(a *fakeFlowConsoleAccount) FlowAccountView {
	status := a.status
	if !a.enabled {
		status = FlowStatusDisabled
	} else if status == "" {
		status = FlowStatusActive
	}
	maxConc := 0
	if a.imageConcurrency <= 0 && a.videoConcurrency <= 0 {
		maxConc = 1
	}
	var credits *float64
	creditsKnown := false
	creditsDisplay := "unknown"
	if a.credits != nil {
		v := *a.credits
		credits = &v
		creditsKnown = true
		creditsDisplay = fmt.Sprintf("%g", v)
	}
	return FlowAccountView{
		ID:               a.id,
		Email:            a.email,
		Alias:            firstNonEmptyConsole(a.alias, a.email, a.id),
		Tier:             firstNonEmptyConsole(a.tier, "unknown"),
		Credits:          credits,
		CreditsKnown:     creditsKnown,
		CreditsDisplay:   creditsDisplay,
		Status:           status,
		Enabled:          a.enabled,
		DisabledReason:   a.disabledReason,
		StatusReason:     a.statusReason,
		Proxy:            a.rawProxyURL,
		HasProxy:         a.rawProxyURL != "",
		HasProxyPassword: ProxyHasPassword(a.rawProxyURL),
		Priority:         a.priority,
		ImageConcurrency: a.imageConcurrency,
		VideoConcurrency: a.videoConcurrency,
		MaxConcurrency:   maxConc,
		ActiveSlots:      0,
		HasSession:       a.rawCookies != "",
		UpdatedAt:        a.updatedAt,
	}
}

func fakeValidateCookies(raw string) (string, error) {
	if strings.Contains(raw, "INVALID_COOKIE") {
		return "", fmt.Errorf("%w: rejected raw=%s", ErrInvalidFlowSession, raw)
	}
	if idx := strings.Index(raw, "EMAIL="); idx >= 0 {
		rest := raw[idx+len("EMAIL="):]
		if semi := strings.IndexAny(rest, `;" ]}`); semi >= 0 {
			rest = rest[:semi]
		}
		email := strings.ToLower(strings.TrimSpace(rest))
		if strings.Contains(email, "@") {
			return email, nil
		}
	}
	return "default-flow" + "@" + "example.com", nil
}

func (f *fakeFlowConsoleService) ListAccounts(_ context.Context) ([]FlowAccountView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]FlowAccountView, 0, len(f.order))
	for _, id := range f.order {
		if acc, ok := f.accounts[id]; ok {
			out = append(out, f.toView(acc))
		}
	}
	return out, nil
}

func (f *fakeFlowConsoleService) ImportAccount(_ context.Context, inp FlowAccountImportInput) (FlowAccountView, bool, error) {
	email, err := fakeValidateCookies(inp.RawCookies)
	if err != nil {
		return FlowAccountView{}, false, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()

	id := firstNonEmptyConsole(inp.ID, email)
	for existingID, acc := range f.accounts {
		if acc.email == email {
			id = existingID
			break
		}
	}
	existing, updated := f.accounts[id]
	rec := &fakeFlowConsoleAccount{
		id:               id,
		email:            email,
		alias:            firstNonEmptyConsole(inp.Alias, email),
		tier:             inp.Tier,
		credits:          inp.Credits,
		enabled:          inp.Enabled,
		disabledReason:   inp.DisabledReason,
		rawProxyURL:      inp.ProxyURL,
		priority:         inp.Priority,
		imageConcurrency: inp.ImageConcurrency,
		videoConcurrency: inp.VideoConcurrency,
		rawCookies:       inp.RawCookies,
		updatedAt:        time.Now().UTC(),
	}
	if updated && rec.credits == nil {
		rec.credits = existing.credits
	}
	if !updated {
		f.order = append(f.order, id)
	}
	f.accounts[id] = rec
	return f.toView(rec), updated, nil
}

func (f *fakeFlowConsoleService) UpdateAccount(_ context.Context, accountID string, patch FlowAccountPatchInput) (FlowAccountView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	acc, ok := f.accounts[accountID]
	if !ok {
		return FlowAccountView{}, fmt.Errorf("%w: %s", ErrFlowAccountNotFound, accountID)
	}
	if patch.RawCookies != nil {
		email, err := fakeValidateCookies(*patch.RawCookies)
		if err != nil {
			return FlowAccountView{}, err
		}
		if acc.email != "" && email != acc.email {
			return FlowAccountView{}, fmt.Errorf("%w: cookie email mismatch", ErrInvalidFlowSession)
		}
		acc.email = email
		acc.rawCookies = *patch.RawCookies
	}
	if patch.Alias != nil {
		acc.alias = *patch.Alias
	}
	if patch.ClearProxy {
		acc.rawProxyURL = ""
	} else if patch.ProxyURL != nil {
		nextProxy := *patch.ProxyURL
		if nextProxy == "" {
			acc.rawProxyURL = ""
		} else if nextProxy == RedactProxyURL(acc.rawProxyURL) {
			// Retain original proxy and password when redacted form is echoed back.
		} else if ProxyContainsRedactedPlaceholder(nextProxy) {
			return FlowAccountView{}, fmt.Errorf("%w: redacted proxy placeholder cannot replace proxy", ErrInvalidRequest)
		} else {
			acc.rawProxyURL = nextProxy
		}
	}
	if patch.ImageConcurrency != nil {
		acc.imageConcurrency = *patch.ImageConcurrency
	}
	if patch.VideoConcurrency != nil {
		acc.videoConcurrency = *patch.VideoConcurrency
	}
	if patch.Priority != nil {
		acc.priority = *patch.Priority
	}
	if patch.Tier != nil {
		acc.tier = *patch.Tier
	}
	if patch.ClearCredits {
		acc.credits = nil
	} else if patch.Credits != nil {
		v := *patch.Credits
		acc.credits = &v
	}
	if patch.Enabled != nil {
		acc.enabled = *patch.Enabled
		if acc.enabled {
			acc.disabledReason = ""
		}
	}
	if patch.DisabledReason != nil {
		acc.disabledReason = *patch.DisabledReason
	}
	acc.updatedAt = time.Now().UTC()
	return f.toView(acc), nil
}

func (f *fakeFlowConsoleService) SetAccountEnabled(_ context.Context, accountID string, enabled bool, reason string) (FlowAccountView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	acc, ok := f.accounts[accountID]
	if !ok {
		return FlowAccountView{}, fmt.Errorf("%w: %s", ErrFlowAccountNotFound, accountID)
	}
	acc.enabled = enabled
	if enabled {
		acc.disabledReason = ""
	} else {
		acc.disabledReason = reason
	}
	acc.updatedAt = time.Now().UTC()
	return f.toView(acc), nil
}

func (f *fakeFlowConsoleService) DeleteAccount(_ context.Context, accountID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.accounts[accountID]; !ok {
		return fmt.Errorf("%w: %s", ErrFlowAccountNotFound, accountID)
	}
	delete(f.accounts, accountID)
	f.order = slices.DeleteFunc(f.order, func(id string) bool { return id == accountID })
	return nil
}

func (f *fakeFlowConsoleService) BatchImportAccounts(ctx context.Context, items []FlowBatchImportCandidate) (FlowBatchImportReport, error) {
	report := FlowBatchImportReport{
		Total:   len(items),
		Results: make([]FlowBatchImportItemResult, 0, len(items)),
	}
	for _, cand := range items {
		if cand.ParseErr != "" {
			report.Failed++
			report.Results = append(report.Results, FlowBatchImportItemResult{
				Index:  cand.Index,
				Status: "failed",
				ID:     cand.IDHint,
				Error:  cand.ParseErr,
			})
			continue
		}
		secrets := collectConsoleSecrets(cand.Input.RawCookies, cand.Input.ProxyURL)
		view, updated, err := f.ImportAccount(ctx, cand.Input)
		if err != nil {
			report.Failed++
			report.Results = append(report.Results, FlowBatchImportItemResult{
				Index:  cand.Index,
				Status: "failed",
				ID:     cand.IDHint,
				Error:  scrubConsoleSecrets(err.Error(), secrets...),
			})
			continue
		}
		report.Succeeded++
		status := "imported"
		if updated {
			report.Updated++
			status = "updated"
		} else {
			report.Created++
		}
		v := view
		report.Results = append(report.Results, FlowBatchImportItemResult{
			Index:   cand.Index,
			Status:  status,
			ID:      view.ID,
			Email:   view.Email,
			Updated: updated,
			Account: &v,
		})
	}
	return report, nil
}

func (f *fakeFlowConsoleService) ExportAccounts(_ context.Context, includeCreds bool) (FlowAccountsExportBundle, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entries := make([]FlowAccountExportEntry, 0, len(f.order))
	for _, id := range f.order {
		acc, ok := f.accounts[id]
		if !ok {
			continue
		}
		entry := FlowAccountExportEntry{
			ID:               acc.id,
			Email:            acc.email,
			Alias:            acc.alias,
			Enabled:          acc.enabled,
			DisabledReason:   acc.disabledReason,
			Tier:             acc.tier,
			Credits:          acc.credits,
			Priority:         acc.priority,
			ImageConcurrency: acc.imageConcurrency,
			VideoConcurrency: acc.videoConcurrency,
			ProxyURL:         acc.rawProxyURL,
		}
		if includeCreds && acc.rawCookies != "" {
			if strings.HasPrefix(strings.TrimSpace(acc.rawCookies), "[") {
				entry.Cookies = json.RawMessage(acc.rawCookies)
			} else {
				encoded, _ := json.Marshal(acc.rawCookies)
				entry.Cookies = encoded
			}
		}
		entries = append(entries, entry)
	}
	return FlowAccountsExportBundle{
		Version:            1,
		Provider:           "flow",
		IncludeCredentials: includeCreds,
		Accounts:           entries,
	}, nil
}

func buildTestProxyURL(scheme, user, pass, hostPort string) string {
	sep := ":" + "//"
	if pass != "" {
		return scheme + sep + user + ":" + pass + "@" + hostPort
	}
	if user != "" {
		return scheme + sep + user + "@" + hostPort
	}
	return scheme + sep + hostPort
}

func TestConsoleStaticEmbeddedFrontendAndExtensibleNav(t *testing.T) {
	svc := newFakeFlowConsoleService()
	srv := NewServer("127.0.0.1:0", "0.2.0-test", WithFlowConsoleService(svc))
	h := srv.Handler()

	for _, pagePath := range []string{"/", "/console", "/console/"} {
		req := httptest.NewRequest(http.MethodGet, pagePath, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s expected 200, got %d", pagePath, rec.Code)
		}
		if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/html") {
			t.Fatalf("GET %s unexpected Content-Type %q", pagePath, ct)
		}
		html := rec.Body.String()
		for _, want := range []string{
			"Difflo Console",
			"/console/assets/styles.css",
			"/console/assets/app.js",
			`data-nav="accounts"`,
			`data-nav="playground"`,
			`data-nav="logs"`,
		} {
			if !strings.Contains(html, want) {
				t.Fatalf("GET %s missing expected fragment %q", pagePath, want)
			}
		}
	}

	cssRec := httptest.NewRecorder()
	h.ServeHTTP(cssRec, httptest.NewRequest(http.MethodGet, "/console/assets/styles.css", nil))
	if cssRec.Code != http.StatusOK || !strings.HasPrefix(cssRec.Header().Get("Content-Type"), "text/css") {
		t.Fatalf("styles.css failed: code=%d ct=%q", cssRec.Code, cssRec.Header().Get("Content-Type"))
	}

	jsRec := httptest.NewRecorder()
	h.ServeHTTP(jsRec, httptest.NewRequest(http.MethodGet, "/console/assets/app.js", nil))
	if jsRec.Code != http.StatusOK || !strings.HasPrefix(jsRec.Header().Get("Content-Type"), "text/javascript") {
		t.Fatalf("app.js failed: code=%d ct=%q", jsRec.Code, jsRec.Header().Get("Content-Type"))
	}
	if !strings.Contains(jsRec.Body.String(), "Authorization") {
		t.Fatal("expected app.js to support optional Authorization Bearer token header")
	}

	for _, missingPath := range []string{
		"/nonexistent-root-path",
		"/console/assets/nonexistent.js",
		"/console/assets/index.html",
		"/console/assets/%2e%2e/index.html",
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, missingPath, nil))
		if rec.Code != http.StatusNotFound {
			t.Fatalf("GET %s expected 404, got %d", missingPath, rec.Code)
		}
	}
}

func TestConsoleUnconfiguredServiceReturns503(t *testing.T) {
	srv := NewServer("127.0.0.1:0", "0.2.0-test")
	h := srv.Handler()

	for _, tc := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/console/api/flow/accounts", ""},
		{http.MethodPost, "/console/api/flow/accounts", `{"cookies":"SID=1"}`},
		{http.MethodPatch, "/console/api/flow/accounts/acc1", `{"alias":"x"}`},
		{http.MethodPost, "/console/api/flow/accounts/acc1/enable", ""},
		{http.MethodPost, "/console/api/flow/accounts/acc1/disable", ""},
		{http.MethodDelete, "/console/api/flow/accounts/acc1", ""},
		{http.MethodPost, "/console/api/flow/accounts/batch-import", `{"accounts":[{"cookies":"SID=1"}]}`},
		{http.MethodGet, "/console/api/flow/accounts/export", ""},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("%s %s expected 503, got %d", tc.method, tc.path, rec.Code)
		}
	}
}

func TestConsoleAccountLifecycleAndSecretHygiene(t *testing.T) {
	const (
		proxyPass1 = "proxySecretPassOne9911"
		proxyPass2 = "emptyUserSecretPass8822"
		cookieVal1 = "osidSecretValueAlpha7733"
		badCookie  = "INVALID_COOKIE_superSecretLeak4455"
	)
	aliceEmail := "Alice" + "@" + "Example.com"
	proxy1 := buildTestProxyURL("http", "proxyuser", proxyPass1, "127.0.0.1:7890")
	proxy2 := buildTestProxyURL("socks5", "", proxyPass2, "127.0.0.1:1080")

	svc := newFakeFlowConsoleService()
	srv := NewServer("127.0.0.1:0", "0.2.0-test", WithFlowConsoleService(svc))
	h := srv.Handler()

	badBody := fmt.Sprintf(`{"cookies":%q,"proxy_url":%q}`, badCookie, proxy1)
	badRec := httptest.NewRecorder()
	h.ServeHTTP(badRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(badBody)))
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on invalid cookie, got %d: %s", badRec.Code, badRec.Body.String())
	}
	for _, secret := range []string{badCookie, "superSecretLeak4455", proxyPass1} {
		if strings.Contains(badRec.Body.String(), secret) {
			t.Fatalf("error response leaked secret %q: %s", secret, badRec.Body.String())
		}
	}

	importBody := fmt.Sprintf(
		`{"cookies":"__Secure-OSID=%s; SID=sid123456; EMAIL=%s","alias":"Alice Pool","tier":"plus","credits":450,"proxy_url":%q,"image_concurrency":3,"video_concurrency":1,"priority":2}`,
		cookieVal1, aliceEmail, proxy1,
	)
	impRec := httptest.NewRecorder()
	h.ServeHTTP(impRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts", strings.NewReader(importBody)))
	if impRec.Code != http.StatusCreated {
		t.Fatalf("expected 201 Created, got %d: %s", impRec.Code, impRec.Body.String())
	}
	for _, secret := range []string{cookieVal1, proxyPass1} {
		if strings.Contains(impRec.Body.String(), secret) {
			t.Fatalf("import response leaked secret %q: %s", secret, impRec.Body.String())
		}
	}

	listRec := httptest.NewRecorder()
	h.ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts", nil))
	if listRec.Code != http.StatusOK {
		t.Fatalf("GET accounts expected 200, got %d", listRec.Code)
	}
	for _, secret := range []string{cookieVal1, proxyPass1} {
		if strings.Contains(listRec.Body.String(), secret) {
			t.Fatalf("list response leaked secret %q: %s", secret, listRec.Body.String())
		}
	}
	var listResp struct {
		Accounts []FlowAccountView `json:"accounts"`
		Total    int               `json:"total"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &listResp); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if listResp.Total != 1 || len(listResp.Accounts) != 1 {
		t.Fatalf("expected 1 account, got %+v", listResp)
	}
	got := listResp.Accounts[0]
	if got.Email != strings.ToLower(aliceEmail) || got.Tier != "Plus" || got.Status != FlowStatusActive || !got.Enabled {
		t.Fatalf("unexpected account view: %+v", got)
	}
	if !got.CreditsKnown || got.Credits == nil || *got.Credits != 450 {
		t.Fatalf("expected credits=450, got %+v", got)
	}
	if !strings.Contains(got.Proxy, "[REDACTED]") || strings.Contains(got.Proxy, proxyPass1) {
		t.Fatalf("expected redacted proxy, got %q", got.Proxy)
	}

	accountPath := "/console/api/flow/accounts/" + url.PathEscape(got.ID)
	editKeepProxy := `{"alias":"Alice Ultra","tier":"Ultra","image_concurrency":4,"video_concurrency":2,"priority":5}`
	editRec := httptest.NewRecorder()
	h.ServeHTTP(editRec, httptest.NewRequest(http.MethodPatch, accountPath, strings.NewReader(editKeepProxy)))
	if editRec.Code != http.StatusOK {
		t.Fatalf("PATCH keep proxy expected 200, got %d: %s", editRec.Code, editRec.Body.String())
	}
	if strings.Contains(editRec.Body.String(), proxyPass1) {
		t.Fatal("PATCH response leaked original proxy password")
	}

	editEmptyUserProxy := fmt.Sprintf(`{"proxy_url":%q}`, proxy2)
	editRec2 := httptest.NewRecorder()
	h.ServeHTTP(editRec2, httptest.NewRequest(http.MethodPatch, accountPath, strings.NewReader(editEmptyUserProxy)))
	if editRec2.Code != http.StatusOK {
		t.Fatalf("PATCH empty-user proxy expected 200, got %d: %s", editRec2.Code, editRec2.Body.String())
	}
	if strings.Contains(editRec2.Body.String(), proxyPass2) {
		t.Fatalf("PATCH response leaked empty-username proxy password: %s", editRec2.Body.String())
	}

	clearRec := httptest.NewRecorder()
	h.ServeHTTP(clearRec, httptest.NewRequest(http.MethodPatch, accountPath, strings.NewReader(`{"clear_proxy":true}`)))
	if clearRec.Code != http.StatusOK {
		t.Fatalf("PATCH clear_proxy expected 200, got %d", clearRec.Code)
	}

	disRec := httptest.NewRecorder()
	h.ServeHTTP(disRec, httptest.NewRequest(http.MethodPost, accountPath+"/disable", strings.NewReader(`{"reason":"quota maintenance"}`)))
	if disRec.Code != http.StatusOK {
		t.Fatalf("disable expected 200, got %d: %s", disRec.Code, disRec.Body.String())
	}
	var disPayload struct {
		Account FlowAccountView `json:"account"`
	}
	_ = json.Unmarshal(disRec.Body.Bytes(), &disPayload)
	if disPayload.Account.Enabled || disPayload.Account.Status != FlowStatusDisabled || disPayload.Account.DisabledReason != "quota maintenance" {
		t.Fatalf("expected disabled status with reason, got %+v", disPayload.Account)
	}

	enRec := httptest.NewRecorder()
	h.ServeHTTP(enRec, httptest.NewRequest(http.MethodPost, accountPath+"/enable", nil))
	if enRec.Code != http.StatusOK {
		t.Fatalf("enable expected 200, got %d: %s", enRec.Code, enRec.Body.String())
	}
	var enPayload struct {
		Account FlowAccountView `json:"account"`
	}
	_ = json.Unmarshal(enRec.Body.Bytes(), &enPayload)
	if !enPayload.Account.Enabled || enPayload.Account.Status != FlowStatusActive || enPayload.Account.DisabledReason != "" {
		t.Fatalf("expected active status after enable, got %+v", enPayload.Account)
	}

	delRec := httptest.NewRecorder()
	h.ServeHTTP(delRec, httptest.NewRequest(http.MethodDelete, accountPath, nil))
	if delRec.Code != http.StatusOK {
		t.Fatalf("DELETE expected 200, got %d: %s", delRec.Code, delRec.Body.String())
	}
	delAgain := httptest.NewRecorder()
	h.ServeHTTP(delAgain, httptest.NewRequest(http.MethodDelete, accountPath, nil))
	if delAgain.Code != http.StatusNotFound {
		t.Fatalf("second DELETE expected 404, got %d", delAgain.Code)
	}
}

func TestConsoleBatchImportExportRoundTripAndPartialFailure(t *testing.T) {
	const (
		proxySecret = "batchProxySecretPass3344"
		badSecret   = "INVALID_COOKIE_batchBadSecret5566"
	)
	emailOne := "one" + "@" + "example.com"
	emailBad := "badconc" + "@" + "example.com"
	emailTwo := "two" + "@" + "example.com"
	proxy := buildTestProxyURL("http", "pool", proxySecret, "127.0.0.1:7890")

	svc := newFakeFlowConsoleService()
	srv := NewServer("127.0.0.1:0", "0.2.0-test", WithFlowConsoleService(svc))
	h := srv.Handler()

	batchPayload := fmt.Sprintf(`{
		"accounts": [
			{
				"alias": "Batch One",
				"tier": "Ult",
				"proxy_url": %q,
				"image_concurrency": 2,
				"video_concurrency": 2,
				"cookies": "__Secure-OSID=osidBatchOne1111; SID=sidBatchOne1111; EMAIL=%s"
			},
			{
				"alias": "Bad Concurrency",
				"image_concurrency": -2,
				"cookies": "__Secure-OSID=osidBadConc2222; SID=sidBadConc2222; EMAIL=%s"
			},
			{
				"alias": "Bad Session",
				"proxy_url": %q,
				"cookies": %q
			},
			{
				"alias": "Batch Two",
				"tier": "Free",
				"cookies": [{"name":"__Secure-OSID","value":"EMAIL=%s"},{"name":"SID","value":"sidBatchTwo2222"}]
			}
		]
	}`, proxy, emailOne, emailBad, proxy, badSecret, emailTwo)

	batchRec := httptest.NewRecorder()
	h.ServeHTTP(batchRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/batch-import", strings.NewReader(batchPayload)))
	if batchRec.Code != http.StatusOK {
		t.Fatalf("batch-import expected 200, got %d: %s", batchRec.Code, batchRec.Body.String())
	}
	for _, secret := range []string{proxySecret, badSecret, "batchBadSecret5566", "osidBadConc2222"} {
		if strings.Contains(batchRec.Body.String(), secret) {
			t.Fatalf("batch-import report leaked secret %q: %s", secret, batchRec.Body.String())
		}
	}

	var report FlowBatchImportReport
	if err := json.Unmarshal(batchRec.Body.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal batch report: %v", err)
	}
	if report.Total != 4 || report.Succeeded != 2 || report.Failed != 2 || report.Created != 2 {
		t.Fatalf("unexpected batch report counts: %+v", report)
	}

	expRec := httptest.NewRecorder()
	h.ServeHTTP(expRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts/export", nil))
	if expRec.Code != http.StatusOK {
		t.Fatalf("export expected 200, got %d: %s", expRec.Code, expRec.Body.String())
	}
	if gotCC := expRec.Header().Get("Cache-Control"); gotCC != "no-store" {
		t.Fatalf("expected Cache-Control: no-store, got %q", gotCC)
	}
	if gotCD := expRec.Header().Get("Content-Disposition"); !strings.Contains(gotCD, "attachment") {
		t.Fatalf("expected attachment Content-Disposition, got %q", gotCD)
	}
	exportedBytes := expRec.Body.Bytes()

	redactedExpRec := httptest.NewRecorder()
	h.ServeHTTP(redactedExpRec, httptest.NewRequest(http.MethodGet, "/console/api/flow/accounts/export?include_credentials=false", nil))
	if redactedExpRec.Code != http.StatusOK {
		t.Fatalf("redacted export expected 200, got %d", redactedExpRec.Code)
	}
	if strings.Contains(redactedExpRec.Body.String(), proxySecret) || strings.Contains(redactedExpRec.Body.String(), "osidBatchOne1111") {
		t.Fatalf("include_credentials=false leaked credentials: %s", redactedExpRec.Body.String())
	}

	svc2 := newFakeFlowConsoleService()
	srv2 := NewServer("127.0.0.1:0", "0.2.0-test", WithFlowConsoleService(svc2))
	restoreRec := httptest.NewRecorder()
	srv2.Handler().ServeHTTP(restoreRec, httptest.NewRequest(http.MethodPost, "/console/api/flow/accounts/batch-import", strings.NewReader(string(exportedBytes))))
	if restoreRec.Code != http.StatusOK {
		t.Fatalf("restore batch-import expected 200, got %d: %s", restoreRec.Code, restoreRec.Body.String())
	}
	var restoreReport FlowBatchImportReport
	if err := json.Unmarshal(restoreRec.Body.Bytes(), &restoreReport); err != nil {
		t.Fatalf("unmarshal restore report: %v", err)
	}
	if restoreReport.Total != 2 || restoreReport.Succeeded != 2 || restoreReport.Failed != 0 {
		t.Fatalf("expected 2/2 accounts restored cleanly, got %+v", restoreReport)
	}
}

func TestConsoleReusesExistingAPITokenAuthWithoutSecondPassword(t *testing.T) {
	const token = "console_shared_bearer_token_990011"
	const wrong = "wrong_bearer_token_000000"
	authEmail := "auth" + "@" + "example.com"
	escapedAuthID := url.PathEscape(authEmail)
	accountRoute := "/console/api/flow/accounts/" + escapedAuthID

	openSrv := NewServer("127.0.0.1:3426", "0.2.0-test", WithFlowConsoleService(newFakeFlowConsoleService()))
	for _, path := range []string{"/console", "/console/assets/app.js", "/console/api/flow/accounts", "/console/api/flow/accounts/export"} {
		rec := httptest.NewRecorder()
		openSrv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("open loopback GET %s expected 200, got %d", path, rec.Code)
		}
	}

	guardedSrv := NewServer("0.0.0.0:3426", "0.2.0-test", WithFlowConsoleService(newFakeFlowConsoleService()), WithAPIToken(token))
	h := guardedSrv.Handler()

	createJSON := fmt.Sprintf(`{"cookies":"__Secure-OSID=osid1; SID=sid1; EMAIL=%s"}`, authEmail)
	batchJSON := fmt.Sprintf(`{"accounts":[{"cookies":"__Secure-OSID=osid1; SID=sid1; EMAIL=%s"}]}`, authEmail)

	routes := []struct {
		method string
		path   string
		body   string
		wantOK int
	}{
		{http.MethodGet, "/", "", http.StatusOK},
		{http.MethodGet, "/console", "", http.StatusOK},
		{http.MethodGet, "/console/", "", http.StatusOK},
		{http.MethodGet, "/console/assets/styles.css", "", http.StatusOK},
		{http.MethodGet, "/console/assets/app.js", "", http.StatusOK},
		{http.MethodGet, "/console/api/meta", "", http.StatusOK},
		{http.MethodGet, "/console/api/flow/accounts", "", http.StatusOK},
		{http.MethodPost, "/console/api/flow/accounts", createJSON, http.StatusCreated},
		{http.MethodPatch, accountRoute, `{"alias":"Guarded"}`, http.StatusOK},
		{http.MethodPost, accountRoute + "/disable", `{}`, http.StatusOK},
		{http.MethodPost, accountRoute + "/enable", `{}`, http.StatusOK},
		{http.MethodPost, "/console/api/flow/accounts/batch-import", batchJSON, http.StatusOK},
		{http.MethodGet, "/console/api/flow/accounts/export", "", http.StatusOK},
		{http.MethodDelete, accountRoute, "", http.StatusOK},
	}

	for _, tc := range routes {
		noAuthRec := httptest.NewRecorder()
		h.ServeHTTP(noAuthRec, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body)))
		assertUnauthorizedNoLeak(t, noAuthRec, token)

		badAuthReq := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		badAuthReq.Header.Set("Authorization", "Bearer "+wrong)
		badAuthRec := httptest.NewRecorder()
		h.ServeHTTP(badAuthRec, badAuthReq)
		assertUnauthorizedNoLeak(t, badAuthRec, token, wrong)

		okReq := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		okReq.Header.Set("Authorization", "Bearer "+token)
		okRec := httptest.NewRecorder()
		h.ServeHTTP(okRec, okReq)
		if okRec.Code != tc.wantOK {
			t.Fatalf("%s %s with valid Bearer token expected %d, got %d: %s", tc.method, tc.path, tc.wantOK, okRec.Code, okRec.Body.String())
		}
		if strings.Contains(okRec.Body.String(), token) {
			t.Fatalf("%s %s response leaked raw api_token", tc.method, tc.path)
		}
	}
}
