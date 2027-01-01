package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	testLoopbackHost     = "127.0.0.1:41234"
	testAuthLoopbackHost = "127.0.0.1:41235"
)

func buildTestCallbackURL(host string, vals url.Values) string {
	u := url.URL{
		Scheme:   "http",
		Host:     host,
		Path:     "/oauth/callback",
		RawQuery: vals.Encode(),
	}
	return u.String()
}

type fakeKlingConsoleService struct {
	accounts  map[string]KlingConsoleAccount
	busyID    string
	oauth     map[string]KlingOAuthStatusResult
	lastCB    string
	refreshes int
}

func newFakeKlingConsoleService() *fakeKlingConsoleService {
	return &fakeKlingConsoleService{
		accounts: map[string]KlingConsoleAccount{
			"kling-cn-1": {
				ID:               "kling-cn-1",
				Alias:            "CN Primary",
				Region:           "cn",
				Enabled:          true,
				AuthStatus:       "authorized",
				AuthScope:        "generation",
				CanGenerate:      true,
				BindingID:        "bind-1",
				Priority:         10,
				MaxConcurrency:   2,
				ImageConcurrency: 1,
				VideoConcurrency: 1,
				Source:           "console",
			},
		},
		oauth: make(map[string]KlingOAuthStatusResult),
	}
}

func (f *fakeKlingConsoleService) ListKlingAccounts(_ context.Context) ([]KlingConsoleAccount, error) {
	out := make([]KlingConsoleAccount, 0, len(f.accounts))
	for _, a := range f.accounts {
		out = append(out, a)
	}
	return out, nil
}

func (f *fakeKlingConsoleService) UpsertKlingAccount(_ context.Context, in KlingAccountUpsertInput) (KlingConsoleAccount, error) {
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	pwf := false
	if in.PreferWatermarkFree != nil {
		pwf = *in.PreferWatermarkFree
	}
	acc := KlingConsoleAccount{
		ID:                  in.ID,
		Alias:               in.Alias,
		Region:              in.Region,
		Enabled:             enabled,
		PreferWatermarkFree: pwf,
		Priority:            in.Priority,
		MaxConcurrency:      in.MaxConcurrency,
		ImageConcurrency:    in.ImageConcurrency,
		VideoConcurrency:    in.VideoConcurrency,
		AuthStatus:          "unbound",
		AuthScope:           "unbound",
		Source:              "console",
	}
	f.accounts[in.ID] = acc
	return acc, nil
}

func (f *fakeKlingConsoleService) UpdateKlingAccount(_ context.Context, id string, patch KlingAccountPatchInput) (KlingConsoleAccount, error) {
	acc, ok := f.accounts[id]
	if !ok {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	if patch.Region != nil && id == f.busyID {
		return KlingConsoleAccount{}, ErrKlingAccountBusy
	}
	if patch.Alias != nil {
		acc.Alias = *patch.Alias
	}
	if patch.Region != nil {
		acc.Region = *patch.Region
	}
	if patch.Enabled != nil {
		acc.Enabled = *patch.Enabled
	}
	if patch.Priority != nil {
		acc.Priority = *patch.Priority
	}
	if patch.MaxConcurrency != nil {
		acc.MaxConcurrency = *patch.MaxConcurrency
	}
	f.accounts[id] = acc
	return acc, nil
}

func (f *fakeKlingConsoleService) SetKlingAccountEnabled(_ context.Context, id string, enabled bool) (KlingConsoleAccount, error) {
	acc, ok := f.accounts[id]
	if !ok {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	acc.Enabled = enabled
	f.accounts[id] = acc
	return acc, nil
}

func (f *fakeKlingConsoleService) DeleteKlingAccount(_ context.Context, id string) error {
	if _, ok := f.accounts[id]; !ok {
		return ErrKlingAccountNotFound
	}
	if id == f.busyID {
		return ErrKlingAccountBusy
	}
	delete(f.accounts, id)
	return nil
}

func (f *fakeKlingConsoleService) RefreshKlingAccount(_ context.Context, id string) (KlingConsoleAccount, error) {
	acc, ok := f.accounts[id]
	if !ok {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	f.refreshes++
	credits := 42.5
	acc.AvailableCredits = &credits
	acc.MembershipType = "pro"
	acc.ModelsSummary = &KlingModelsSummary{ModelCount: 5, GenerationToolsCount: 4, SupportsFinal: true}
	f.accounts[id] = acc
	return acc, nil
}

func (f *fakeKlingConsoleService) StartKlingOAuth(_ context.Context, id string, allowGeneration bool) (KlingOAuthStartResult, error) {
	acc, ok := f.accounts[id]
	if !ok {
		return KlingOAuthStartResult{}, ErrKlingAccountNotFound
	}
	exp := time.Now().Add(5 * time.Minute).UTC()
	f.oauth[id] = KlingOAuthStatusResult{
		SessionID:       "koauth_test",
		AccountID:       id,
		Status:          "waiting",
		Stage:           "waiting",
		AllowGeneration: allowGeneration,
		ExpiresAt:       &exp,
	}
	authURL := (&url.URL{
		Scheme:   "http",
		Host:     testAuthLoopbackHost,
		Path:     "/authorize",
		RawQuery: url.Values{"state": {"xyz"}}.Encode(),
	}).String()
	cbOrigin := (&url.URL{Scheme: "http", Host: testLoopbackHost}).String()
	return KlingOAuthStartResult{
		SessionID:       "koauth_test",
		AccountID:       id,
		Region:          acc.Region,
		AllowGeneration: allowGeneration,
		AuthorizeURL:    authURL,
		CallbackOrigin:  cbOrigin,
		ExpiresAt:       exp,
		Stage:           "waiting",
	}, nil
}

func (f *fakeKlingConsoleService) GetKlingOAuthStatus(_ context.Context, id string) (KlingOAuthStatusResult, error) {
	if _, ok := f.accounts[id]; !ok {
		return KlingOAuthStatusResult{}, ErrKlingAccountNotFound
	}
	if st, ok := f.oauth[id]; ok {
		return st, nil
	}
	return KlingOAuthStatusResult{AccountID: id, Status: "idle", Stage: "idle"}, nil
}

func (f *fakeKlingConsoleService) SubmitKlingOAuthCallback(_ context.Context, id string, callbackURL string) (KlingOAuthStatusResult, error) {
	f.lastCB = callbackURL
	if strings.Contains(callbackURL, "bad=1") {
		return KlingOAuthStatusResult{}, fmt.Errorf("%w: invalid callback %s", ErrInvalidRequest, callbackURL)
	}
	acc := f.accounts[id]
	st := KlingOAuthStatusResult{
		SessionID: "koauth_test",
		AccountID: id,
		Status:    "verified",
		Stage:     "verified",
		Account:   &acc,
	}
	f.oauth[id] = st
	return st, nil
}

func (f *fakeKlingConsoleService) CancelKlingOAuth(_ context.Context, id string) (KlingOAuthStatusResult, error) {
	st := KlingOAuthStatusResult{SessionID: "koauth_test", AccountID: id, Status: "canceled", Stage: "canceled"}
	f.oauth[id] = st
	return st, nil
}

type fakeKlingTestPageService struct {
	jobs map[string]KlingTestJobView
}

func newFakeKlingTestPageService() *fakeKlingTestPageService {
	return &fakeKlingTestPageService{jobs: make(map[string]KlingTestJobView)}
}

func (f *fakeKlingTestPageService) ListKlingTestModels(_ context.Context, accountID string) KlingTestModelsCatalog {
	return KlingTestModelsCatalog{
		AccountID:          accountID,
		Authorized:         true,
		SupportsFinalVideo: true,
		ImageModels:        []string{"kling-image-v2"},
		VideoModels:        []string{"kling-video-v4_5_preview"},
		AudioModels:        []string{"kling-audio-v1"},
		ImageAspectRatios:  []string{"1:1"},
		VideoAspectRatios:  []string{"16:9"},
		ImageResolutions:   []string{"1k"},
		VideoResolutions:   []string{"720p", "1080p"},
		VideoDurationsSec:  []int{5, 10},
		AudioModes:         []string{"fast", "pro"},
	}
}

func (f *fakeKlingTestPageService) StartKlingTestGeneration(_ context.Context, in KlingTestGenerateInput) (KlingTestJobView, error) {
	id := "ktest_" + string(in.Kind)
	amt := 1.5
	job := KlingTestJobView{
		JobID:            id,
		AccountID:        in.AccountID,
		Region:           "cn",
		Kind:             in.Kind,
		Model:            in.Model,
		Prompt:           in.Prompt,
		AudioMode:        in.AudioMode,
		Status:           "succeeded",
		Progress:         100,
		CanFinalizeDraft: in.Kind == domain.MediaVideo && in.Model == "kling-video-v4_5_preview",
		Accounting:       &domain.CreditAccounting{Status: domain.CreditOfficial, Amount: &amt, Source: "receipt_credits_consumed"},
		CreatedAt:        time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
	}
	f.jobs[id] = job
	return job, nil
}

func (f *fakeKlingTestPageService) FinalizeKlingTestJob(_ context.Context, jobID string, confirm bool) (KlingTestJobView, error) {
	if !confirm {
		return KlingTestJobView{}, fmt.Errorf("%w: confirm required", ErrInvalidRequest)
	}
	draft, ok := f.jobs[jobID]
	if !ok {
		return KlingTestJobView{}, ErrKlingTestJobNotFound
	}
	final := KlingTestJobView{
		JobID:      "kfinal_1",
		AccountID:  draft.AccountID,
		Kind:       domain.MediaVideo,
		Model:      draft.Model,
		Status:     "queued",
		DraftJobID: jobID,
		CreatedAt:  time.Now().UTC(),
		UpdatedAt:  time.Now().UTC(),
	}
	f.jobs[final.JobID] = final
	return final, nil
}

func (f *fakeKlingTestPageService) GetKlingTestJob(_ context.Context, jobID string) (KlingTestJobView, error) {
	j, ok := f.jobs[jobID]
	if !ok {
		return KlingTestJobView{}, ErrKlingTestJobNotFound
	}
	return j, nil
}

func (f *fakeKlingTestPageService) ListKlingTestJobs(_ context.Context) ([]KlingTestJobView, error) {
	out := make([]KlingTestJobView, 0, len(f.jobs))
	for _, j := range f.jobs {
		out = append(out, j)
	}
	return out, nil
}

type fakeUnifiedLogsService struct {
	entries []FlowRequestLogView
}

func (f *fakeUnifiedLogsService) ListRequestLogs(_ context.Context, filter FlowRequestLogFilter) ([]FlowRequestLogView, int, error) {
	filter.Provider = "flow"
	return f.ListUnifiedRequestLogs(context.Background(), filter)
}

func (f *fakeUnifiedLogsService) ListUnifiedRequestLogs(_ context.Context, filter FlowRequestLogFilter) ([]FlowRequestLogView, int, error) {
	out := make([]FlowRequestLogView, 0)
	for _, e := range f.entries {
		if filter.Provider != "" && filter.Provider != "all" && e.Provider != filter.Provider {
			continue
		}
		if filter.Account != "" && e.Account != filter.Account {
			continue
		}
		if filter.Model != "" && e.Model != filter.Model {
			continue
		}
		if filter.Status != "" && e.Status != filter.Status {
			continue
		}
		out = append(out, e)
	}
	if filter.Limit > 0 && len(out) > filter.Limit {
		out = out[:filter.Limit]
	}
	return out, len(out), nil
}

func doConsoleReq(t *testing.T, h http.Handler, method, target, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		r = bytes.NewReader(b)
	}
	req := httptest.NewRequest(method, target, r)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

func TestConsoleKlingAccountsAndOAuthAPIs(t *testing.T) {
	svc := newFakeKlingConsoleService()
	srv := NewServer("127.0.0.1:0", "test-ver",
		WithAPIToken("secret-tok"),
		WithKlingConsoleService(svc),
	)
	h := srv.Handler()

	// Auth enforced
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/kling/accounts", "", nil); rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", rr.Code)
	}

	// List accounts + security headers
	rr := doConsoleReq(t, h, http.MethodGet, "/console/api/kling/accounts", "secret-tok", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("GET accounts failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr.Header().Get("Cache-Control") != "no-store" || rr.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("missing console security headers: %v", rr.Header())
	}

	// Create/upsert account
	rr = doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts", "secret-tok", map[string]any{
		"id":              "kling-global-1",
		"alias":           "Global One",
		"region":          "global",
		"max_concurrency": 3,
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("POST account failed: %d %s", rr.Code, rr.Body.String())
	}

	// Patch + Enable/Disable + Refresh
	if rr := doConsoleReq(t, h, http.MethodPatch, "/console/api/kling/accounts/kling-global-1", "secret-tok", map[string]any{"alias": "Global Updated"}); rr.Code != http.StatusOK {
		t.Fatalf("PATCH account failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-global-1/disable", "secret-tok", nil); rr.Code != http.StatusOK {
		t.Fatalf("POST disable failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-global-1/enable", "secret-tok", nil); rr.Code != http.StatusOK {
		t.Fatalf("POST enable failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-global-1/refresh", "secret-tok", nil); rr.Code != http.StatusOK || svc.refreshes != 1 {
		t.Fatalf("POST refresh failed: %d refreshes=%d body=%s", rr.Code, svc.refreshes, rr.Body.String())
	}

	// Busy account delete & region patch return 409 Conflict
	svc.busyID = "kling-cn-1"
	if rr := doConsoleReq(t, h, http.MethodDelete, "/console/api/kling/accounts/kling-cn-1", "secret-tok", nil); rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 deleting busy account, got %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodPatch, "/console/api/kling/accounts/kling-cn-1", "secret-tok", map[string]any{"region": "global"}); rr.Code != http.StatusConflict {
		t.Fatalf("expected 409 changing region on busy account, got %d %s", rr.Code, rr.Body.String())
	}

	// Delete idle account
	if rr := doConsoleReq(t, h, http.MethodDelete, "/console/api/kling/accounts/kling-global-1", "secret-tok", nil); rr.Code != http.StatusOK {
		t.Fatalf("DELETE idle account failed: %d %s", rr.Code, rr.Body.String())
	}

	// OAuth start -> status -> bad callback (scrubbed!) -> good callback -> cancel
	rr = doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-cn-1/oauth/start", "secret-tok", map[string]any{"allow_generation": true})
	if rr.Code != http.StatusOK {
		t.Fatalf("oauth start failed: %d %s", rr.Code, rr.Body.String())
	}
	secretCode := "super_secret_one_time_code_987654"
	secretState := "super_secret_state_123456"
	rawBadCB := buildTestCallbackURL(testLoopbackHost, url.Values{"bad": {"1"}, "code": {secretCode}, "state": {secretState}})
	rr = doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-cn-1/oauth/callback", "secret-tok", map[string]any{"callback_url": rawBadCB})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid callback, got %d", rr.Code)
	}
	if strings.Contains(rr.Body.String(), secretCode) || strings.Contains(rr.Body.String(), secretState) || strings.Contains(rr.Body.String(), rawBadCB) {
		t.Fatalf("OAuth callback error leaked secrets: %s", rr.Body.String())
	}
	goodCB := buildTestCallbackURL(testLoopbackHost, url.Values{"code": {"ok"}, "state": {"xyz"}})
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-cn-1/oauth/callback", "secret-tok", map[string]any{"callback_url": goodCB}); rr.Code != http.StatusOK {
		t.Fatalf("oauth callback failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/kling/accounts/kling-cn-1/oauth/status", "secret-tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"verified"`) {
		t.Fatalf("oauth status failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/accounts/kling-cn-1/oauth/cancel", "secret-tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"canceled"`) {
		t.Fatalf("oauth cancel failed: %d %s", rr.Code, rr.Body.String())
	}
}

func TestConsoleKlingTestPageAndUnifiedLogsAndAssets(t *testing.T) {
	tp := newFakeKlingTestPageService()
	logs := &fakeUnifiedLogsService{
		entries: []FlowRequestLogView{
			{ID: 1, Provider: "flow", Account: "flow-1", Model: "imagen-3", Status: "succeeded", Kind: "image", Source: "api", CreatedAt: time.Now().UTC()},
			{ID: 2, Provider: "kling", Region: "cn", Account: "kling-cn-1", Model: "kling-video-v4_5_preview", Status: "succeeded", Kind: "video", Source: "test_page", CreatedAt: time.Now().UTC()},
		},
	}
	srv := NewServer("127.0.0.1:0", "test-ver",
		WithAPIToken("tok"),
		WithKlingTestPageService(tp),
		WithFlowRequestLogService(logs),
		WithUnifiedRequestLogService(logs),
	)
	h := srv.Handler()

	// Meta & embedded assets
	rr := doConsoleReq(t, h, http.MethodGet, "/console/api/meta", "tok", nil)
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"kling"`) {
		t.Fatalf("GET meta missing kling provider/section: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console", "tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "Local Gateway · Multi-Provider") || !strings.Contains(rr.Body.String(), "kling.js") {
		t.Fatalf("GET /console missing multi-provider content: %d", rr.Code)
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/assets/kling.js", "tok", nil); rr.Code != http.StatusOK {
		t.Fatalf("GET kling.js failed: %d", rr.Code)
	}

	// Test models & generate (video + audio) + finalize
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/kling/test-models?account_id=kling-cn-1", "tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"supports_final_video":true`) {
		t.Fatalf("GET test-models failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doConsoleReq(t, h, http.MethodPost, "/console/api/kling/test-generate", "tok", map[string]any{
		"account_id": "kling-cn-1",
		"kind":       "video",
		"model":      "kling-video-v4_5_preview",
		"prompt":     "ocean waves",
	})
	if rr.Code != http.StatusAccepted || !strings.Contains(rr.Body.String(), `"can_finalize_draft":true`) {
		t.Fatalf("POST video test-generate failed: %d %s", rr.Code, rr.Body.String())
	}
	rr = doConsoleReq(t, h, http.MethodPost, "/console/api/kling/test-generate", "tok", map[string]any{
		"account_id": "kling-cn-1",
		"kind":       "audio",
		"model":      "kling-audio-v1",
		"prompt":     "gentle rain",
		"audio_mode": "pro",
	})
	if rr.Code != http.StatusAccepted || !strings.Contains(rr.Body.String(), `"audio_mode":"pro"`) {
		t.Fatalf("POST audio test-generate failed: %d %s", rr.Code, rr.Body.String())
	}

	// Finalize requires confirm: true
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/test-jobs/ktest_video/finalize", "tok", map[string]any{"confirm": false}); rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 when confirm=false, got %d", rr.Code)
	}
	if rr := doConsoleReq(t, h, http.MethodPost, "/console/api/kling/test-jobs/ktest_video/finalize", "tok", map[string]any{"confirm": true}); rr.Code != http.StatusAccepted || !strings.Contains(rr.Body.String(), `"kfinal_1"`) {
		t.Fatalf("finalize failed: %d %s", rr.Code, rr.Body.String())
	}

	// Unified request logs filtering + legacy flow endpoint
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/request-logs?provider=all", "tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"total":2`) {
		t.Fatalf("GET unified logs all failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/request-logs?provider=kling", "tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"total":1`) || strings.Contains(rr.Body.String(), `"flow-1"`) {
		t.Fatalf("GET unified logs kling failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/flow/request-logs", "tok", nil); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"flow-1"`) || strings.Contains(rr.Body.String(), `"kling-cn-1"`) {
		t.Fatalf("GET legacy flow logs failed: %d %s", rr.Code, rr.Body.String())
	}
	if rr := doConsoleReq(t, h, http.MethodGet, "/console/api/request-logs?provider=invalid", "tok", nil); rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid provider filter, got %d", rr.Code)
	}
}
