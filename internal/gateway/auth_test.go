package gateway

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func newAuthTestServer(token string) (*Server, *fakeJobService) {
	svc := newFakeJobService()
	mcpHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"jsonrpc": "2.0",
			"id":      1,
			"result":  map[string]any{"ok": true},
		})
	})

	srv := NewServer(
		"127.0.0.1:3426",
		"0.1.0-test",
		WithJobService(svc),
		WithAssetStore(staging.NewMemoryAssetStore()),
		WithMCPHandler(mcpHandler),
		WithAPIToken(token),
	)
	return srv, svc
}

func assertUnauthorizedNoLeak(t *testing.T, rec *httptest.ResponseRecorder, secrets ...string) {
	t.Helper()
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 Unauthorized, got %d body=%s", rec.Code, rec.Body.String())
	}
	if gotWWW := rec.Header().Get("WWW-Authenticate"); gotWWW != "Bearer" {
		t.Fatalf("expected WWW-Authenticate: Bearer, got %q", gotWWW)
	}
	bodyText := rec.Body.String()
	for _, secret := range secrets {
		if secret != "" && strings.Contains(bodyText, secret) {
			t.Fatalf("401 response leaked raw token material")
		}
	}
	var errResp apiErrorResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("expected valid JSON error body, got err=%v raw=%q", err, bodyText)
	}
	if errResp.Error != "unauthorized" || errResp.Message == "" {
		t.Fatalf("unexpected error payload: %+v", errResp)
	}
}

func TestGatewayBearerAuthProtectsAllRoutesExceptGetHealthz(t *testing.T) {
	const configuredToken = "difflo_server_secret_tok_a1b2c3d4e5"
	const wrongTokenShort = "wrong_short_tok_123"
	const wrongTokenSameLen = "difflo_server_secret_tok_XXXXXXXXXX"

	srv, svc := newAuthTestServer(configuredToken)
	if !srv.HasAPIToken() {
		t.Fatal("expected HasAPIToken() == true")
	}
	created, err := svc.SubmitJob(t.Context(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Model:  "auto",
		Prompt: "auth test job",
	})
	if err != nil {
		t.Fatalf("seed job: %v", err)
	}

	handler := srv.Handler()

	t.Run("healthz_get_is_exempt_without_token", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("expected GET /healthz 200 OK without token, got %d body=%s", rec.Code, rec.Body.String())
		}
		if strings.Contains(rec.Body.String(), configuredToken) {
			t.Fatal("GET /healthz leaked configured api_token")
		}
	})

	t.Run("non_get_healthz_still_requires_auth", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/healthz", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assertUnauthorizedNoLeak(t, rec, configuredToken)
	})

	protectedRoutes := []struct {
		name       string
		method     string
		path       string
		body       string
		wantOKCode int
	}{
		{
			name:       "get_job",
			method:     http.MethodGet,
			path:       "/v1/media/jobs/" + created.JobID,
			wantOKCode: http.StatusOK,
		},
		{
			name:       "create_job",
			method:     http.MethodPost,
			path:       "/v1/media/jobs",
			body:       `{"kind":"image","model":"auto","prompt":"protected create"}`,
			wantOKCode: http.StatusAccepted,
		},
		{
			name:       "mcp_post",
			method:     http.MethodPost,
			path:       "/mcp",
			body:       `{"jsonrpc":"2.0","id":1,"method":"ping"}`,
			wantOKCode: http.StatusOK,
		},
		{
			name:       "assets_get",
			method:     http.MethodGet,
			path:       "/v1/media/assets/ast_" + strings.Repeat("0", 24),
			wantOKCode: http.StatusNotFound,
		},
		{
			name:       "quote_post",
			method:     http.MethodPost,
			path:       "/v1/media/quote",
			body:       `{"kind":"image","model":"auto","prompt":"quote"}`,
			wantOKCode: http.StatusServiceUnavailable,
		},
	}

	for _, tc := range protectedRoutes {
		t.Run(tc.name+"_missing_token_returns_401", func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			assertUnauthorizedNoLeak(t, rec, configuredToken)
		})

		for _, badHeader := range []string{
			"Bearer " + wrongTokenShort,
			"Bearer " + wrongTokenSameLen,
			"Bearer ",
			"Basic " + configuredToken,
			"Token " + configuredToken,
			configuredToken,
		} {
			t.Run(tc.name+"_invalid_header_returns_401_without_leak", func(t *testing.T) {
				req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", badHeader)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				assertUnauthorizedNoLeak(t, rec, configuredToken, wrongTokenShort, wrongTokenSameLen)
			})
		}

		t.Run(tc.name+"_duplicate_authorization_headers_rejected", func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			req.Header.Add("Authorization", "Bearer "+configuredToken)
			req.Header.Add("Authorization", "Bearer "+wrongTokenShort)
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)
			assertUnauthorizedNoLeak(t, rec, configuredToken, wrongTokenShort)
		})

		for _, validScheme := range []string{"Bearer", "bearer"} {
			t.Run(tc.name+"_valid_bearer_token_succeeds_"+validScheme, func(t *testing.T) {
				req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Authorization", validScheme+" "+configuredToken)
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, req)
				if rec.Code != tc.wantOKCode {
					t.Fatalf("expected status %d with valid token, got %d body=%s", tc.wantOKCode, rec.Code, rec.Body.String())
				}
				if strings.Contains(rec.Body.String(), configuredToken) {
					t.Fatal("authorized response leaked raw api_token")
				}
			})
		}
	}
}

func TestGatewayEmptyAPITokenDisablesAuthAndConcurrentRequestsAreRaceFree(t *testing.T) {
	openSrv, svc := newAuthTestServer("   ")
	if openSrv.HasAPIToken() {
		t.Fatal("expected whitespace-only token to keep auth disabled")
	}
	seeded, err := svc.SubmitJob(t.Context(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Model:  "auto",
		Prompt: "open server check",
	})
	if err != nil {
		t.Fatalf("seed job: %v", err)
	}

	rec := httptest.NewRecorder()
	openSrv.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+seeded.JobID, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 OK when api_token is empty, got %d", rec.Code)
	}

	const token = "concurrent_gateway_bearer_secret_778899"
	guardedSrv, guardedSvc := newAuthTestServer(token)
	guardedJob, err := guardedSvc.SubmitJob(t.Context(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Model:  "auto",
		Prompt: "concurrent auth check",
	})
	if err != nil {
		t.Fatalf("seed guarded job: %v", err)
	}
	h := guardedSrv.Handler()

	var wg sync.WaitGroup
	for i := 0; i < 24; i++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				switch (worker + j) % 4 {
				case 0:
					r := httptest.NewRequest(http.MethodGet, "/healthz", nil)
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					if w.Code != http.StatusOK {
						t.Errorf("healthz status = %d", w.Code)
					}
				case 1:
					r := httptest.NewRequest(http.MethodGet, "/v1/media/jobs/"+guardedJob.JobID, nil)
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					if w.Code != http.StatusUnauthorized {
						t.Errorf("unauthenticated job get status = %d", w.Code)
					}
				case 2:
					r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
					r.Header.Set("Authorization", "Bearer wrong_concurrent_token")
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					if w.Code != http.StatusUnauthorized || strings.Contains(w.Body.String(), "wrong_concurrent_token") || strings.Contains(w.Body.String(), token) {
						t.Errorf("wrong token mcp status = %d", w.Code)
					}
				default:
					r := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader(`{"jsonrpc":"2.0","id":1,"method":"ping"}`))
					r.Header.Set("Authorization", "Bearer "+token)
					w := httptest.NewRecorder()
					h.ServeHTTP(w, r)
					if w.Code != http.StatusOK {
						t.Errorf("valid token mcp status = %d", w.Code)
					}
				}
			}
		}(i)
	}
	wg.Wait()
}
