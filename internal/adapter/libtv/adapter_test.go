package libtv

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type memListener struct {
	addr   net.Addr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

type memAddr string

func (a memAddr) Network() string { return "mem" }
func (a memAddr) String() string  { return string(a) }

func newMemListener() *memListener {
	return &memListener{
		addr:   memAddr("mem-pipe:0"),
		conns:  make(chan net.Conn, 32),
		closed: make(chan struct{}),
	}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case c := <-l.conns:
		return c, nil
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *memListener) Addr() net.Addr { return l.addr }

func (l *memListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

func newTestHTTPServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	ln := newMemListener()
	srv := &httptest.Server{
		Listener: ln,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	t.Cleanup(srv.Close)

	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}
	return srv, client
}

func newTestVault(t *testing.T) vault.Vault {
	t.Helper()
	key := bytes.Repeat([]byte{0x42}, vault.AES256KeySize)
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	return v
}

func testURL(scheme, host, path string) string {
	return (&url.URL{Scheme: scheme, Host: host, Path: path}).String()
}

func TestOAuthDiscoveryPKCEDCRAndAutoRefresh(t *testing.T) {
	var refreshCalls atomic.Int32
	secretAccess1 := "tok_access_initial_secret_12345"
	secretAccess2 := "tok_access_refreshed_secret_67890"
	secretRefresh1 := "tok_refresh_secret_abcdef"
	secretClient := "client_secret_xyz999"

	var srvURL string
	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(AuthServerMetadata{
			Issuer:                        srvURL,
			AuthorizationEndpoint:         srvURL + "/oauth/authorize",
			TokenEndpoint:                 srvURL + "/oauth/token",
			RegistrationEndpoint:          srvURL + "/oauth/register",
			CodeChallengeMethodsSupported: []string{"S256"},
		})
	})
	mux.HandleFunc("/oauth/register", func(w http.ResponseWriter, r *http.Request) {
		var req DCRRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"client_id":     "dyn-client-1",
			"client_secret": secretClient,
			"client_name":   req.ClientName,
			"redirect_uris": req.RedirectURIs,
		})
	})
	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		bodyBytes, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(bodyBytes))
		switch vals.Get("grant_type") {
		case "authorization_code":
			if vals.Get("code_verifier") == "" {
				http.Error(w, `{"error":"invalid_request"}`, http.StatusBadRequest)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  secretAccess1,
				"refresh_token": secretRefresh1,
				"token_type":    "Bearer",
				"expires_in":    10,
			})
		case "refresh_token":
			refreshCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  secretAccess2,
				"refresh_token": "tok_refresh_rotated_222",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		default:
			http.Error(w, `{"error":"unsupported_grant_type"}`, http.StatusBadRequest)
		}
	})

	srv, httpClient := newTestHTTPServer(t, mux)
	srvURL = srv.URL
	redirectURI := srv.URL + "/callback"

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	v := newTestVault(t)
	oauth := NewOAuthClient(v, httpClient, clock)

	meta, err := oauth.DiscoverMetadata(context.Background(), srv.URL)
	if err != nil {
		t.Fatalf("DiscoverMetadata: %v", err)
	}
	if meta.TokenEndpoint != srv.URL+"/oauth/token" {
		t.Fatalf("unexpected token endpoint: %s", meta.TokenEndpoint)
	}

	dcr, err := oauth.RegisterClient(context.Background(), meta.RegistrationEndpoint, DCRRequest{
		ClientName:   "difflo-test",
		RedirectURIs: []string{redirectURI},
	})
	if err != nil {
		t.Fatalf("RegisterClient: %v", err)
	}
	if dcr.ClientID != "dyn-client-1" {
		t.Fatalf("unexpected client_id: %s", dcr.ClientID)
	}

	pkce, err := GeneratePKCEPair()
	if err != nil {
		t.Fatalf("GeneratePKCEPair: %v", err)
	}
	sum := sha256.Sum256([]byte(pkce.Verifier.Expose()))
	expectedChallenge := base64.RawURLEncoding.EncodeToString(sum[:])
	if pkce.Challenge != expectedChallenge || pkce.Method != "S256" {
		t.Fatalf("PKCE S256 mismatch")
	}

	authURL, err := BuildAuthorizeURL(meta, dcr.ClientID, redirectURI, "state-1", "", pkce)
	if err != nil {
		t.Fatalf("BuildAuthorizeURL: %v", err)
	}
	parsedAuth, _ := url.Parse(authURL)
	if parsedAuth.Query().Get("code_challenge_method") != "S256" || parsedAuth.Query().Get("scope") != DefaultScopes {
		t.Fatalf("unexpected authorize url query: %s", authURL)
	}

	bundle, err := oauth.ExchangeCode(context.Background(), meta.TokenEndpoint, dcr.ClientID, dcr.ClientSecret, "auth-code-1", redirectURI, pkce.Verifier)
	if err != nil {
		t.Fatalf("ExchangeCode: %v", err)
	}
	if err := oauth.SaveTokenBundle("acc-1", bundle); err != nil {
		t.Fatalf("SaveTokenBundle: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tok, err := oauth.ValidAccessToken(context.Background(), "acc-1")
			if err != nil {
				t.Errorf("ValidAccessToken: %v", err)
				return
			}
			if tok.Expose() != secretAccess2 {
				t.Errorf("expected refreshed token, got %q", tok.Expose())
			}
		}()
	}
	wg.Wait()

	if got := refreshCalls.Load(); got != 1 {
		t.Fatalf("expected exactly 1 serialized refresh call, got %d", got)
	}

	if strings.Contains(fmt.Sprint(bundle), secretAccess1) || strings.Contains(fmt.Sprint(pkce), pkce.Verifier.Expose()) {
		t.Fatalf("SecretString leaked via fmt.Sprint")
	}
	rawBundleJSON, _ := json.Marshal(bundle)
	if strings.Contains(string(rawBundleJSON), secretAccess1) || strings.Contains(string(rawBundleJSON), secretRefresh1) {
		t.Fatalf("SecretString leaked via json.Marshal: %s", string(rawBundleJSON))
	}
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	logger.Info("bundle", "access", bundle.AccessToken, "dcr_secret", dcr.ClientSecret)
	if strings.Contains(logBuf.String(), secretAccess1) || strings.Contains(logBuf.String(), secretClient) {
		t.Fatalf("SecretString leaked via slog: %s", logBuf.String())
	}
}

func TestMCPClientJSONSSEAndToolWhitelist(t *testing.T) {
	var seenProto string
	var callCount atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		seenProto = r.Header.Get("MCP-Protocol-Version")
		var req struct {
			ID     int64 `json:"id"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		n := callCount.Add(1)

		if n%2 == 1 {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      req.ID,
				"result": map[string]any{
					"content": []map[string]any{
						{"type": "text", "text": `{"status":"ready","executionAdmission":{"canvasRun":true}}`},
					},
				},
			})
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprintf(w, ": heartbeat\n\n")
		_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"structuredContent\":{\"status\":\"SUCCEEDED\",\"progress\":100}}}\n\n", req.ID)
	})

	srv, httpClient := newTestHTTPServer(t, mux)
	client := NewMCPClient(srv.URL+"/mcp", httpClient)
	tok := vault.NewSecretString("tok_test_mcp_secret")

	if _, err := client.CallTool(context.Background(), "acc-1", tok, "rm_rf_everything", nil); !errors.Is(err, ErrToolNotAllowed) {
		t.Fatalf("expected ErrToolNotAllowed, got %v", err)
	}
	if callCount.Load() != 0 {
		t.Fatalf("disallowed tool should not hit HTTP server")
	}

	resJSON, err := client.CallTool(context.Background(), "acc-1", tok, "doctor", nil)
	if err != nil {
		t.Fatalf("CallTool JSON: %v", err)
	}
	if seenProto != MCPProtocolVersion {
		t.Fatalf("expected MCP-Protocol-Version %q, got %q", MCPProtocolVersion, seenProto)
	}
	if !strings.Contains(string(resJSON), `"ready"`) {
		t.Fatalf("unexpected JSON result: %s", string(resJSON))
	}

	resSSE, err := client.CallTool(context.Background(), "acc-1", tok, "task_status", map[string]any{"taskId": "t1"})
	if err != nil {
		t.Fatalf("CallTool SSE: %v", err)
	}
	if !strings.Contains(string(resSSE), `"SUCCEEDED"`) {
		t.Fatalf("unexpected SSE result: %s", string(resSSE))
	}
}

func TestOAuthDiscoveryOnMCPEndpointPathAndRFC9728(t *testing.T) {
	var (
		srvURL           string
		legacySubpath404 atomic.Int32
		lastTokenRes     atomic.Value
		lastRefreshRes   atomic.Value
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"resource":                 srvURL + "/mcp",
			"authorization_servers":    []string{srvURL + "/"},
			"bearer_methods_supported": []string{"header"},
		})
	})
	mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"issuer":                 srvURL + "/",
			"authorization_endpoint": srvURL + "/authorize",
			"token_endpoint":         srvURL + "/token",
			"registration_endpoint":  srvURL + "/register",
			"revocation_endpoint":    srvURL + "/revoke",
		})
	})
	mux.HandleFunc("/mcp/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
		legacySubpath404.Add(1)
		http.NotFound(w, nil)
	})
	mux.HandleFunc("/token", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(raw))
		switch vals.Get("grant_type") {
		case "authorization_code":
			lastTokenRes.Store(vals.Get("resource"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "tok_initial_rfc9728",
				"refresh_token": "tok_refresh_rfc9728",
				"token_type":    "Bearer",
				"expires_in":    10,
			})
		case "refresh_token":
			lastRefreshRes.Store(vals.Get("resource"))
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token":  "tok_refreshed_rfc9728",
				"refresh_token": "tok_refresh_rfc9728_v2",
				"token_type":    "Bearer",
				"expires_in":    3600,
			})
		default:
			http.Error(w, "unsupported grant_type", http.StatusBadRequest)
		}
	})

	srv, httpClient := newTestHTTPServer(t, mux)
	srvURL = srv.URL

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	oauth := NewOAuthClient(newTestVault(t), httpClient, func() time.Time { return now })

	mcpEndpoint := srv.URL + "/mcp"
	meta, err := oauth.DiscoverMetadata(context.Background(), mcpEndpoint)
	if err != nil {
		t.Fatalf("DiscoverMetadata(%q) failed: %v", mcpEndpoint, err)
	}
	if legacySubpath404.Load() != 0 {
		t.Fatalf("expected RFC 9728 discovery to avoid hitting 404 /mcp/.well-known/oauth-authorization-server, hits=%d", legacySubpath404.Load())
	}
	if meta.AuthorizationEndpoint != srv.URL+"/authorize" || meta.TokenEndpoint != srv.URL+"/token" || meta.RegistrationEndpoint != srv.URL+"/register" {
		t.Fatalf("unexpected discovered endpoints: %+v", meta)
	}

	pkce, err := GeneratePKCEPair()
	if err != nil {
		t.Fatalf("GeneratePKCEPair: %v", err)
	}
	authURL, err := BuildAuthorizeURL(meta, "cid-9728", srv.URL+"/cb", "st-9728", "", pkce)
	if err != nil {
		t.Fatalf("BuildAuthorizeURL: %v", err)
	}
	parsedAuth, err := url.Parse(authURL)
	if err != nil {
		t.Fatalf("url.Parse(authURL): %v", err)
	}
	if gotRes := parsedAuth.Query().Get("resource"); gotRes != mcpEndpoint {
		t.Fatalf("expected authorize_url resource=%q, got %q (url=%s)", mcpEndpoint, gotRes, authURL)
	}

	bundle, err := oauth.ExchangeCodeWithResource(
		context.Background(),
		meta.TokenEndpoint,
		"cid-9728",
		vault.SecretString{},
		"code-9728",
		srv.URL+"/cb",
		pkce.Verifier,
		meta.Resource,
	)
	if err != nil {
		t.Fatalf("ExchangeCodeWithResource: %v", err)
	}
	if gotTokenRes, _ := lastTokenRes.Load().(string); gotTokenRes != mcpEndpoint {
		t.Fatalf("expected token exchange resource=%q, got %q", mcpEndpoint, gotTokenRes)
	}
	if err := oauth.SaveTokenBundle("acc-9728", bundle); err != nil {
		t.Fatalf("SaveTokenBundle: %v", err)
	}

	tok, err := oauth.ValidAccessToken(context.Background(), "acc-9728")
	if err != nil {
		t.Fatalf("ValidAccessToken: %v", err)
	}
	if tok.Expose() != "tok_refreshed_rfc9728" {
		t.Fatalf("expected refreshed token, got %q", tok.Expose())
	}
	if gotRefreshRes, _ := lastRefreshRes.Load().(string); gotRefreshRes != mcpEndpoint {
		t.Fatalf("expected refresh token request resource=%q, got %q", mcpEndpoint, gotRefreshRes)
	}
}

func TestOAuthDiscoveryRejectsCrossOriginPRMAndHTTPSDowngrade(t *testing.T) {
	t.Run("cross_origin_prm_resource_rejected", func(t *testing.T) {
		var srvURL string
		mux := http.NewServeMux()
		mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resource":              DefaultMCPEndpointURL(),
				"authorization_servers": []string{srvURL},
			})
		})
		mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                 srvURL,
				"authorization_endpoint": srvURL + "/authorize",
				"token_endpoint":         srvURL + "/token",
			})
		})
		srv, client := newTestHTTPServer(t, mux)
		srvURL = srv.URL
		oauth := NewOAuthClient(newTestVault(t), client, nil)
		if _, err := oauth.DiscoverMetadata(context.Background(), srv.URL+"/mcp"); !errors.Is(err, ErrInvalidOAuthInput) {
			t.Fatalf("expected ErrInvalidOAuthInput for cross-origin PRM resource, got %v", err)
		}
	})

	t.Run("trailing_slash_canonicalizes_resource", func(t *testing.T) {
		var srvURL string
		mux := http.NewServeMux()
		mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"resource":              srvURL + "/mcp",
				"authorization_servers": []string{srvURL},
			})
		})
		mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"issuer":                 srvURL,
				"authorization_endpoint": srvURL + "/authorize",
				"token_endpoint":         srvURL + "/token",
			})
		})
		srv, client := newTestHTTPServer(t, mux)
		srvURL = srv.URL
		oauth := NewOAuthClient(newTestVault(t), client, nil)
		meta, err := oauth.DiscoverMetadata(context.Background(), srv.URL+"/mcp/")
		if err != nil {
			t.Fatalf("DiscoverMetadata with trailing slash: %v", err)
		}
		if meta.Resource != srv.URL+"/mcp" {
			t.Fatalf("expected canonical resource %q, got %q", srv.URL+"/mcp", meta.Resource)
		}
	})

	t.Run("https_downgrade_and_issuer_mismatch_rejected", func(t *testing.T) {
		if err := validateAuthServerMetadata(AuthServerMetadata{
			AuthorizationEndpoint: "https://auth.example/authorize",
			TokenEndpoint:         "http://auth.example/token",
		}, true, ""); !errors.Is(err, ErrInvalidOAuthInput) {
			t.Fatalf("expected ErrInvalidOAuthInput for http token_endpoint under https, got %v", err)
		}

		if err := validateAuthServerMetadata(AuthServerMetadata{
			Issuer:                "https://other.example",
			AuthorizationEndpoint: "https://auth.example/authorize",
			TokenEndpoint:         "https://auth.example/token",
		}, true, "https://auth.example"); !errors.Is(err, ErrInvalidOAuthInput) {
			t.Fatalf("expected ErrInvalidOAuthInput for issuer mismatch, got %v", err)
		}
	})
}

func TestDarwinSecTrustSandboxErrorMatching(t *testing.T) {
	if isDarwinSecTrustSandboxError(nil) {
		t.Fatal("nil error must not match")
	}
	if isDarwinSecTrustSandboxError(errors.New("OSStatus -26276")) {
		t.Fatal("plain non-CertificateVerificationError must not match")
	}
	if !isDarwinSecTrustSandboxError(&tls.CertificateVerificationError{Err: errors.New("x509: OSStatus -26276")}) {
		t.Fatal("expected CertificateVerificationError with OSStatus -26276 to match")
	}
}

func TestBuildCreateNodeParamsLiveProtocolShape(t *testing.T) {
	args, err := BuildCreateNodeParams(domain.JobSpec{
		Kind:         domain.MediaImage,
		Model:        "gemini-3.1-flash-image-preview",
		Prompt:       "orange sphere",
		AspectRatio:  "1:1",
		Resolution:   "1K",
		ReferenceIDs: []string{"ref1"},
	}, "proj-uuid-123", map[string]string{"ref1": "node-ref-1"}, "idem-live-12345678")
	if err != nil {
		t.Fatalf("BuildCreateNodeParams: %v", err)
	}
	if args["projectId"] != "proj-uuid-123" || args["nodeType"] != "image" || args["run"] != true {
		t.Fatalf("unexpected create_node top-level args: %+v", args)
	}
	params, ok := args["params"].(map[string]any)
	if !ok || params["ratio"] != "1:1" || params["quality"] != "1K" || params["search_enabled"] != 0 || params["count"] != 1 {
		t.Fatalf("unexpected create_node params: %+v", args["params"])
	}
	left, ok := args["left"].([]string)
	if !ok || len(left) != 1 || left[0] != "node-ref-1" {
		t.Fatalf("unexpected create_node left refs: %+v", args["left"])
	}
	idem := buildProjectIdempotencyKey("DiffloLive-2026-W51")
	if !IdempotencyKeyRegex.MatchString(idem) {
		t.Fatalf("project idempotency key %q failed regex check", idem)
	}
}

func TestNewHTTPClientBypassProxySkipsEnvProxy(t *testing.T) {
	ln := newMemListener()
	srv := &httptest.Server{
		Listener: ln,
		Config: &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok"))
		})},
	}
	srv.Start()
	t.Cleanup(srv.Close)

	unreachableProxy := testURL("http", "127.0.0.1:1", "")
	t.Setenv("HTTP_PROXY", unreachableProxy)
	t.Setenv("HTTPS_PROXY", unreachableProxy)
	t.Setenv("NO_PROXY", "")

	directClient := NewHTTPClient(5*time.Second, true)
	tr, ok := directClient.Transport.(*http.Transport)
	if !ok || tr.Proxy != nil {
		t.Fatalf("expected direct transport with Proxy=nil, got %#v", directClient.Transport)
	}
	var directDialedAddr string
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		directDialedAddr = addr
		return ln.DialContext(ctx, network, addr)
	}

	resp, err := directClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("bypassProxy=true should ignore HTTP_PROXY, got error: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d", resp.StatusCode)
	}
	if directDialedAddr == "127.0.0.1:1" {
		t.Fatalf("bypassProxy=true unexpectedly dialed proxy %s", directDialedAddr)
	}

	proxiedClient := NewHTTPClient(5*time.Second, false)
	proxiedTr, ok := proxiedClient.Transport.(*http.Transport)
	if !ok || proxiedTr.Proxy == nil {
		t.Fatalf("expected proxied transport with ProxyFromEnvironment, got %#v", proxiedClient.Transport)
	}
	var proxiedDialedAddr string
	proxiedTr.DialContext = func(_ context.Context, _, addr string) (net.Conn, error) {
		proxiedDialedAddr = addr
		return nil, errors.New("proxy unreachable in offline sandbox")
	}
	_, _ = proxiedClient.Get(testURL("http", "upstream-target", "/ping"))
	if proxiedDialedAddr != "127.0.0.1:1" {
		t.Fatalf("expected bypassProxy=false to dial HTTP_PROXY 127.0.0.1:1, got %q", proxiedDialedAddr)
	}
}

func TestGoldenVaultCiphertextBackwardCompatibilityAndHandshakeNone(t *testing.T) {
	masterKey := bytes.Repeat([]byte{0x42}, vault.AES256KeySize)
	fixedNonce, err := hex.DecodeString("0102030405060708090a0b0c")
	if err != nil {
		t.Fatalf("decode golden nonce: %v", err)
	}

	legacyAAD := "libtv/oauth/golden-acc-01"
	legacyPlaintext := `{"access_token":"tok_golden_access_001","refresh_token":"tok_golden_refresh_002","token_type":"Bearer","scope":"` + DefaultScopes + `","client_id":"cid-golden-01","client_secret":"csec_golden_003","token_endpoint":"` + testURL("https", DefaultMCPHost, "/oauth/token") + `","resource":"` + DefaultMCPEndpointURL() + `","expires_at":"2026-12-17T10:00:00Z"}`

	block, err := aes.NewCipher(masterKey)
	if err != nil {
		t.Fatalf("aes.NewCipher: %v", err)
	}
	aead, err := cipher.NewGCMWithNonceSize(block, vault.GCMNonceSize)
	if err != nil {
		t.Fatalf("cipher.NewGCMWithNonceSize: %v", err)
	}
	ciphertext := aead.Seal(nil, fixedNonce, []byte(legacyPlaintext), []byte(legacyAAD))

	diskJSON, err := json.Marshal(map[string]any{
		"version": 1,
		"entries": map[string]any{
			legacyAAD: map[string]any{
				"nonce":      base64.StdEncoding.EncodeToString(fixedNonce),
				"ciphertext": base64.StdEncoding.EncodeToString(ciphertext),
			},
		},
	})
	if err != nil {
		t.Fatalf("marshal golden vault envelope: %v", err)
	}

	vaultPath := filepath.Join(t.TempDir(), "legacy-vault.enc")
	if err := os.WriteFile(vaultPath, diskJSON, 0o600); err != nil {
		t.Fatalf("write golden vault file: %v", err)
	}

	fv, err := vault.NewFileVault(vaultPath, masterKey)
	if err != nil {
		t.Fatalf("NewFileVault on golden ciphertext: %v", err)
	}
	oauth := NewOAuthClient(fv, nil, nil)
	bundle, err := oauth.LoadTokenBundle("golden-acc-01")
	if err != nil {
		t.Fatalf("LoadTokenBundle(golden-acc-01): %v", err)
	}
	if bundle.AccessToken.Expose() != "tok_golden_access_001" ||
		bundle.RefreshToken.Expose() != "tok_golden_refresh_002" ||
		bundle.ClientID != "cid-golden-01" ||
		bundle.ClientSecret.Expose() != "csec_golden_003" ||
		bundle.Resource != DefaultMCPEndpointURL() ||
		bundle.Scope != DefaultScopes ||
		!bundle.ExpiresAt.Equal(time.Date(2026, 12, 17, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("golden ciphertext decrypted fields mismatch: %+v", bundle)
	}

	tamperedDisk, _ := json.Marshal(map[string]any{
		"version": 1,
		"entries": map[string]any{
			"kling/oauth/golden-acc-01": map[string]any{
				"nonce":      base64.StdEncoding.EncodeToString(fixedNonce),
				"ciphertext": base64.StdEncoding.EncodeToString(ciphertext),
			},
		},
	})
	tamperedPath := filepath.Join(t.TempDir(), "cross-aad-vault.enc")
	_ = os.WriteFile(tamperedPath, tamperedDisk, 0o600)
	if _, err := vault.NewFileVault(tamperedPath, masterKey); !errors.Is(err, vault.ErrDecryptFailed) {
		t.Fatalf("expected cross-provider AAD swap to fail with ErrDecryptFailed, got %v", err)
	}

	var methods []string
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     int64  `json:"id"`
			Method string `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		methods = append(methods, req.Method)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      req.ID,
			"result":  map[string]any{"structuredContent": map[string]any{"status": "ready"}},
		})
	})
	srv, httpClient := newTestHTTPServer(t, mux)
	mcp := NewMCPClient(srv.URL+"/mcp", httpClient)
	if _, err := mcp.CallTool(context.Background(), "golden-acc-01", bundle.AccessToken, "doctor", nil); err != nil {
		t.Fatalf("CallTool doctor: %v", err)
	}
	if len(methods) != 1 || methods[0] != "tools/call" {
		t.Fatalf("HandshakeNone must not send initialize; observed methods=%v", methods)
	}
}
