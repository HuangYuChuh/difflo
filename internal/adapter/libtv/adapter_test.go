package libtv

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
