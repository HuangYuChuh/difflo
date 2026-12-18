package mcpclient

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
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

func newMemListener(hostPort string) *memListener {
	if hostPort == "" {
		hostPort = "mem-pipe:0"
	}
	return &memListener{
		addr:   memAddr(hostPort),
		conns:  make(chan net.Conn, 64),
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

func newMemHTTPServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	ln := newMemListener("mem-kling-test:80")
	srv := &httptest.Server{
		Listener: ln,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	t.Cleanup(srv.Close)

	tr := &http.Transport{DialContext: ln.DialContext}
	t.Cleanup(tr.CloseIdleConnections)

	return srv, &http.Client{
		Timeout:   10 * time.Second,
		Transport: tr,
	}
}

func testURL(scheme, host, path string) string {
	return (&url.URL{Scheme: scheme, Host: host, Path: path}).String()
}

func newTestVault(t *testing.T) vault.Vault {
	t.Helper()
	v, err := vault.NewMemoryVault(bytes.Repeat([]byte{0x5A}, vault.AES256KeySize))
	if err != nil {
		t.Fatalf("NewMemoryVault: %v", err)
	}
	return v
}

func TestWWWAuthenticateParsingAndCrossOriginSSRFProtection(t *testing.T) {
	t.Parallel()

	const mcpHost = "mcp-kling-unit"
	endpoint := testURL("https", mcpHost, "/mcp")
	wantQuoted := testURL("https", mcpHost, "/.well-known/oauth-protected-resource/mcp")
	wantUnquoted := testURL("https", mcpHost, "/custom/prm")

	quoted, err := ParseWWWAuthenticateResourceMetadata(
		[]string{fmt.Sprintf(`Bearer realm="kling", resource_metadata=%q, scope="video:write"`, wantQuoted)},
		endpoint,
	)
	if err != nil || quoted != wantQuoted {
		t.Fatalf("quoted WWW-Authenticate parse = (%q, %v), want %q", quoted, err, wantQuoted)
	}

	unquoted, err := ParseWWWAuthenticateResourceMetadata(
		[]string{fmt.Sprintf(`Basic realm="legacy", Bearer resource_metadata=%s, error="invalid_token"`, wantUnquoted)},
		endpoint,
	)
	if err != nil || unquoted != wantUnquoted {
		t.Fatalf("unquoted WWW-Authenticate parse = (%q, %v), want %q", unquoted, err, wantUnquoted)
	}

	evilHeaders := []string{
		fmt.Sprintf(`Bearer resource_metadata=%q`, testURL("https", "evil-origin", "/.well-known/oauth-protected-resource")),
		fmt.Sprintf(`Bearer resource_metadata=%q`, testURL("http", mcpHost, "/.well-known/oauth-protected-resource")),
		fmt.Sprintf(`Bearer resource_metadata=%q`, testURL("https", mcpHost+":8443", "/.well-known/oauth-protected-resource")),
		fmt.Sprintf(`Bearer resource_metadata=%s`, testURL("http", "169.254.169.254", "/latest/meta-data/")),
	}
	for _, evil := range evilHeaders {
		if got, err := ParseWWWAuthenticateResourceMetadata([]string{evil}, endpoint); !errors.Is(err, ErrInvalidOAuthInput) {
			t.Fatalf("expected ErrInvalidOAuthInput for %q, got (%q, %v)", evil, got, err)
		}
	}
}

func TestDiscoverySkipsSPA200HTMLAndRejectsCrossOriginPRM(t *testing.T) {
	t.Parallel()

	t.Run("skips_spa_200_text_html_and_falls_back_to_oidc", func(t *testing.T) {
		var srvURL string
		spaHTML := `<!doctype html><html><head><title>Kling Web SPA</title></head><body><div id="app"></div></body></html>`

		mux := http.NewServeMux()
		mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(spaHTML))
		})
		mux.HandleFunc("/.well-known/oauth-protected-resource", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(spaHTML))
		})
		mux.HandleFunc("/.well-known/oauth-authorization-server", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(spaHTML))
		})
		mux.HandleFunc("/.well-known/oauth-authorization-server/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(spaHTML))
		})
		mux.HandleFunc("/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			_ = json.NewEncoder(w).Encode(AuthServerMetadata{
				Issuer:                srvURL,
				AuthorizationEndpoint: srvURL + "/oidc/authorize",
				TokenEndpoint:         srvURL + "/oidc/token",
				RegistrationEndpoint:  srvURL + "/oidc/register",
			})
		})

		srv, client := newMemHTTPServer(t, mux)
		srvURL = srv.URL

		oauth := NewOAuthClient(OAuthConfig{Vault: newTestVault(t), HTTPClient: client})
		meta, err := oauth.DiscoverMetadata(context.Background(), srv.URL+"/mcp")
		if err != nil {
			t.Fatalf("DiscoverMetadata failed to skip SPA HTML fallback pages: %v", err)
		}
		if meta.TokenEndpoint != srv.URL+"/oidc/token" || meta.Resource != srv.URL+"/mcp" {
			t.Fatalf("unexpected OIDC fallback metadata: %+v", meta)
		}
	})

	t.Run("discovers_via_401_www_authenticate_when_well_known_are_spa_html", func(t *testing.T) {
		var srvURL string
		mux := http.NewServeMux()
		mux.HandleFunc("/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("WWW-Authenticate", fmt.Sprintf(`Bearer resource_metadata=%s/api/oauth/prm`, srvURL))
			w.WriteHeader(http.StatusUnauthorized)
		})
		mux.HandleFunc("/api/oauth/prm", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(ProtectedResourceMetadata{
				Resource:             srvURL + "/mcp",
				AuthorizationServers: []string{srvURL + "/auth"},
			})
		})
		mux.HandleFunc("/auth/.well-known/openid-configuration", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(AuthServerMetadata{
				Issuer:                srvURL + "/auth",
				AuthorizationEndpoint: srvURL + "/auth/authorize",
				TokenEndpoint:         srvURL + "/auth/token",
			})
		})
		mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/html")
			_, _ = w.Write([]byte("<html>SPA catchall</html>"))
		})

		srv, client := newMemHTTPServer(t, mux)
		srvURL = srv.URL

		oauth := NewOAuthClient(OAuthConfig{Vault: newTestVault(t), HTTPClient: client})
		meta, err := oauth.DiscoverMetadata(context.Background(), srv.URL+"/mcp")
		if err != nil {
			t.Fatalf("DiscoverMetadata via 401 WWW-Authenticate failed: %v", err)
		}
		if meta.TokenEndpoint != srv.URL+"/auth/token" || meta.Resource != srv.URL+"/mcp" {
			t.Fatalf("unexpected discovered metadata: %+v", meta)
		}
	})

	t.Run("rejects_cross_origin_prm_resource", func(t *testing.T) {
		var srvURL string
		mux := http.NewServeMux()
		mux.HandleFunc("/.well-known/oauth-protected-resource/mcp", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(ProtectedResourceMetadata{
				Resource:             testURL("https", "other-origin-unit", "/mcp"),
				AuthorizationServers: []string{srvURL},
			})
		})
		srv, client := newMemHTTPServer(t, mux)
		srvURL = srv.URL

		oauth := NewOAuthClient(OAuthConfig{Vault: newTestVault(t), HTTPClient: client})
		if _, err := oauth.DiscoverMetadata(context.Background(), srv.URL+"/mcp"); !errors.Is(err, ErrInvalidOAuthInput) {
			t.Fatalf("expected ErrInvalidOAuthInput on cross-origin PRM resource, got %v", err)
		}
	})
}

func TestSingleFlightRotatingRefreshToken10GoroutinesAndKeyLayoutAAD(t *testing.T) {
	t.Parallel()

	var (
		mu             sync.Mutex
		validRefresh   = "rt_single_use_generation_1"
		refreshCommits atomic.Int32
	)

	mux := http.NewServeMux()
	mux.HandleFunc("/oauth/token", func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		vals, _ := url.ParseQuery(string(raw))
		if vals.Get("grant_type") != "refresh_token" {
			http.Error(w, `{"error":"unsupported_grant_type"}`, http.StatusBadRequest)
			return
		}

		time.Sleep(15 * time.Millisecond)

		mu.Lock()
		gotRT := vals.Get("refresh_token")
		if gotRT != validRefresh {
			mu.Unlock()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":"invalid_grant","error_description":"rotated refresh token replayed"}`))
			return
		}
		validRefresh = "rt_single_use_generation_2"
		mu.Unlock()

		refreshCommits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token":  "at_rotated_fresh_token",
			"refresh_token": "rt_single_use_generation_2",
			"token_type":    "Bearer",
			"expires_in":    3600,
		})
	})

	srv, httpClient := newMemHTTPServer(t, mux)
	now := time.Date(2026, 12, 17, 12, 0, 0, 0, time.UTC)
	sharedVault := newTestVault(t)

	klingOAuth := NewOAuthClient(OAuthConfig{
		Vault:      sharedVault,
		HTTPClient: httpClient,
		Clock:      func() time.Time { return now },
		KeyLayout:  PrefixKeyLayout("kling/oauth/", "kling/oauth_pending/"),
	})
	libtvOAuth := NewOAuthClient(OAuthConfig{
		Vault:      sharedVault,
		HTTPClient: httpClient,
		Clock:      func() time.Time { return now },
		KeyLayout:  PrefixKeyLayout("libtv/oauth/", "libtv/oauth_pending/"),
	})

	subject := rand.Text()
	if err := klingOAuth.SaveTokenBundle("acc-shared-id", TokenBundle{
		RequestedScope: "generation.read account.credit.read",
		Subject:        vault.NewSecretString(subject),
		AccessToken:    vault.NewSecretString("at_expired_initial"),
		RefreshToken:   vault.NewSecretString("rt_single_use_generation_1"),
		ClientID:       "kling-cid",
		TokenEndpoint:  srv.URL + "/oauth/token",
		Resource:       srv.URL + "/mcp",
		ExpiresAt:      now.Add(10 * time.Second),
	}); err != nil {
		t.Fatalf("SaveTokenBundle: %v", err)
	}

	if _, err := libtvOAuth.LoadTokenBundle("acc-shared-id"); !errors.Is(err, ErrTokenMissing) {
		t.Fatalf("expected KeyLayout namespace isolation (ErrTokenMissing), got %v", err)
	}

	if err := klingOAuth.SavePendingSession("acc-shared-id", PendingSession{
		AccountID: "acc-shared-id",
		State:     "st-1",
		Verifier:  vault.NewSecretString("verifier_secret_123456789012345678901234567890123"),
		CreatedAt: now,
	}); err != nil {
		t.Fatalf("SavePendingSession: %v", err)
	}
	loadedPending, err := klingOAuth.LoadPendingSession("acc-shared-id")
	if err != nil || loadedPending.State != "st-1" {
		t.Fatalf("LoadPendingSession = (%+v, %v)", loadedPending, err)
	}

	const workers = 10
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			<-start
			tok, err := klingOAuth.ValidAccessToken(context.Background(), "acc-shared-id")
			if err != nil {
				t.Errorf("ValidAccessToken failed: %v", err)
				return
			}
			if tok.Expose() != "at_rotated_fresh_token" {
				t.Errorf("unexpected token %q", tok.Expose())
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := refreshCommits.Load(); got != 1 {
		t.Fatalf("expected exactly 1 refresh_token exchange across 10 goroutines, got %d", got)
	}
	updatedBundle, err := klingOAuth.LoadTokenBundle("acc-shared-id")
	if err != nil || updatedBundle.RefreshToken.Expose() != "rt_single_use_generation_2" {
		t.Fatalf("expected rotated refresh_token persisted, err=%v", err)
	}
	if updatedBundle.RequestedScope != "generation.read account.credit.read" {
		t.Fatal("并发刷新时丢失本地授权范围")
	}
	raw, err := json.Marshal(updatedBundle)
	if err != nil || updatedBundle.Subject.Expose() != subject || bytes.Contains(raw, []byte(subject)) {
		t.Fatal("刷新凭据后应保留用户标识并禁止明文序列化")
	}
}

func TestHTTP404SessionRehandshakeAndLargeStreamingSSE(t *testing.T) {
	t.Parallel()

	var (
		initCalls     atomic.Int32
		notifyCalls   atomic.Int32
		createCalls   atomic.Int32
		activeSession atomic.Value
		largePayload  = strings.Repeat("K", 256*1024)
		streamUnblock = make(chan struct{})
	)
	defer close(streamUnblock)
	activeSession.Store("sess-gen-1")

	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     *int64 `json:"id"`
			Method string `json:"method"`
			Params struct {
				Name string `json:"name"`
			} `json:"params"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)

		switch req.Method {
		case "initialize":
			n := initCalls.Add(1)
			newSID := fmt.Sprintf("sess-gen-%d", n)
			activeSession.Store(newSID)
			w.Header().Set("Mcp-Session-Id", newSID)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"protocolVersion": MCPProtocolVersion,
					"capabilities":    map[string]any{},
				},
			})
			return

		case "notifications/initialized":
			notifyCalls.Add(1)
			w.WriteHeader(http.StatusAccepted)
			return
		}

		gotSID := r.Header.Get("Mcp-Session-Id")
		wantSID, _ := activeSession.Load().(string)
		if gotSID == "" || gotSID != wantSID {
			http.Error(w, `{"error":"session expired"}`, http.StatusNotFound)
			return
		}

		if req.Method == "tools/list" {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"tools": []map[string]any{
						{"name": "get_task", "description": "Query task"},
						{"name": "submit_video", "description": "Submit video"},
					},
				},
			})
			return
		}

		if req.Params.Name == "submit_video" {
			createCalls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"jsonrpc": "2.0",
				"id":      *req.ID,
				"result": map[string]any{
					"structuredContent": map[string]any{"task_id": "vid-1"},
				},
			})
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		flusher, _ := w.(http.Flusher)
		_, _ = fmt.Fprintf(w, ": keepalive-heartbeat\n\n")
		_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"method\":\"notifications/progress\",\"params\":{\"progress\":40}}\n\n")
		_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":999999,\"result\":{\"structuredContent\":{\"wrong\":true}}}\n\n")
		_, _ = fmt.Fprintf(w, "event: message\ndata: {\"jsonrpc\":\"2.0\",\"id\":%d,\"result\":{\"structuredContent\":{\"blob\":%q,\"session\":%q}}}\n\n", *req.ID, largePayload, gotSID)
		if flusher != nil {
			flusher.Flush()
		}

		select {
		case <-r.Context().Done():
		case <-streamUnblock:
		}
	})

	srv, httpClient := newMemHTTPServer(t, mux)
	client := NewClient(ClientConfig{
		Endpoint:      srv.URL + "/mcp",
		HTTPClient:    httpClient,
		HandshakeMode: HandshakeLazyInitialize,
		AllowedTools: map[string]struct{}{
			"get_task":     {},
			"submit_video": {},
		},
		IdempotentTools: map[string]struct{}{
			"get_task": {},
		},
	})
	tok := vault.NewSecretString("tok_kling_live")

	tools, err := client.ListTools(context.Background(), "acc-1", tok)
	if err != nil || len(tools) != 2 {
		t.Fatalf("ListTools = (%+v, %v)", tools, err)
	}
	if initCalls.Load() != 1 || notifyCalls.Load() != 1 {
		t.Fatalf("expected 1 lazy initialize handshake, got init=%d notify=%d", initCalls.Load(), notifyCalls.Load())
	}

	activeSession.Store("server-evicted-gen-1")

	const readers = 8
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(readers)
	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			raw, err := client.CallTool(ctx, "acc-1", tok, "get_task", map[string]any{"id": "vid-1"})
			if err != nil {
				t.Errorf("idempotent get_task after 404 failed: %v", err)
				return
			}
			var out struct {
				Blob    string `json:"blob"`
				Session string `json:"session"`
			}
			if uErr := json.Unmarshal(raw, &out); uErr != nil || len(out.Blob) != len(largePayload) || out.Session != "sess-gen-2" {
				t.Errorf("unexpected large SSE payload len=%d session=%q err=%v", len(out.Blob), out.Session, uErr)
			}
		}()
	}
	close(start)
	wg.Wait()

	if initCalls.Load() != 2 {
		t.Fatalf("expected generation lock to coalesce 8 concurrent 404s into 1 re-handshake (total init=2), got %d", initCalls.Load())
	}

	activeSession.Store("server-evicted-gen-2")
	_, mutErr := client.CallTool(context.Background(), "acc-1", tok, "submit_video", map[string]any{"prompt": "dragon"})
	var httpErr *HTTPError
	if !errors.As(mutErr, &httpErr) || httpErr.StatusCode != http.StatusNotFound {
		t.Fatalf("expected non-idempotent submit_video to surface 404 without replay, got %v", mutErr)
	}
	if createCalls.Load() != 0 || initCalls.Load() != 2 {
		t.Fatalf("non-idempotent tool must never auto-replay on 404: createCalls=%d initCalls=%d", createCalls.Load(), initCalls.Load())
	}
}

func TestMediaProxyAllowsLocalProxyOnly(t *testing.T) {
	t.Parallel()
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	rt := newSafeMediaRoundTripper(transportConfig{}).(*safeMediaRoundTripper)
	defer rt.CloseIdleConnections()
	rt.proxyFn = http.ProxyURL(&url.URL{Scheme: "http", Host: ln.Addr().String()})
	client := http.Client{Transport: rt, Timeout: 3 * time.Second}
	if _, err := client.Get("http://" + ln.Addr().String()); !errors.Is(err, ErrBlockedDestinationIP) {
		t.Fatalf("不应通过代理访问回环地址 %v", err)
	}
	if _, err := rt.proxied.Proxy(&http.Request{}); err == nil {
		t.Fatal("未指定代理时不能直连")
	}
	// 读取真实 HTTP 代理请求行，随即断开连接，避免向外网发送流量。
	start := make(chan error, 1)
	go func() {
		resp, err := client.Get("http://93.184.216.34/media")
		if err == nil {
			_ = resp.Body.Close()
		}
		start <- err
	}()
	deadline := time.Now().Add(3 * time.Second)
	if err := ln.(*net.TCPListener).SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	conn, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	req, err := http.ReadRequest(bufio.NewReader(conn))
	if err != nil || req.URL.Host != "93.184.216.34" {
		t.Fatalf("代理请求未保留公开目标 %v %v", req, err)
	}
	_ = conn.Close()
	if err := <-start; err == nil || errors.Is(err, ErrBlockedDestinationIP) {
		t.Fatalf("本地代理断开后返回了意外结果 %v", err)
	}
}

func TestSafeDialContextBlocksPrivateLoopbackAndRebindingIPs(t *testing.T) {
	t.Parallel()

	ln := newMemListener("93.184.216.34:443")
	t.Cleanup(func() { _ = ln.Close() })

	records := map[string][]netip.Addr{
		"public-cdn":    {netip.MustParseAddr("93.184.216.34")},
		"loopback-host": {netip.MustParseAddr("127.0.0.1")},
		"imds-host":     {netip.MustParseAddr("169.254.169.254")},
		"private-host":  {netip.MustParseAddr("10.1.2.3")},
		"cgnat-host":    {netip.MustParseAddr("100.64.10.20")},
		"v6mapped-host": {netip.MustParseAddr("::ffff:192.168.1.1")},
		"rebind-host":   {netip.MustParseAddr("93.184.216.34"), netip.MustParseAddr("127.0.0.1")},
	}

	var dialedTarget string
	safeDial := NewSafeDialContext(
		func(_ context.Context, _, host string) ([]netip.Addr, error) {
			return records[host], nil
		},
		func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialedTarget = addr
			return ln.DialContext(ctx, network, addr)
		},
	)

	for _, blockedHost := range []string{
		"127.0.0.1:80",
		"[::1]:80",
		"loopback-host:443",
		"imds-host:80",
		"private-host:443",
		"cgnat-host:443",
		"v6mapped-host:443",
		"rebind-host:443",
	} {
		if conn, err := safeDial(context.Background(), "tcp", blockedHost); !errors.Is(err, ErrBlockedDestinationIP) {
			if conn != nil {
				_ = conn.Close()
			}
			t.Fatalf("expected ErrBlockedDestinationIP for %q, got %v", blockedHost, err)
		}
	}

	conn, err := safeDial(context.Background(), "tcp", "public-cdn:443")
	if err != nil {
		t.Fatalf("expected public IP allowed, got %v", err)
	}
	_ = conn.Close()
	if dialedTarget != "93.184.216.34:443" {
		t.Fatalf("expected dial pinned to resolved IP literal 93.184.216.34:443, got %q", dialedTarget)
	}

	safeMediaClient := NewSafeMediaHTTPClient(5*time.Second, func(u *url.URL) bool {
		return u != nil && u.Hostname() == "public-cdn"
	}, nil)
	if safeMediaClient == nil || safeMediaClient.Transport == nil {
		t.Fatal("expected non-nil safe media client transport")
	}

	if !IsDarwinSecTrustSandboxError(&tls.CertificateVerificationError{Err: errors.New("x509: OSStatus -26276")}) {
		t.Fatal("expected OSStatus -26276 CertificateVerificationError match")
	}
}
