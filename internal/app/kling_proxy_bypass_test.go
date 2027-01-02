package app

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/netip"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestKlingMediaPersisterDynamicProxyEnvAndExplicitBypassAcrossAllRegions(t *testing.T) {
	pngBytes := makeTestPNG(t)

	globalCDN := stage4aHost("cdn-global", "example-cdn", "net")
	cnDynamicCDN := stage4aHost("v9-cdn", "kwai-pro", "com")
	cnOfficial := stage4aHost("p2-fdl", "klingai", "com")
	glOfficial := stage4aHost("p16-sg", "kling", "ai")
	extraDomain := stage4aHost("partner-cdn", "test")
	partnerExtra := stage4aHost("edge", "partner-cdn", "test")

	trueVal := true
	for name, cl := range map[string]*http.Client{
		"kling_cn":     newKlingMediaClient(kling.RegionCN, &trueVal, []string{extraDomain}),
		"kling_global": newKlingMediaClient(kling.RegionGlobal, &trueVal, []string{extraDomain}),
		"kling_smart":  newKlingSmartMediaClient(&trueVal, []string{extraDomain}, nil, nil, nil),
	} {
		tr, ok := cl.Transport.(*http.Transport)
		if !ok || tr.Proxy != nil {
			t.Fatalf("%s with bypass_proxy=true must set Transport.Proxy = nil, got %T (Proxy=%v)", name, cl.Transport, ok && tr.Proxy != nil)
		}
	}

	// Prime stdlib http.ProxyFromEnvironment before t.Setenv so tests fail if any
	// transport still uses stdlib's process-wide sync.Once environment cache.
	primeReq, err := http.NewRequest(http.MethodGet, stage4aURL("https", globalCDN, "/prime.png"), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = http.ProxyFromEnvironment(primeReq)

	var proxyTotalHits atomic.Int32
	var proxyConnectHits atomic.Int32
	proxySrv, proxyPipe := newOfflineOrLocalHTTPServer(t, "127.0.0.1:46099", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyTotalHits.Add(1)
		if r.Method == http.MethodConnect {
			proxyConnectHits.Add(1)
		}
		http.Error(w, "ambient proxy blocked request", http.StatusBadGateway)
	}))

	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("http_proxy", proxySrv.URL)
	t.Setenv("https_proxy", proxySrv.URL)
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")

	var cdnHits atomic.Int32
	_, cdnPipe, rootPool := newEphemeralTLSMediaServer(
		t,
		[]string{globalCDN, cnDynamicCDN, cnOfficial, glOfficial, partnerExtra},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			cdnHits.Add(1)
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		}),
	)

	lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		switch host {
		case globalCDN, cnDynamicCDN, cnOfficial, glOfficial, partnerExtra:
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		default:
			return nil, errors.New("nxdomain")
		}
	}

	proxyHostPort := strings.TrimPrefix(proxySrv.URL, "http"+"://")
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	baseDial := func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr == proxyHostPort {
			if proxyPipe != nil {
				return proxyPipe.DialContext(ctx, network, addr)
			}
			return dialer.DialContext(ctx, network, addr)
		}
		return cdnPipe.DialContext(ctx, network, addr)
	}

	cnCtx := engine.WithPersistJobMeta(context.Background(), engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     "kling-cn-1",
		UpstreamJobID: "cn:gen-cn-101",
	})
	globalCtx := engine.WithPersistJobMeta(context.Background(), engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     "kling-gl-1",
		UpstreamJobID: "global:gen-gl-202",
	})
	smartCtx := engine.WithPersistJobMeta(context.Background(), engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     "kling-smart-1",
		UpstreamJobID: "unprefixed-303",
	})

	defaultPersister := NewStagingPersisterWithOptions(
		staging.NewMemoryAssetStore(),
		func() string { return stage4aURL("http", "127.0.0.1:3426", "") },
		nil,
		MediaPersistOptions{
			KlingBypassProxy:       nil,
			KlingExtraMediaDomains: []string{extraDomain},
			MaxAttempts:            1,
			klingLookup:            lookup,
			klingBaseDial:          baseDial,
			klingRootCAs:           rootPool,
		},
	)

	for _, proxiedCase := range []struct {
		name string
		ctx  context.Context
		url  string
	}{
		{
			name: "global_default_uses_proxy",
			ctx:  globalCtx,
			url:  stage4aURL("https", globalCDN, "/out/global-default.png"),
		},
		{
			name: "smart_default_global_cdn_uses_proxy",
			ctx:  smartCtx,
			url:  stage4aURL("https", globalCDN, "/out/smart-default.png"),
		},
		{
			name: "standalone_kling_ai_default_uses_proxy",
			ctx:  context.Background(),
			url:  stage4aURL("https", glOfficial, "/out/standalone-gl.png"),
		},
	} {
		beforeConnect := proxyConnectHits.Load()
		if _, err := defaultPersister(proxiedCase.ctx, domain.MediaImage, []string{proxiedCase.url}); err == nil {
			t.Fatalf("%s: expected ambient proxy 502 failure when bypass_proxy is nil, but succeeded", proxiedCase.name)
		}
		if got := proxyConnectHits.Load() - beforeConnect; got != 1 {
			t.Fatalf("%s: expected 1 proxy CONNECT hit via dynamic HTTPS_PROXY, got %d", proxiedCase.name, got)
		}
	}

	beforeProxy := proxyTotalHits.Load()
	if _, err := defaultPersister(cnCtx, domain.MediaImage, []string{stage4aURL("https", cnDynamicCDN, "/out/cn-default.png")}); err != nil {
		t.Fatalf("cn default with nil bypass_proxy should remain direct: %v", err)
	}
	if proxyTotalHits.Load() != beforeProxy {
		t.Fatalf("cn default with nil bypass_proxy must send 0 proxy requests, got %d", proxyTotalHits.Load()-beforeProxy)
	}

	falseVal := false
	forceProxyPersister := NewStagingPersisterWithOptions(
		staging.NewMemoryAssetStore(),
		func() string { return stage4aURL("http", "127.0.0.1:3426", "") },
		nil,
		MediaPersistOptions{
			KlingBypassProxy:       &falseVal,
			KlingExtraMediaDomains: []string{extraDomain},
			MaxAttempts:            1,
			klingLookup:            lookup,
			klingBaseDial:          baseDial,
			klingRootCAs:           rootPool,
		},
	)
	beforeCNForce := proxyConnectHits.Load()
	if _, err := forceProxyPersister(cnCtx, domain.MediaImage, []string{stage4aURL("https", cnDynamicCDN, "/out/cn-forced-proxy.png")}); err == nil {
		t.Fatal("cn with explicit bypass_proxy=false must route through ambient proxy")
	}
	if got := proxyConnectHits.Load() - beforeCNForce; got != 1 {
		t.Fatalf("cn with explicit bypass_proxy=false expected 1 proxy CONNECT hit, got %d", got)
	}

	proxyTotalHits.Store(0)
	proxyConnectHits.Store(0)

	bypassStore := staging.NewMemoryAssetStore()
	bypassPersister := NewStagingPersisterWithOptions(
		bypassStore,
		func() string { return stage4aURL("http", "127.0.0.1:3426", "") },
		nil,
		MediaPersistOptions{
			KlingBypassProxy:       &trueVal,
			KlingExtraMediaDomains: []string{extraDomain},
			MaxAttempts:            1,
			klingLookup:            lookup,
			klingBaseDial:          baseDial,
			klingRootCAs:           rootPool,
		},
	)

	for _, tc := range []struct {
		name string
		ctx  context.Context
		url  string
	}{
		{
			name: "cn_dynamic_cdn_bypass_true",
			ctx:  cnCtx,
			url:  stage4aURL("https", cnDynamicCDN, "/out/cn.png"),
		},
		{
			name: "global_dynamic_cdn_bypass_true",
			ctx:  globalCtx,
			url:  stage4aURL("https", globalCDN, "/out/global.png"),
		},
		{
			name: "smart_unprefixed_global_cdn_bypass_true",
			ctx:  smartCtx,
			url:  stage4aURL("https", globalCDN, "/out/smart.png"),
		},
		{
			name: "standalone_kling_ai_bypass_true",
			ctx:  context.Background(),
			url:  stage4aURL("https", glOfficial, "/out/kling-ai.png"),
		},
		{
			name: "standalone_klingai_com_bypass_true",
			ctx:  context.Background(),
			url:  stage4aURL("https", cnOfficial, "/out/klingai-com.png"),
		},
		{
			name: "standalone_extra_media_domain_bypass_true",
			ctx:  context.Background(),
			url:  stage4aURL("https", partnerExtra, "/out/extra.png"),
		},
	} {
		saved, err := bypassPersister(tc.ctx, domain.MediaImage, []string{tc.url})
		if err != nil {
			t.Fatalf("%s: expected media persistence to bypass proxy and succeed, got %v", tc.name, err)
		}
		if len(saved) != 1 || !strings.Contains(saved[0], "/v1/media/assets/ast_") {
			t.Fatalf("%s: unexpected saved asset URL %v", tc.name, saved)
		}
		id := saved[0][strings.LastIndex(saved[0], "/")+1:]
		loaded, err := bypassStore.Load(context.Background(), id)
		if err != nil || !bytes.Equal(loaded.Data, pngBytes) {
			t.Fatalf("%s: persisted PNG bytes mismatch (err=%v)", tc.name, err)
		}
	}

	runKlingTestPageBypassCheck(
		t,
		pngBytes,
		stage4aURL("https", cnDynamicCDN, "/testpage/cn.png"),
		stage4aURL("https", globalCDN, "/testpage/global.png"),
		[]string{extraDomain},
		lookup,
		baseDial,
		rootPool,
	)

	if gotTotal, gotConnect := proxyTotalHits.Load(), proxyConnectHits.Load(); gotTotal != 0 || gotConnect != 0 {
		t.Fatalf("explicit bypass_proxy=true must send 0 proxy requests across persister and testpage, got total=%d connect=%d", gotTotal, gotConnect)
	}
}

func runKlingTestPageBypassCheck(
	t *testing.T,
	pngBytes []byte,
	cnMediaURL string,
	globalMediaURL string,
	extraDomains []string,
	lookup mcpclient.LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	rootPool *x509.CertPool,
) {
	t.Helper()
	ctx := context.Background()
	tmpDir := t.TempDir()

	cnOriginHost := stage4aHost("klingai", "com")
	glOriginHost := stage4aHost("kling", "ai")

	mcpHandler := func(userID int, mediaURL string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			var req struct {
				ID     any            `json:"id"`
				Method string         `json:"method"`
				Params map[string]any `json:"params"`
			}
			_ = json.NewDecoder(r.Body).Decode(&req)
			switch req.Method {
			case "initialize":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-03-26",
						"capabilities":    map[string]any{"tools": map[string]any{}},
						"serverInfo":      map[string]any{"name": "mock-kling", "version": "1.0"},
					},
				})
			case "notifications/initialized":
				w.WriteHeader(http.StatusAccepted)
			case "tools/list":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"tools": []map[string]any{
							{"name": "who_am_i"},
							{"name": "query_membership_and_credits"},
							{"name": "query_tasks"},
							{"name": "text_to_image"},
						},
					},
				})
			case "tools/call":
				name, _ := req.Params["name"].(string)
				var payload map[string]any
				switch name {
				case "who_am_i":
					payload = map[string]any{
						"user": map[string]any{"userId": userID},
						"availableModels": map[string]any{
							"text_to_image": map[string]any{
								"defaultModel": "kling-image-v2",
								"models": []map[string]any{{
									"model": "kling-image-v2",
									"arguments": []map[string]any{
										{"name": "prompt", "required": true},
									},
								}},
							},
						},
					}
				case "query_membership_and_credits":
					payload = map[string]any{
						"userId":                 userID,
						"membershipType":         "PRO",
						"availableRemainCredits": 88.5,
					}
				case "text_to_image":
					payload = map[string]any{
						"generationId": "gen-img-1",
						"status":       "SUBMITTED",
					}
				case "query_tasks":
					payload = map[string]any{
						"generationId": "gen-img-1",
						"status":       "COMPLETED",
						"works": []map[string]any{{
							"contentType": "image",
							"status":      "COMPLETED",
							"url":         mediaURL,
						}},
					}
				default:
					payload = map[string]any{"ok": true}
				}
				raw, _ := json.Marshal(payload)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"jsonrpc": "2.0",
					"id":      req.ID,
					"result": map[string]any{
						"content": []map[string]any{{"type": "text", "text": string(raw)}},
					},
				})
			}
		}
	}

	_, cnMCP, _ := newEphemeralTLSMediaServer(t, []string{cnOriginHost}, mcpHandler(8101, cnMediaURL))
	_, glMCP, _ := newEphemeralTLSMediaServer(t, []string{glOriginHost}, mcpHandler(8102, globalMediaURL))

	mcpTr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if strings.HasPrefix(addr, cnOriginHost+":") {
				return cnMCP.DialContext(ctx, network, addr)
			}
			return glMCP.DialContext(ctx, network, addr)
		},
		TLSClientConfig: &tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: true,
		},
	}
	t.Cleanup(mcpTr.CloseIdleConnections)

	key := bytes.Repeat([]byte{0x42}, vault.AES256KeySize)
	v, err := vault.NewMemoryVault(key)
	if err != nil {
		t.Fatal(err)
	}

	saveAppKlingGrant(t, v, kling.RegionCN, "tp-cn", "8101", kling.GenerationScopes)
	saveAppKlingGrant(t, v, kling.RegionGlobal, "tp-gl", "8102", kling.GenerationScopes)

	trueVal := true
	assetStore := staging.NewMemoryAssetStore()
	provider, err := kling.NewProvider(ctx, kling.Config{
		Accounts: map[string]kling.AccountConfig{
			"tp-cn": {Region: kling.RegionCN},
			"tp-gl": {Region: kling.RegionGlobal},
		},
		Assets:            assetStore,
		Vault:             v,
		JournalPath:       filepath.Join(tmpDir, "kling.db"),
		Transport:         mcpTr,
		BypassProxy:       &trueVal,
		ExtraMediaDomains: extraDomains,
	})
	if err != nil {
		t.Fatalf("kling.NewProvider: %v", err)
	}
	t.Cleanup(func() { _ = provider.Close() })

	cfg := config.Config{
		DataDir: tmpDir,
		Providers: map[string]config.ProviderConfig{
			kling.ProviderName: {
				Enabled:           &trueVal,
				BypassProxy:       &trueVal,
				ExtraMediaDomains: extraDomains,
			},
		},
	}
	catalog, _, err := initKlingCatalog(cfg, []config.AccountConfig{
		{ID: "tp-cn", Provider: kling.ProviderName, Region: "cn", Enabled: true},
		{ID: "tp-gl", Provider: kling.ProviderName, Region: "global", Enabled: true},
	}, tmpDir)
	if err != nil {
		t.Fatalf("initKlingCatalog: %v", err)
	}
	catalog.attachRuntime(nil, provider)

	tpSvc := newKlingTestPageService(catalog, nil, assetStore, nil, &trueVal, extraDomains)
	tpSvc.mediaPersistBase = MediaPersistOptions{
		MaxAttempts:   1,
		klingLookup:   lookup,
		klingBaseDial: baseDial,
		klingRootCAs:  rootPool,
	}
	t.Cleanup(func() { _ = tpSvc.Close() })

	for _, accID := range []string{"tp-cn", "tp-gl"} {
		view, err := tpSvc.StartKlingTestGeneration(ctx, gateway.KlingTestGenerateInput{
			AccountID: accID,
			Kind:      domain.MediaImage,
			Model:     "kling-image-v2",
			Prompt:    "proxy bypass testpage verification",
		})
		if err != nil {
			t.Fatalf("StartKlingTestGeneration(%s): %v", accID, err)
		}

		deadline := time.Now().Add(10 * time.Second)
		var finalView gateway.KlingTestJobView
		for time.Now().Before(deadline) {
			cur, getErr := tpSvc.GetKlingTestJob(ctx, view.JobID)
			if getErr != nil {
				t.Fatalf("GetKlingTestJob(%s): %v", accID, getErr)
			}
			if cur.Status == "succeeded" || cur.Status == "failed" {
				finalView = cur
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		if finalView.Status != "succeeded" || len(finalView.Assets) != 1 {
			t.Fatalf("klingTestPageService(%s) status=%q err=%q assets=%+v", accID, finalView.Status, finalView.Error, finalView.Assets)
		}
		loaded, err := assetStore.Load(ctx, finalView.Assets[0].AssetID)
		if err != nil || !bytes.Equal(loaded.Data, pngBytes) {
			t.Fatalf("klingTestPageService(%s) persisted PNG mismatch (err=%v)", accID, err)
		}
	}
}
