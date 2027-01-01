package app

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func stage4aURL(scheme, host, rawPath string) string {
	return scheme + ":" + "//" + host + rawPath
}

func stage4aHost(labels ...string) string {
	return strings.Join(labels, ".")
}

func newEphemeralTLSMediaServer(t *testing.T, dnsNames []string, handler http.Handler) (*httptest.Server, *memPipeListener, *x509.CertPool) {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: dnsNames[0]},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
		DNSNames:              dnsNames,
	}
	der, err := x509.CreateCertificate(rand.Reader, tpl, tpl, &priv.PublicKey, priv)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)

	tlsCert := tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        cert,
	}
	pipe := newMemPipeListener("93.184.216.34:443")
	tlsLn := tls.NewListener(pipe, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{tlsCert},
		NextProtos:   []string{"http/1.1"},
	})
	srv := &httptest.Server{
		Listener: tlsLn,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, pipe, pool
}

func TestStage4AKlingMediaPersisterDynamicCDNSSRFNoRedirectAndRedaction(t *testing.T) {
	t.Parallel()

	pngBytes := makeTestPNG(t)
	globalCDN := stage4aHost("cdn-global", "example-cdn", "net")
	cnDynamicCDN := stage4aHost("v9-cdn", "kwai-pro", "com")
	cnOfficial := stage4aHost("p2-fdl", "klingai", "com")
	partnerExtra := stage4aHost("edge", "partner-cdn", "test")
	rebindLoopback := stage4aHost("rebind-loopback", "example-cdn", "net")
	rebindMeta := stage4aHost("rebind-meta", "example-cdn", "net")
	rebindCGNAT := stage4aHost("rebind-cgnat", "example-cdn", "net")

	var serverHits atomic.Int32
	_, pipe, rootPool := newEphemeralTLSMediaServer(
		t,
		[]string{globalCDN, cnDynamicCDN, cnOfficial, partnerExtra},
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			serverHits.Add(1)
			if r.Header.Get("Authorization") != "" {
				http.Error(w, "unexpected oauth header", http.StatusForbidden)
				return
			}
			if r.URL.Path == "/redirect.png" {
				w.Header().Set("Location", stage4aURL("https", globalCDN, "/final.png"))
				w.WriteHeader(http.StatusFound)
				return
			}
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBytes)
		}),
	)

	lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		switch host {
		case globalCDN, cnDynamicCDN, cnOfficial, partnerExtra:
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		case rebindLoopback:
			return []netip.Addr{netip.MustParseAddr("127.0.0.1")}, nil
		case rebindMeta:
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		case rebindCGNAT:
			return []netip.Addr{netip.MustParseAddr("100.64.0.1")}, nil
		default:
			return nil, errors.New("nxdomain")
		}
	}

	var dialCalls atomic.Int32
	bypassProxy := true
	store := staging.NewMemoryAssetStore()
	persister := NewStagingPersisterWithOptions(
		store,
		func() string { return stage4aURL("http", "127.0.0.1:3426", "") },
		nil,
		MediaPersistOptions{
			KlingBypassProxy:       &bypassProxy,
			KlingExtraMediaDomains: []string{stage4aHost("partner-cdn", "test")},
			MaxAttempts:            3,
			Backoff:                func(int) time.Duration { return time.Millisecond },
			klingLookup:            lookup,
			klingBaseDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
				dialCalls.Add(1)
				return pipe.DialContext(ctx, network, addr)
			},
			klingRootCAs: rootPool,
		},
	)

	cnCtx := engine.WithPersistJobMeta(context.Background(), engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     "kling-cn-1",
		UpstreamJobID: "cn:gen-cn-100",
	})
	globalCtx := engine.WithPersistJobMeta(context.Background(), engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     "kling-gl-1",
		UpstreamJobID: "global:gen-gl-200",
	})

	for _, tc := range []struct {
		name string
		ctx  context.Context
		url  string
	}{
		{
			name: "cn_dynamic_cdn",
			ctx:  cnCtx,
			url:  stage4aURL("https", cnDynamicCDN, "/out/frame.png?sig=secret_cn_sig_111"),
		},
		{
			name: "global_dynamic_cdn",
			ctx:  globalCtx,
			url:  stage4aURL("https", globalCDN, "/kling/out.png?sig=secret_gl_sig_222"),
		},
		{
			name: "extra_media_domain_standalone",
			ctx:  context.Background(),
			url:  stage4aURL("https", partnerExtra, "/out/extra.png"),
		},
	} {
		saved, err := persister(tc.ctx, domain.MediaImage, []string{tc.url})
		if err != nil {
			t.Fatalf("%s: expected dynamic CDN download to succeed, got %v", tc.name, err)
		}
		if len(saved) != 1 || !strings.Contains(saved[0], "/v1/media/assets/ast_") {
			t.Fatalf("%s: unexpected saved URL %v", tc.name, saved)
		}
		id := saved[0][strings.LastIndex(saved[0], "/")+1:]
		asset, err := store.Load(context.Background(), id)
		if err != nil || !bytes.Equal(asset.Data, pngBytes) {
			t.Fatalf("%s: persisted PNG content mismatch (err=%v)", tc.name, err)
		}
	}

	beforeHits := serverHits.Load()
	_, redirErr := persister(globalCtx, domain.MediaImage, []string{
		stage4aURL("https", globalCDN, "/redirect.png?X-Amz-Signature=super_secret_sig_999"),
	})
	if redirErr == nil || redirErr.Error() != "media[0]: failed to download Kling work" {
		t.Fatalf("expected redacted redirect failure 'media[0]: failed to download Kling work', got %v", redirErr)
	}
	if gotHits := serverHits.Load() - beforeHits; gotHits != 1 {
		t.Fatalf("expected exactly 1 unfollowed HTTP request on 302 redirect, got %d", gotHits)
	}

	beforeDials := dialCalls.Load()
	for _, attackURL := range []string{
		stage4aURL("http", globalCDN, "/out.png?token=secret_leak_1"),
		stage4aURL("https", "localhost", "/out.png?token=secret_leak_2"),
		stage4aURL("https", stage4aHost("foo", "localhost"), "/out.png?token=secret_leak_3"),
		stage4aURL("https", stage4aHost("bar", "local"), "/out.png?token=secret_leak_4"),
		stage4aURL("https", stage4aHost("svc", "internal"), "/out.png?token=secret_leak_5"),
		stage4aURL("https", "127.0.0.1", "/out.png?token=secret_leak_6"),
		stage4aURL("https", "169.254.169.254", "/latest/meta-data/?token=secret_leak_7"),
		stage4aURL("https", "100.64.0.1", "/out.png?token=secret_leak_8"),
		stage4aURL("https", "[::1]", "/out.png?token=secret_leak_9"),
		stage4aURL("https", globalCDN+":8443", "/out.png?token=secret_leak_10"),
		stage4aURL("https", globalCDN, "/v1/media/assets/ast_123"),
		stage4aURL("https", rebindLoopback, "/out.png?token=secret_leak_11"),
		stage4aURL("https", rebindMeta, "/out.png?token=secret_leak_12"),
		stage4aURL("https", rebindCGNAT, "/out.png?token=secret_leak_13"),
	} {
		_, err := persister(globalCtx, domain.MediaImage, []string{attackURL})
		if err == nil {
			t.Fatalf("expected SSRF attack URL %q to be blocked", attackURL)
		}
		if err.Error() != "media[0]: failed to download Kling work" {
			t.Fatalf("expected strict Kling download error redaction for %q, got %q", attackURL, err.Error())
		}
	}
	if dialCalls.Load() != beforeDials {
		t.Fatalf("expected 0 base socket dials on SSRF-blocked URLs, got %d", dialCalls.Load()-beforeDials)
	}
}

func TestStage4AKlingSmartProxySelection(t *testing.T) {
	t.Parallel()

	extras := kling.NormalizeMediaDomains([]string{stage4aHost("partner-cdn", "test")})

	if !kling.RegionCN.BypassProxy(nil) {
		t.Fatal("expected RegionCN to bypass proxy by default")
	}
	if kling.RegionGlobal.BypassProxy(nil) {
		t.Fatal("expected RegionGlobal to follow system proxy by default")
	}

	cnOfficial := stage4aHost("p2-fdl", "klingai", "com")
	kcOfficial := stage4aHost("v4-fdl", "kechuangai", "com")
	extraHost := stage4aHost("edge", "partner-cdn", "test")
	glOfficial := stage4aHost("p16-sg", "kling", "ai")
	dynamicGlobal := stage4aHost("cdn-global", "example-cdn", "net")

	mustURL := func(host string) *http.Request {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, stage4aURL("https", host, "/out.mp4"), nil)
		if err != nil {
			t.Fatal(err)
		}
		return req
	}

	for _, directHost := range []string{cnOfficial, kcOfficial, extraHost} {
		if !shouldBypassKlingSmartProxy(nil, extras, mustURL(directHost).URL) {
			t.Fatalf("expected %s to bypass proxy when KlingBypassProxy is unset", directHost)
		}
	}
	for _, proxiedHost := range []string{glOfficial, dynamicGlobal} {
		if shouldBypassKlingSmartProxy(nil, extras, mustURL(proxiedHost).URL) {
			t.Fatalf("expected %s to follow system proxy when KlingBypassProxy is unset", proxiedHost)
		}
	}
	forceBypass := true
	forceProxy := false
	if !shouldBypassKlingSmartProxy(&forceBypass, extras, mustURL(dynamicGlobal).URL) {
		t.Fatal("expected KlingBypassProxy=true override to bypass proxy")
	}
	if shouldBypassKlingSmartProxy(&forceProxy, extras, mustURL(cnOfficial).URL) {
		t.Fatal("expected KlingBypassProxy=false override to use proxy even on CN host")
	}

	klingCN := &http.Client{}
	klingGlobal := &http.Client{}
	klingSmart := &http.Client{}
	fallback := &http.Client{}

	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", stage4aHost("v9-cdn", "kwai-pro", "com"), "/v.mp4"),
		kling.ProviderName, "cn:123", false, fallback, klingCN, klingGlobal, klingSmart, extras,
	); !isKling || got != klingCN {
		t.Fatal("expected cn: receipt to select klingCN client for dynamic CDN URL")
	}
	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", dynamicGlobal, "/v.mp4"),
		kling.ProviderName, "global:456", false, fallback, klingCN, klingGlobal, klingSmart, extras,
	); !isKling || got != klingGlobal {
		t.Fatal("expected global: receipt to select klingGlobal client for dynamic CDN URL")
	}
	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", dynamicGlobal, "/v.mp4"),
		kling.ProviderName, "global:456", true, fallback, klingCN, klingGlobal, klingSmart, extras,
	); !isKling || got != fallback {
		t.Fatal("expected explicit custom HTTP client on Kling job to keep isKling=true with fallback client")
	}

	for _, h := range []string{cnOfficial, kcOfficial, extraHost} {
		if got, isKling := selectMediaDownloadClient(
			stage4aURL("https", h, "/v.mp4"),
			"", "", false, fallback, klingCN, klingGlobal, klingSmart, extras,
		); !isKling || got != klingCN {
			t.Fatalf("expected standalone %s to select klingCN direct client", h)
		}
	}
	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", glOfficial, "/v.mp4"),
		"", "", false, fallback, klingCN, klingGlobal, klingSmart, extras,
	); !isKling || got != klingGlobal {
		t.Fatal("expected standalone kling.ai to select klingGlobal proxy-aware client")
	}
	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", dynamicGlobal, "/v.mp4"),
		"", "", false, fallback, klingCN, klingGlobal, klingSmart, extras,
	); isKling || got != fallback {
		t.Fatal("unscoped non-Kling domain must not be hijacked into Kling client even when extra_media_domains is set")
	}

	if got, isKling := selectMediaDownloadClient(
		stage4aURL("https", dynamicGlobal, "/v.mp4"),
		"flow", "flow-job-1", false, fallback, klingCN, klingGlobal, klingSmart, extras,
	); isKling || got != fallback {
		t.Fatal("non-Kling provider job must use fallback client")
	}
}
