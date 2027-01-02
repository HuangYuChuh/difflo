package mcpclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

const darwinSystemCertBundlePath = "/etc/ssl/cert.pem"

// ErrBlockedDestinationIP 表示目标主机解析到了被安全策略拦截的私网、回环或保留地址。
var ErrBlockedDestinationIP = errors.New("mcpclient: blocked private or loopback destination ip")

// LookupNetIPFunc 允许在测试中注入无外网 DNS 解析器。
type LookupNetIPFunc func(ctx context.Context, network, host string) ([]netip.Addr, error)

var (
	cgnatPrefix          = netip.MustParsePrefix("100.64.0.0/10")
	ietfProtocolV4Prefix = netip.MustParsePrefix("192.0.0.0/24")
	testNet1V4Prefix     = netip.MustParsePrefix("192.0.2.0/24")
	sixToFourRelayV4     = netip.MustParsePrefix("192.88.99.0/24")
	benchmarkV4Prefix    = netip.MustParsePrefix("198.18.0.0/15")
	testNet2V4Prefix     = netip.MustParsePrefix("198.51.100.0/24")
	testNet3V4Prefix     = netip.MustParsePrefix("203.0.113.0/24")
	thisNetV4Prefix      = netip.MustParsePrefix("0.0.0.0/8")
	reservedV4Prefix     = netip.MustParsePrefix("240.0.0.0/4")

	v4CompatV6Prefix  = netip.MustParsePrefix("::/96")
	nat64WellKnownV6  = netip.MustParsePrefix("64:ff9b::/96")
	nat64LocalUseV6   = netip.MustParsePrefix("64:ff9b:1::/48")
	discardOnlyV6     = netip.MustParsePrefix("100::/64")
	teredov6Prefix    = netip.MustParsePrefix("2001::/32")
	benchmarkV6Prefix = netip.MustParsePrefix("2001:2::/48")
	orchidV1V6Prefix  = netip.MustParsePrefix("2001:10::/28")
	orchidV2V6Prefix  = netip.MustParsePrefix("2001:20::/28")
	docV6Prefix       = netip.MustParsePrefix("2001:db8::/32")
	sixToFourV6Prefix = netip.MustParsePrefix("2002::/16")
	siteLocalDeprecV6 = netip.MustParsePrefix("fec0::/10")
)

var loadFallbackRootPool = sync.OnceValues(func() (*x509.CertPool, error) {
	return loadPEMRootPoolFromFiles(
		strings.TrimSpace(os.Getenv("SSL_CERT_FILE")),
		darwinSystemCertBundlePath,
	)
})

func loadPEMRootPoolFromFiles(paths ...string) (*x509.CertPool, error) {
	for _, p := range paths {
		cleaned := strings.TrimSpace(p)
		if cleaned == "" {
			continue
		}
		pemBytes, err := os.ReadFile(cleaned)
		if err != nil || len(pemBytes) == 0 {
			continue
		}
		pool := x509.NewCertPool()
		if pool.AppendCertsFromPEM(pemBytes) {
			return pool, nil
		}
	}
	return nil, errors.New("mcpclient tls: no readable PEM root certificate bundle")
}

// NewHTTPClient 构造通用官方端点 HTTP 客户端；bypassProxy 为 true 时跳过系统代理直连。
func NewHTTPClient(timeout time.Duration, bypassProxy bool) *http.Client {
	return &http.Client{
		Timeout: timeout,
		Transport: newHTTPTransport(transportConfig{
			bypassProxy: bypassProxy,
		}),
	}
}

// NewDirectSafeMediaHTTPClient 构造强制直连（Transport.Proxy = nil）且带 DNS 私网/回环 IP 拦截与重定向校验的媒体传输客户端。
func NewDirectSafeMediaHTTPClient(
	timeout time.Duration,
	checkRedirect func(req *http.Request, via []*http.Request) error,
) *http.Client {
	return NewDirectSafeMediaHTTPClientWithDialer(timeout, checkRedirect, nil, nil, nil)
}

// NewDirectSafeMediaHTTPClientWithDialer 构造强制直连（Transport.Proxy = nil）且允许在测试中注入拨号器与根证书池的安全媒体传输客户端。
func NewDirectSafeMediaHTTPClientWithDialer(
	timeout time.Duration,
	checkRedirect func(req *http.Request, via []*http.Request) error,
	lookup LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	rootCAs *x509.CertPool,
) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: checkRedirect,
		Transport: newHTTPTransport(transportConfig{
			bypassProxy:    true,
			blockPrivateIP: true,
			lookup:         lookup,
			baseDial:       baseDial,
			rootCAs:        rootCAs,
		}),
	}
}

// NewSafeMediaHTTPClient 构造带 DNS 私网/回环 IP 拦截、按主机跳过代理与重定向校验的媒体传输客户端。
func NewSafeMediaHTTPClient(
	timeout time.Duration,
	bypassProxyFn func(*url.URL) bool,
	checkRedirect func(req *http.Request, via []*http.Request) error,
) *http.Client {
	return NewSafeMediaHTTPClientWithDialer(timeout, bypassProxyFn, checkRedirect, nil, nil, nil)
}

// NewSafeMediaHTTPClientWithDialer 构造允许在离线测试中注入自定义 DNS 解析器、底层拨号器与根证书池的安全媒体传输客户端。
func NewSafeMediaHTTPClientWithDialer(
	timeout time.Duration,
	bypassProxyFn func(*url.URL) bool,
	checkRedirect func(req *http.Request, via []*http.Request) error,
	lookup LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
	rootCAs *x509.CertPool,
) *http.Client {
	return &http.Client{
		Timeout:       timeout,
		CheckRedirect: checkRedirect,
		Transport: newSafeMediaRoundTripper(transportConfig{
			bypassProxyFn:  bypassProxyFn,
			blockPrivateIP: true,
			lookup:         lookup,
			baseDial:       baseDial,
			rootCAs:        rootCAs,
		}),
	}
}

func validateURLDestination(ctx context.Context, lookup LookupNetIPFunc, u *url.URL) error {
	if u == nil {
		return fmt.Errorf("mcpclient: nil request url")
	}
	host := strings.Trim(strings.TrimSpace(u.Hostname()), "[]")
	if host == "" {
		return fmt.Errorf("mcpclient: empty request host in %q", u.String())
	}
	if literalIP, err := netip.ParseAddr(host); err == nil {
		if IsBlockedDestinationIP(literalIP) {
			return fmt.Errorf("%w: %s", ErrBlockedDestinationIP, literalIP.String())
		}
		return nil
	}
	if lookup == nil {
		lookup = net.DefaultResolver.LookupNetIP
	}
	ips, err := lookup(ctx, "ip", host)
	if err != nil {
		return err
	}
	if len(ips) == 0 {
		return fmt.Errorf("mcpclient: dns lookup returned no addresses for %q", host)
	}
	for _, ip := range ips {
		if IsBlockedDestinationIP(ip) {
			return fmt.Errorf("%w: %s resolved to %s", ErrBlockedDestinationIP, host, ip.String())
		}
	}
	return nil
}

type safeMediaRoundTripper struct {
	proxyFn func(*http.Request) (*url.URL, error)
	lookup  LookupNetIPFunc
	direct  *http.Transport
	proxied *http.Transport
}

type selectedProxyKey struct{}

func (rt *safeMediaRoundTripper) CloseIdleConnections() {
	if rt.direct != nil {
		rt.direct.CloseIdleConnections()
	}
	if rt.proxied != nil {
		rt.proxied.CloseIdleConnections()
	}
}

func (rt *safeMediaRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, fmt.Errorf("mcpclient: nil request or url")
	}
	if err := validateURLDestination(req.Context(), rt.lookup, req.URL); err != nil {
		return nil, err
	}
	if rt.proxyFn != nil {
		proxyURL, err := rt.proxyFn(req)
		if err != nil {
			return nil, err
		}
		if proxyURL != nil {
			ctx := context.WithValue(req.Context(), selectedProxyKey{}, proxyURL)
			return rt.proxied.RoundTrip(req.WithContext(ctx))
		}
	}
	return rt.direct.RoundTrip(req)
}

func newSafeMediaRoundTripper(cfg transportConfig) http.RoundTripper {
	directCfg := cfg
	directCfg.bypassProxy = true
	directCfg.bypassProxyFn = nil
	directCfg.blockPrivateIP = true
	direct := newHTTPTransport(directCfg)
	if cfg.bypassProxy {
		return direct
	}

	proxyFn := resolveProxyFunc(cfg)
	proxiedCfg := cfg
	proxiedCfg.bypassProxy = false
	proxiedCfg.blockPrivateIP = false
	proxied := newHTTPTransport(proxiedCfg)
	// 只用本次已选定的代理，防止第二次路由判断把请求送入不校验 IP 的直连路径。
	proxied.Proxy = func(req *http.Request) (*url.URL, error) {
		proxy, ok := req.Context().Value(selectedProxyKey{}).(*url.URL)
		if !ok || proxy == nil {
			return nil, errors.New("mcpclient: missing selected proxy")
		}
		return proxy, nil
	}

	return &safeMediaRoundTripper{
		proxyFn: proxyFn,
		lookup:  cfg.lookup,
		direct:  direct,
		proxied: proxied,
	}
}

func resolveProxyFunc(cfg transportConfig) func(*http.Request) (*url.URL, error) {
	switch {
	case cfg.bypassProxy:
		return nil
	case cfg.bypassProxyFn != nil:
		return func(req *http.Request) (*url.URL, error) {
			if req != nil && req.URL != nil && cfg.bypassProxyFn(req.URL) {
				return nil, nil
			}
			return ProxyFromEnvironment(req)
		}
	default:
		return ProxyFromEnvironment
	}
}

// NewSafeDialContext 包装底层拨号函数，在建立连接前解析主机并拦截全部私网、回环、链路本地与保留 IP。
func NewSafeDialContext(
	lookup LookupNetIPFunc,
	baseDial func(ctx context.Context, network, addr string) (net.Conn, error),
) func(ctx context.Context, network, addr string) (net.Conn, error) {
	if lookup == nil {
		lookup = net.DefaultResolver.LookupNetIP
	}
	if baseDial == nil {
		d := &net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}
		baseDial = d.DialContext
	}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || strings.TrimSpace(host) == "" || strings.TrimSpace(port) == "" {
			return nil, fmt.Errorf("mcpclient: invalid dial address %q", addr)
		}
		cleanHost := strings.Trim(strings.TrimSpace(host), "[]")
		if literalIP, parseErr := netip.ParseAddr(cleanHost); parseErr == nil {
			if IsBlockedDestinationIP(literalIP) {
				return nil, fmt.Errorf("%w: %s", ErrBlockedDestinationIP, literalIP.String())
			}
			return baseDial(ctx, network, net.JoinHostPort(literalIP.Unmap().String(), port))
		}

		ips, err := lookup(ctx, "ip", cleanHost)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("mcpclient: dns lookup returned no addresses for %q", cleanHost)
		}
		for _, ip := range ips {
			if IsBlockedDestinationIP(ip) {
				return nil, fmt.Errorf("%w: %s resolved to %s", ErrBlockedDestinationIP, cleanHost, ip.String())
			}
		}

		var lastErr error
		for _, ip := range ips {
			target := net.JoinHostPort(ip.Unmap().String(), port)
			conn, dialErr := baseDial(ctx, network, target)
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		return nil, lastErr
	}
}

// IsBlockedDestinationIP 判断目标 IP 是否属于回环、私网、链路本地、CGNAT、多播或未指定保留地址。
func IsBlockedDestinationIP(addr netip.Addr) bool {
	if !addr.IsValid() || addr.Zone() != "" {
		return true
	}
	ip := addr.Unmap()
	if ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified() {
		return true
	}
	if ip.Is4() {
		return cgnatPrefix.Contains(ip) ||
			ietfProtocolV4Prefix.Contains(ip) ||
			testNet1V4Prefix.Contains(ip) ||
			sixToFourRelayV4.Contains(ip) ||
			benchmarkV4Prefix.Contains(ip) ||
			testNet2V4Prefix.Contains(ip) ||
			testNet3V4Prefix.Contains(ip) ||
			thisNetV4Prefix.Contains(ip) ||
			reservedV4Prefix.Contains(ip)
	}
	return v4CompatV6Prefix.Contains(ip) ||
		nat64WellKnownV6.Contains(ip) ||
		nat64LocalUseV6.Contains(ip) ||
		discardOnlyV6.Contains(ip) ||
		teredov6Prefix.Contains(ip) ||
		benchmarkV6Prefix.Contains(ip) ||
		orchidV1V6Prefix.Contains(ip) ||
		orchidV2V6Prefix.Contains(ip) ||
		docV6Prefix.Contains(ip) ||
		sixToFourV6Prefix.Contains(ip) ||
		siteLocalDeprecV6.Contains(ip)
}

type transportConfig struct {
	bypassProxy    bool
	bypassProxyFn  func(*url.URL) bool
	blockPrivateIP bool
	lookup         LookupNetIPFunc
	baseDial       func(ctx context.Context, network, addr string) (net.Conn, error)
	rootCAs        *x509.CertPool
}

func newHTTPTransport(cfg transportConfig) *http.Transport {
	var tr *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		tr = base.Clone()
	} else {
		tr = &http.Transport{}
	}
	if cfg.rootCAs != nil {
		if tr.TLSClientConfig != nil {
			tr.TLSClientConfig = tr.TLSClientConfig.Clone()
		} else {
			tr.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tr.TLSClientConfig.RootCAs = cfg.rootCAs
	}

	tr.Proxy = resolveProxyFunc(cfg)

	netDialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
	}
	rawDial := cfg.baseDial
	if rawDial == nil {
		rawDial = netDialer.DialContext
	}
	if cfg.blockPrivateIP {
		tr.DialContext = NewSafeDialContext(cfg.lookup, rawDial)
	} else if cfg.baseDial != nil {
		tr.DialContext = cfg.baseDial
	}

	if runtime.GOOS != "darwin" {
		return tr
	}

	baseTLS := tr.TLSClientConfig
	tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			host = addr
		}

		var tlsCfg *tls.Config
		if baseTLS != nil {
			tlsCfg = baseTLS.Clone()
		} else {
			tlsCfg = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		if tlsCfg.MinVersion < tls.VersionTLS12 {
			tlsCfg.MinVersion = tls.VersionTLS12
		}
		if tlsCfg.ServerName == "" {
			tlsCfg.ServerName = strings.Trim(host, "[]")
		}
		if len(tlsCfg.NextProtos) == 0 {
			tlsCfg.NextProtos = []string{"http/1.1"}
		}

		dialTLS := func(c *tls.Config) (net.Conn, error) {
			dialCtx := ctx
			if tr.TLSHandshakeTimeout > 0 {
				var cancel context.CancelFunc
				dialCtx, cancel = context.WithTimeout(ctx, tr.TLSHandshakeTimeout)
				defer cancel()
			}
			dialFn := tr.DialContext
			if dialFn == nil {
				dialFn = netDialer.DialContext
			}
			rawConn, err := dialFn(dialCtx, network, addr)
			if err != nil {
				return nil, err
			}
			tlsConn := tls.Client(rawConn, c)
			if err := tlsConn.HandshakeContext(dialCtx); err != nil {
				_ = rawConn.Close()
				return nil, err
			}
			return tlsConn, nil
		}

		conn, err := dialTLS(tlsCfg)
		if err == nil || !IsDarwinSecTrustSandboxError(err) {
			return conn, err
		}

		pool, poolErr := loadFallbackRootPool()
		if poolErr != nil || pool == nil {
			return nil, err
		}
		fallbackCfg := tlsCfg.Clone()
		fallbackCfg.RootCAs = pool
		return dialTLS(fallbackCfg)
	}
	return tr
}

// IsDarwinSecTrustSandboxError 判断错误是否为 macOS Seatbelt 沙盒拦截 SecTrustEvaluateWithError 的 OSStatus -26276。
func IsDarwinSecTrustSandboxError(err error) bool {
	if err == nil {
		return false
	}
	var certErr *tls.CertificateVerificationError
	if !errors.As(err, &certErr) {
		return false
	}
	return strings.Contains(certErr.Error(), "OSStatus -26276")
}
