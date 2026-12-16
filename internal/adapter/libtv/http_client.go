package libtv

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"
)

const darwinSystemCertBundlePath = "/etc/ssl/cert.pem"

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
	return nil, errors.New("libtv tls: no readable PEM root certificate bundle")
}

func newDefaultHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: newDefaultHTTPTransport(),
	}
}

func newDefaultHTTPTransport() http.RoundTripper {
	base, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return http.DefaultTransport
	}
	tr := base.Clone()
	if runtime.GOOS != "darwin" {
		return tr
	}

	netDialer := &net.Dialer{
		Timeout:   30 * time.Second,
		KeepAlive: 30 * time.Second,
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
			tlsCfg.ServerName = host
		}
		if len(tlsCfg.NextProtos) == 0 {
			tlsCfg.NextProtos = []string{"http/1.1"}
		}

		dialTLS := func(cfg *tls.Config) (net.Conn, error) {
			dialCtx := ctx
			if tr.TLSHandshakeTimeout > 0 {
				var cancel context.CancelFunc
				dialCtx, cancel = context.WithTimeout(ctx, tr.TLSHandshakeTimeout)
				defer cancel()
			}
			return (&tls.Dialer{NetDialer: netDialer, Config: cfg}).DialContext(dialCtx, network, addr)
		}

		conn, err := dialTLS(tlsCfg)
		if err == nil || !isDarwinSecTrustSandboxError(err) {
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

func isDarwinSecTrustSandboxError(err error) bool {
	if err == nil {
		return false
	}
	var certErr *tls.CertificateVerificationError
	if !errors.As(err, &certErr) {
		return false
	}
	return strings.Contains(certErr.Error(), "OSStatus -26276")
}
