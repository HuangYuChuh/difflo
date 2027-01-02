package mcpclient

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

func proxyTestHost(labels ...string) string {
	return strings.Join(labels, ".")
}

func TestProxyFromEnvironmentDynamicEnvAndNoProxyRules(t *testing.T) {
	// Prime stdlib http.ProxyFromEnvironment first to verify mcpclient.ProxyFromEnvironment
	// does not rely on stdlib's process-wide sync.Once cache.
	primeReq, err := http.NewRequest(http.MethodGet, testURL("https", proxyTestHost("cdn", "prime", "test"), "/asset.png"), nil)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = http.ProxyFromEnvironment(primeReq)

	t.Setenv("HTTP_PROXY", "")
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("http_proxy", "")
	t.Setenv("https_proxy", "")
	t.Setenv("NO_PROXY", "")
	t.Setenv("no_proxy", "")
	t.Setenv("REQUEST_METHOD", "")

	if got, err := ProxyFromEnvironment(primeReq); err != nil || got != nil {
		t.Fatalf("expected nil proxy when env unset, got (%v, %v)", got, err)
	}

	// Dynamic update via t.Setenv must take effect immediately.
	proxyA := testURL("http", "127.0.0.1:17890", "")
	proxyB := testURL("http", "127.0.0.1:17891", "")
	t.Setenv("HTTPS_PROXY", proxyA)
	got, err := ProxyFromEnvironment(primeReq)
	if err != nil || got == nil || got.Host != "127.0.0.1:17890" {
		t.Fatalf("expected dynamic HTTPS_PROXY %s, got (%v, %v)", proxyA, got, err)
	}

	// Lowercase fallback and scheme-less host:port parsing.
	t.Setenv("HTTPS_PROXY", "")
	t.Setenv("https_proxy", "127.0.0.1:17891")
	got, err = ProxyFromEnvironment(primeReq)
	if err != nil || got == nil || got.String() != proxyB {
		t.Fatalf("expected lowercase scheme-less https_proxy %s, got (%v, %v)", proxyB, got, err)
	}

	// Loopback destinations always bypass proxy even when NO_PROXY is empty.
	for _, loopHost := range []string{"localhost", "localhost:8787", "127.0.0.1:8787", "127.0.0.2:9000", "[::1]:8787"} {
		req, reqErr := http.NewRequest(http.MethodGet, testURL("https", loopHost, "/healthz"), nil)
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		if p, pErr := ProxyFromEnvironment(req); pErr != nil || p != nil {
			t.Fatalf("loopback target %s must bypass proxy, got (%v, %v)", loopHost, p, pErr)
		}
	}

	// NO_PROXY domain, leading-dot subdomain, wildcard subdomain, port-scoped rule, IP, and CIDR.
	t.Setenv("NO_PROXY", strings.Join([]string{
		proxyTestHost("direct", "test"),
		"." + proxyTestHost("subonly", "test"),
		"*." + proxyTestHost("wild", "test"),
		proxyTestHost("ported", "test") + ":8443",
		"198.51.100.10",
		"203.0.113.0/24",
	}, ", "))

	for _, bypassedTarget := range []string{
		proxyTestHost("direct", "test"),
		proxyTestHost("a", "direct", "test"),
		proxyTestHost("a", "subonly", "test"),
		proxyTestHost("b", "wild", "test"),
		proxyTestHost("ported", "test") + ":8443",
		"198.51.100.10",
		"203.0.113.42",
	} {
		req, reqErr := http.NewRequest(http.MethodGet, testURL("https", bypassedTarget, "/x"), nil)
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		if p, pErr := ProxyFromEnvironment(req); pErr != nil || p != nil {
			t.Fatalf("NO_PROXY target %s should bypass proxy, got (%v, %v)", bypassedTarget, p, pErr)
		}
	}

	for _, proxiedTarget := range []string{
		proxyTestHost("subonly", "test"),
		proxyTestHost("wild", "test"),
		proxyTestHost("ported", "test") + ":443",
		"198.51.100.11",
		proxyTestHost("other", "test"),
	} {
		req, reqErr := http.NewRequest(http.MethodGet, testURL("https", proxiedTarget, "/x"), nil)
		if reqErr != nil {
			t.Fatal(reqErr)
		}
		if p, pErr := ProxyFromEnvironment(req); pErr != nil || p == nil || p.Host != "127.0.0.1:17891" {
			t.Fatalf("non-matching target %s should use proxy, got (%v, %v)", proxiedTarget, p, pErr)
		}
	}

	// NO_PROXY="*" disables proxying for all targets.
	t.Setenv("NO_PROXY", "*")
	if p, pErr := ProxyFromEnvironment(primeReq); pErr != nil || p != nil {
		t.Fatalf("NO_PROXY=* should bypass proxy, got (%v, %v)", p, pErr)
	}
	t.Setenv("NO_PROXY", "")

	// CGI REQUEST_METHOD guard rejects HTTP_PROXY for http:// while keeping HTTPS_PROXY unaffected.
	t.Setenv("HTTP_PROXY", proxyA)
	t.Setenv("REQUEST_METHOD", "GET")
	httpReq, err := http.NewRequest(http.MethodGet, testURL("http", proxyTestHost("plain", "test"), "/a"), nil)
	if err != nil {
		t.Fatal(err)
	}
	if p, pErr := ProxyFromEnvironment(httpReq); pErr == nil || p != nil {
		t.Fatalf("expected CGI REQUEST_METHOD guard error for HTTP_PROXY, got (%v, %v)", p, pErr)
	}
	if p, pErr := ProxyFromEnvironment(primeReq); pErr != nil || p == nil {
		t.Fatalf("HTTPS_PROXY should remain valid when REQUEST_METHOD is set, got (%v, %v)", p, pErr)
	}

	// Whitespace-only HTTP_PROXY must fall through cleanly without triggering CGI error.
	t.Setenv("HTTP_PROXY", "   \t  ")
	t.Setenv("http_proxy", "")
	if p, pErr := ProxyFromEnvironment(httpReq); pErr != nil || p != nil {
		t.Fatalf("expected whitespace-only HTTP_PROXY to bypass CGI error and return nil, got (%v, %v)", p, pErr)
	}
	// Whitespace-only uppercase HTTPS_PROXY must fall through to lowercase https_proxy.
	t.Setenv("HTTPS_PROXY", "  \t ")
	t.Setenv("https_proxy", proxyB)
	if p, pErr := ProxyFromEnvironment(primeReq); pErr != nil || p == nil || p.String() != proxyB {
		t.Fatalf("expected whitespace-only HTTPS_PROXY to fall through to %s, got (%v, %v)", proxyB, p, pErr)
	}

	// Values already containing "://" that fail parsing or have an empty host must return an error
	// instead of synthesizing a bogus host via scheme prefixing.
	t.Setenv("REQUEST_METHOD", "")
	schemeDelim := "://"
	for _, badProxy := range []string{"http" + schemeDelim, "https" + schemeDelim, "socks5" + schemeDelim + "/nohost", "http" + schemeDelim + "[::1"} {
		t.Setenv("HTTPS_PROXY", badProxy)
		if p, pErr := ProxyFromEnvironment(primeReq); pErr == nil || p != nil {
			t.Fatalf("expected error for malformed proxy %q with scheme delimiter, got (%v, %v)", badProxy, p, pErr)
		}
	}
}

func TestDirectTransportsSetNilProxyField(t *testing.T) {
	t.Parallel()

	directHTTP := NewHTTPClient(5*time.Second, true)
	tr1, ok := directHTTP.Transport.(*http.Transport)
	if !ok || tr1.Proxy != nil {
		t.Fatalf("NewHTTPClient(bypassProxy=true) must use *http.Transport with Proxy == nil, got %#v", directHTTP.Transport)
	}

	directMedia := NewDirectSafeMediaHTTPClient(5*time.Second, nil)
	tr2, ok := directMedia.Transport.(*http.Transport)
	if !ok || tr2.Proxy != nil {
		t.Fatalf("NewDirectSafeMediaHTTPClient must use *http.Transport with Proxy == nil, got %#v", directMedia.Transport)
	}
}
