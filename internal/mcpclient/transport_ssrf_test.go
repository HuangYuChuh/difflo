package mcpclient

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"testing"
	"time"
)

func TestIsBlockedDestinationIPComprehensive(t *testing.T) {
	t.Parallel()

	if !IsBlockedDestinationIP(netip.Addr{}) {
		t.Fatal("zero invalid netip.Addr must be blocked")
	}

	blocked := []string{
		"0.0.0.0",
		"0.255.255.255",
		"10.0.0.1",
		"10.255.255.254",
		"100.64.0.1",
		"100.127.255.254",
		"127.0.0.1",
		"127.255.255.254",
		"169.254.0.1",
		"169.254.169.254",
		"172.16.0.1",
		"172.31.255.254",
		"192.0.0.1",
		"192.0.2.1",
		"192.88.99.1",
		"192.168.0.1",
		"192.168.255.254",
		"198.18.0.1",
		"198.19.255.254",
		"198.51.100.1",
		"203.0.113.1",
		"224.0.0.1",
		"239.255.255.250",
		"240.0.0.1",
		"255.255.255.255",
		"::",
		"::1",
		"::127.0.0.1",
		"::ffff:127.0.0.1",
		"::ffff:10.0.0.1",
		"::ffff:100.64.0.1",
		"::ffff:169.254.169.254",
		"64:ff9b::7f00:1",
		"64:ff9b:1::1",
		"100::1",
		"2001::1",
		"2001:2::1",
		"2001:10::1",
		"2001:20::1",
		"2001:db8::1",
		"2002:7f00:1::1",
		"fc00::1",
		"fd12:3456:789a::1",
		"fe80::1",
		"fe80::1%lo0",
		"fec0::1",
		"ff02::1",
	}
	for _, raw := range blocked {
		ip := netip.MustParseAddr(raw)
		if !IsBlockedDestinationIP(ip) {
			t.Errorf("expected IP %q to be blocked by IsBlockedDestinationIP", raw)
		}
	}

	allowed := []string{
		"1.1.1.1",
		"8.8.8.8",
		"93.184.216.34",
		"100.63.255.254",
		"100.128.0.1",
		"172.15.255.254",
		"172.32.0.1",
		"2606:4700:4700::1111",
		"2001:4860:4860::8888",
	}
	for _, raw := range allowed {
		ip := netip.MustParseAddr(raw)
		if IsBlockedDestinationIP(ip) {
			t.Errorf("expected public IP %q to be allowed by IsBlockedDestinationIP", raw)
		}
	}
}

func TestSafeMediaClientNoRedirectsAndDialTimeSSRFBlock(t *testing.T) {
	t.Parallel()

	ln := newMemListener("93.184.216.34:80")
	srv := &httptest.Server{
		Listener: ln,
		Config: &http.Server{
			Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "" {
					http.Error(w, "leaked auth header", http.StatusForbidden)
					return
				}
				if r.URL.Path == "/redirect" {
					w.Header().Set("Location", testURL("http", "169.254.169.254", "/latest/meta-data/"))
					w.WriteHeader(http.StatusFound)
					return
				}
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "ok-media")
			}),
		},
	}
	srv.Start()
	t.Cleanup(srv.Close)

	lookup := func(_ context.Context, _, host string) ([]netip.Addr, error) {
		switch host {
		case "cdn.example-public.net":
			return []netip.Addr{netip.MustParseAddr("93.184.216.34")}, nil
		case "rebind-cgnat.example-public.net":
			return []netip.Addr{netip.MustParseAddr("100.64.0.1")}, nil
		case "rebind-meta.example-public.net":
			return []netip.Addr{netip.MustParseAddr("169.254.169.254")}, nil
		default:
			return nil, errors.New("nxdomain")
		}
	}

	rt := newSafeMediaRoundTripper(transportConfig{
		bypassProxyFn:  func(*url.URL) bool { return true },
		blockPrivateIP: true,
		lookup:         lookup,
		baseDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			return ln.DialContext(ctx, network, addr)
		},
	})
	client := &http.Client{
		Timeout:       5 * time.Second,
		Transport:     rt,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}

	resp, err := client.Get(testURL("http", "cdn.example-public.net", "/out.mp4"))
	if err != nil {
		t.Fatalf("expected public CDN request to succeed, got %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || string(body) != "ok-media" {
		t.Fatalf("unexpected response: status=%d body=%q", resp.StatusCode, string(body))
	}

	redirResp, err := client.Get(testURL("http", "cdn.example-public.net", "/redirect"))
	if err != nil {
		t.Fatalf("expected ErrUseLastResponse to return 302 without following redirect, got %v", err)
	}
	_ = redirResp.Body.Close()
	if redirResp.StatusCode != http.StatusFound {
		t.Fatalf("expected status 302 unfollowed, got %d", redirResp.StatusCode)
	}

	for _, badHost := range []string{"rebind-cgnat.example-public.net", "rebind-meta.example-public.net"} {
		if r, bErr := client.Get(testURL("http", badHost, "/out.mp4")); !errors.Is(bErr, ErrBlockedDestinationIP) {
			if r != nil {
				_ = r.Body.Close()
			}
			t.Fatalf("expected ErrBlockedDestinationIP for %s, got %v", badHost, bErr)
		}
	}
}
