package mcpclient

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
)

var defaultSchemePorts = map[string]string{
	"http":    "80",
	"https":   "443",
	"socks5":  "1080",
	"socks5h": "1080",
}

// ProxyFromEnvironment resolves the proxy URL for req dynamically from current
// process environment variables (HTTP_PROXY, HTTPS_PROXY, NO_PROXY and lowercase
// variants) without process-lifetime sync.Once caching.
func ProxyFromEnvironment(req *http.Request) (*url.URL, error) {
	if req == nil || req.URL == nil {
		return nil, errors.New("mcpclient: nil request or url")
	}

	scheme := strings.ToLower(strings.TrimSpace(req.URL.Scheme))
	var rawProxy string
	switch scheme {
	case "https":
		rawProxy = lookupFirstNonEmptyEnv("HTTPS_PROXY", "https_proxy")
	case "http":
		rawProxy = lookupFirstNonEmptyEnv("HTTP_PROXY", "http_proxy")
		if rawProxy != "" && os.Getenv("REQUEST_METHOD") != "" {
			return nil, errors.New("refusing to use HTTP_PROXY value in CGI environment")
		}
	default:
		return nil, nil
	}

	if strings.TrimSpace(rawProxy) == "" {
		return nil, nil
	}
	proxyURL, err := parseEnvProxyURL(rawProxy)
	if err != nil || proxyURL == nil {
		return nil, err
	}

	noProxy := lookupFirstNonEmptyEnv("NO_PROXY", "no_proxy")
	if !shouldUseEnvProxy(req.URL, scheme, noProxy) {
		return nil, nil
	}
	return proxyURL, nil
}

func lookupFirstNonEmptyEnv(names ...string) string {
	for _, name := range names {
		if val := strings.TrimSpace(os.Getenv(name)); val != "" {
			return val
		}
	}
	return ""
}

func parseEnvProxyURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if !strings.Contains(trimmed, "://") {
		trimmed = "http" + "://" + trimmed
	}
	proxyURL, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid proxy address %q: %w", raw, err)
	}
	if proxyURL.Scheme == "" || proxyURL.Host == "" {
		return nil, fmt.Errorf("invalid proxy address %q", raw)
	}
	return proxyURL, nil
}

func shouldUseEnvProxy(reqURL *url.URL, scheme string, noProxy string) bool {
	rawHost := strings.Trim(strings.TrimSpace(reqURL.Hostname()), "[]")
	if rawHost == "" {
		return true
	}
	host := strings.ToLower(rawHost)
	if host == "localhost" {
		return false
	}

	port := reqURL.Port()
	if port == "" {
		port = defaultSchemePorts[scheme]
	}

	ipHost := host
	if zoneIdx := strings.IndexByte(ipHost, '%'); zoneIdx >= 0 {
		ipHost = ipHost[:zoneIdx]
	}
	targetAddr, addrErr := netip.ParseAddr(ipHost)
	var targetIP net.IP
	if addrErr == nil {
		unmapped := targetAddr.Unmap()
		if unmapped.IsLoopback() {
			return false
		}
		targetAddr = unmapped
		targetIP = net.IP(unmapped.AsSlice())
	}

	for _, entry := range strings.Split(noProxy, ",") {
		rule := strings.ToLower(strings.TrimSpace(entry))
		if rule == "" {
			continue
		}
		if rule == "*" {
			return false
		}

		if _, cidrNet, err := net.ParseCIDR(rule); err == nil {
			if targetIP != nil && cidrNet.Contains(targetIP) {
				return false
			}
			continue
		}

		ruleHost, rulePort := splitNoProxyHostPort(rule)
		if ruleHost == "" {
			continue
		}

		if ruleAddr, err := netip.ParseAddr(ruleHost); err == nil {
			if addrErr == nil && ruleAddr.Unmap() == targetAddr && (rulePort == "" || rulePort == port) {
				return false
			}
			continue
		}

		if addrErr == nil {
			continue
		}

		if strings.HasPrefix(ruleHost, "*.") {
			ruleHost = ruleHost[1:]
		}
		matchExact := false
		if ruleHost[0] != '.' {
			matchExact = true
			ruleHost = "." + ruleHost
		}
		if strings.HasSuffix(host, ruleHost) || (matchExact && host == ruleHost[1:]) {
			if rulePort == "" || rulePort == port {
				return false
			}
		}
	}
	return true
}

func splitNoProxyHostPort(rule string) (host string, port string) {
	if h, p, err := net.SplitHostPort(rule); err == nil {
		return strings.Trim(h, "[]"), p
	}
	if strings.HasPrefix(rule, ":") {
		return "", ""
	}
	return strings.Trim(rule, "[]"), ""
}
