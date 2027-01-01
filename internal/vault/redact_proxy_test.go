package vault

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRedactProxyURLUserAndPassword(t *testing.T) {
	t.Parallel()

	samples := []struct {
		name      string
		raw       string
		forbidden []string
		preserved []string
	}{
		{
			name:      "http_proxy_with_user_and_pass",
			raw:       "proxy error: connect via http://proxyuser99:secretpass88@proxy.local:8080 failed",
			forbidden: []string{"proxyuser99", "secretpass88"},
			preserved: []string{"http://" + RedactedPlaceholder + "@proxy.local:8080"},
		},
		{
			name:      "socks5h_proxy_with_encoded_credentials",
			raw:       "socks5h://acct%40corp:myP%40ssw0rd@10.20.30.40:1080",
			forbidden: []string{"acct", "myP", "ssw0rd"},
			preserved: []string{"socks5h://" + RedactedPlaceholder + "@10.20.30.40:1080"},
		},
		{
			name:      "single_token_userinfo_without_colon",
			raw:       "https://ProxyTokenOnlySecret777@gw.proxy.example:8443/path",
			forbidden: []string{"ProxyTokenOnlySecret777"},
			preserved: []string{"https://" + RedactedPlaceholder + "@gw.proxy.example:8443/path"},
		},
	}

	for _, tc := range samples {
		t.Run(tc.name, func(t *testing.T) {
			got := Redact(tc.raw)
			for _, secret := range tc.forbidden {
				if strings.Contains(got, secret) {
					t.Fatalf("Redact(%q) leaked %q in %q", tc.raw, secret, got)
				}
			}
			for _, keep := range tc.preserved {
				if !strings.Contains(got, keep) {
					t.Fatalf("Redact(%q) missing expected %q in %q", tc.raw, keep, got)
				}
			}
		})
	}

	cleanURL := RedactURL("http://userAlpha:passBeta@proxy.local:8080")
	if strings.Contains(cleanURL, "userAlpha") || strings.Contains(cleanURL, "passBeta") {
		t.Fatalf("RedactURL leaked credentials: %q", cleanURL)
	}
	if cleanURL != "http://"+RedactedPlaceholder+"@proxy.local:8080" {
		t.Fatalf("RedactURL unexpected output: %q", cleanURL)
	}
	if RedactURL("http://proxy.local:8080") != "http://proxy.local:8080" {
		t.Fatalf("RedactURL altered credential-free URL: %q", RedactURL("http://proxy.local:8080"))
	}

	nested, _ := json.Marshal(map[string]any{
		"proxy": "http://uSecret11:pSecret22@proxy.local:8080",
	})
	wrapped, _ := json.Marshal(map[string]string{"text": string(nested)})
	cleanWrapped := Redact(string(wrapped))
	if strings.Contains(cleanWrapped, "uSecret11") || strings.Contains(cleanWrapped, "pSecret22") {
		t.Fatalf("Redact leaked escaped JSON proxy credentials: %s", cleanWrapped)
	}
}
