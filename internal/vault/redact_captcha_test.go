package vault

import (
	"net/url"
	"strings"
	"testing"
)

func TestRedactClientKeyAndQueryKeyValues(t *testing.T) {
	t.Parallel()

	for _, keyName := range []string{"clientKey", "client_key", "X-Client-Key"} {
		if !IsSensitiveKey(keyName) {
			t.Fatalf("expected IsSensitiveKey(%q) == true", keyName)
		}
	}

	rawClientKey := "cap-secret-client-key-889900"
	rawQueryKey := "2cap+secret/key=776655"
	sample := `POST https://2captcha.example/in.php?key=` + url.QueryEscape(rawQueryKey) + `&method=userrecaptcha body={"clientKey":"` + rawClientKey + `","taskId":42}`
	scrubbed := Redact(sample)
	if strings.Contains(scrubbed, rawClientKey) || strings.Contains(scrubbed, rawQueryKey) || strings.Contains(scrubbed, url.QueryEscape(rawQueryKey)) {
		t.Fatalf("Redact leaked captcha secret in %q", scrubbed)
	}
	if !strings.Contains(scrubbed, `"taskId":42`) || !strings.Contains(scrubbed, "method=userrecaptcha") {
		t.Fatalf("Redact over-scrubbed non-sensitive fields in %q", scrubbed)
	}

	vals := url.Values{
		"key":    {rawQueryKey},
		"action": {"get"},
	}
	safeVals := RedactValues(vals)
	if safeVals.Get("key") != RedactedPlaceholder || safeVals.Get("action") != "get" {
		t.Fatalf("unexpected RedactValues output: %#v", safeVals)
	}
}
