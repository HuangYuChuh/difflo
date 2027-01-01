package config

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestCaptchaPoolBackwardCompatAndNormalization(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	writePoolTestConfig(t, p, `{
		"providers": {
			"flow": {
				"channel": "web_session",
				"captcha": {
					"provider": "YES_CAPTCHA",
					"vault_key": "flow/captcha/yes",
					"base_url": "https://api.yescaptcha.com/"
				}
			}
		}
	}`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("Load legacy single captcha config: %v", err)
	}
	prov := cfg.Providers["flow"]
	if got := prov.EffectiveCaptchaStrategy(); got != CaptchaStrategyBalanced {
		t.Fatalf("expected default strategy balanced, got %q", got)
	}
	pool := prov.EffectiveCaptchaPool()
	if len(pool) != 1 || pool[0].Provider != CaptchaProviderYesCaptcha {
		t.Fatalf("unexpected effective pool: %+v", pool)
	}
	if pool[0].BaseURL != "https://api.yescaptcha.com" {
		t.Fatalf("expected trimmed base_url, got %q", pool[0].BaseURL)
	}
}

func TestCaptchaPoolMultiProviderAndValidation(t *testing.T) {
	p := filepath.Join(t.TempDir(), "config.json")
	writePoolTestConfig(t, p, `{
		"providers": {
			"flow": {
				"channel": "web_session",
				"captcha_strategy": "FAILOVER",
				"captcha_pool": [
					{"name": "primary-yes", "provider": "yescaptcha", "vault_key": "k1", "priority": 0, "weight": 2},
					{"name": "backup-2cap", "provider": "two_captcha", "vault_key": "k2", "priority": 1},
					{"name": "backup-cap", "provider": "cap-solver", "vault_key": "k3", "priority": 2, "enabled": false},
					{"name": "backup-run", "provider": "captcha.run", "vault_key": "k4", "priority": 3}
				]
			}
		}
	}`)
	cfg, err := Load(p)
	if err != nil {
		t.Fatalf("Load multi-provider pool config: %v", err)
	}
	prov := cfg.Providers["flow"]
	if got := prov.EffectiveCaptchaStrategy(); got != CaptchaStrategyFailover {
		t.Fatalf("expected strategy failover, got %q", got)
	}
	pool := prov.EffectiveCaptchaPool()
	if len(pool) != 4 {
		t.Fatalf("expected 4 pool entries, got %d", len(pool))
	}
	if pool[1].Provider != CaptchaProviderTwoCaptcha || pool[2].Provider != CaptchaProviderCapSolver || pool[3].Provider != CaptchaProviderCaptchaRun {
		t.Fatalf("unexpected normalized providers: %+v", pool)
	}
	if pool[2].Enabled == nil || *pool[2].Enabled {
		t.Fatalf("expected third entry explicitly disabled")
	}

	cases := []struct {
		name string
		body string
	}{
		{"bad_strategy", `{"providers":{"flow":{"channel":"web_session","captcha_strategy":"random"}}}`},
		{"bad_provider", `{"providers":{"flow":{"channel":"web_session","captcha_pool":[{"provider":"unknown"}]}}}`},
		{"bad_base_url", `{"providers":{"flow":{"channel":"web_session","captcha_pool":[{"provider":"yescaptcha","base_url":"ftp://bad"}]}}}`},
		{"neg_weight", `{"providers":{"flow":{"channel":"web_session","captcha_pool":[{"provider":"yescaptcha","weight":-1}]}}}`},
		{"neg_priority", `{"providers":{"flow":{"channel":"web_session","captcha_pool":[{"provider":"yescaptcha","priority":-1}]}}}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fp := filepath.Join(t.TempDir(), tc.name+".json")
			writePoolTestConfig(t, fp, tc.body)
			_, err := Load(fp)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig for %s, got %v", tc.name, err)
			}
		})
	}
}

func writePoolTestConfig(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
}
