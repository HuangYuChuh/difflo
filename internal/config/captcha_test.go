package config

import (
	"errors"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFlowCaptchaProvidersAndAliases(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	customBase := (&url.URL{Scheme: "https", Host: "captcha-unit", Path: "/api"}).String()

	validCases := []struct {
		name         string
		rawProvider  string
		omitProvider bool
		want         string
	}{
		{name: "omitted_defaults_to_yescaptcha", omitProvider: true, want: CaptchaProviderYesCaptcha},
		{name: "empty_whitespace_defaults_to_yescaptcha", rawProvider: "   ", want: CaptchaProviderYesCaptcha},
		{name: "yescaptcha_canonical", rawProvider: "yescaptcha", want: CaptchaProviderYesCaptcha},
		{name: "yescaptcha_mixed_case", rawProvider: "  YesCaptcha  ", want: CaptchaProviderYesCaptcha},
		{name: "yescaptcha_underscore", rawProvider: "YES_CAPTCHA", want: CaptchaProviderYesCaptcha},
		{name: "yescaptcha_hyphen", rawProvider: "yes-captcha", want: CaptchaProviderYesCaptcha},
		{name: "capsolver_canonical", rawProvider: "capsolver", want: CaptchaProviderCapSolver},
		{name: "capsolver_mixed_case", rawProvider: "  CapSolver ", want: CaptchaProviderCapSolver},
		{name: "capsolver_underscore", rawProvider: "cap_solver", want: CaptchaProviderCapSolver},
		{name: "capsolver_hyphen", rawProvider: "CAP-SOLVER", want: CaptchaProviderCapSolver},
		{name: "captcharun_dot", rawProvider: "  Captcha.Run ", want: CaptchaProviderCaptchaRun},
		{name: "captcharun_compact", rawProvider: "captcharun", want: CaptchaProviderCaptchaRun},
		{name: "captcharun_underscore", rawProvider: "captcha_run", want: CaptchaProviderCaptchaRun},
		{name: "captcharun_hyphen", rawProvider: "CAPTCHA-RUN", want: CaptchaProviderCaptchaRun},
		{name: "2captcha_canonical", rawProvider: "2captcha", want: CaptchaProviderTwoCaptcha},
		{name: "2captcha_mixed_case", rawProvider: "  2Captcha  ", want: CaptchaProviderTwoCaptcha},
		{name: "2captcha_underscore", rawProvider: "2_captcha", want: CaptchaProviderTwoCaptcha},
		{name: "2captcha_hyphen", rawProvider: "2-captcha", want: CaptchaProviderTwoCaptcha},
		{name: "twocaptcha_compact", rawProvider: "TwoCaptcha", want: CaptchaProviderTwoCaptcha},
		{name: "twocaptcha_underscore", rawProvider: "two_captcha", want: CaptchaProviderTwoCaptcha},
		{name: "twocaptcha_hyphen", rawProvider: "TWO-CAPTCHA", want: CaptchaProviderTwoCaptcha},
	}

	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			providerField := ""
			if !tc.omitProvider {
				providerField = `"provider": "` + tc.rawProvider + `",`
			}
			raw := `{
				"providers": {
					"flow": {
						"captcha": {
							` + providerField + `
							"api_key": "  key-for-` + tc.name + `  ",
							"base_url": "  ` + customBase + `/  ",
							"task_type": "  CustomTaskV3  "
						},
						"accounts": [
							{"id": "flow-1", "enabled": true}
						]
					}
				}
			}`
			p := filepath.Join(dir, tc.name+".json")
			if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			cfg, err := Load(p)
			if err != nil {
				t.Fatalf("Load(%s) failed: %v", tc.name, err)
			}
			got := cfg.Providers["flow"].Captcha
			if got == nil {
				t.Fatalf("expected non-nil CaptchaConfig")
			}
			if got.Provider != tc.want {
				t.Fatalf("Provider = %q, want %q", got.Provider, tc.want)
			}
			if got.APIKey != "key-for-"+tc.name {
				t.Fatalf("APIKey = %q", got.APIKey)
			}
			if got.BaseURL != customBase {
				t.Fatalf("BaseURL = %q, want %q", got.BaseURL, customBase)
			}
			if got.TaskType != "CustomTaskV3" {
				t.Fatalf("TaskType = %q", got.TaskType)
			}
		})
	}

	for _, badProvider := range []string{"anticaptcha", "ezcaptcha", "browser", "personal", "unknown_vendor"} {
		t.Run("reject_"+badProvider, func(t *testing.T) {
			p := filepath.Join(dir, "bad_"+badProvider+".json")
			raw := `{"providers":{"flow":{"captcha":{"provider":"` + badProvider + `","api_key":"secret-no-leak-123"}}}}`
			if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(p)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig for %q, got %v", badProvider, err)
			}
			if strings.Contains(err.Error(), "secret-no-leak-123") {
				t.Fatalf("error leaked captcha api_key: %v", err)
			}
		})
	}
}
