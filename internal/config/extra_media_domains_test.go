package config

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestExtraMediaDomainsNormalizeAndValidate(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "difflo.json")
	raw := `{"providers":{"kling":{"channel":"official_mcp","extra_media_domains":["  CDN.PARTNER.TEST  ","media-assets.kling-partner.test"]}}}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("expected valid config, got: %v", err)
	}
	want := []string{"cdn.partner.test", "media-assets.kling-partner.test"}
	if !slices.Equal(cfg.Providers["kling"].ExtraMediaDomains, want) {
		t.Fatalf("got %v, want %v", cfg.Providers["kling"].ExtraMediaDomains, want)
	}
}

func TestValidateDomainSuffixRejectsInvalidEntries(t *testing.T) {
	t.Parallel()
	invalid := []string{
		"",
		"   ",
		"localhost",
		".partner.test",
		"partner.test.",
		"*.partner.test",
		"bad..partner.test",
		"https" + "://" + "partner.test",
		"partner.test" + "/path",
		"partner.test" + ":443",
		"user" + "@" + "partner.test",
		"127.0.0.1",
		"::1",
		"-bad.partner.test",
		"bad-.partner.test",
		"part ner.test",
		"\u4f8b.partner.test",
	}
	for _, entry := range invalid {
		if err := ValidateDomainSuffix(entry); err == nil {
			t.Errorf("expected ValidateDomainSuffix(%q) to fail", entry)
		}
	}
	valid := []string{
		"kling.ai",
		"p16-sg.kling.ai",
		"CDN.PARTNER.TEST",
		"a-b.c-1.partner.test",
	}
	for _, entry := range valid {
		if err := ValidateDomainSuffix(entry); err != nil {
			t.Errorf("expected ValidateDomainSuffix(%q) to succeed, got: %v", entry, err)
		}
	}
}
