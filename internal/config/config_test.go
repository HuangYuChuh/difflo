package config

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestKlingRegionAndFixedEndpoint(t *testing.T) {
	t.Parallel()
	base := AccountConfig{ID: "studio", Provider: "kling"}
	cfg := Config{Accounts: []AccountConfig{base}}
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	account := cfg.ResolvedAccounts()[0]
	if account.Channel != domain.ChannelOfficialMCP || account.Region != "cn" || account.PreferWatermarkFree != nil {
		t.Fatal("可灵默认配置不一致")
	}
	cfg.Accounts[0].Region = "global"
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []AccountConfig{
		{ID: base.ID, Provider: base.Provider, Region: "other"},
		{ID: base.ID, Provider: base.Provider, Channel: domain.ChannelOfficialCLI},
		{ID: base.ID, Provider: base.Provider, BaseURL: "https://kling.ai/mcp"},
	} {
		cfg.Accounts[0] = invalid
		if !errors.Is(cfg.validate(), ErrInvalidConfig) {
			t.Fatal("不允许覆盖可灵官方区域或协议")
		}
	}
}

func TestLoadValidConfigAndDefaults(t *testing.T) {
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "difflo.json")
	raw := `{
		"data_dir": "` + filepath.ToSlash(filepath.Join(dir, "data")) + `",
		"providers": {
			"dreamina": {
				"binary": "/usr/local/bin/dreamina",
				"accounts": [
					{
						"id": "dreamina-1",
						"enabled": true,
						"priority": 1,
						"max_concurrency": 2,
						"home_dir": "` + filepath.ToSlash(filepath.Join(dir, "homes", "d1")) + `",
						"expected_user_id": 123456,
						"daily_soft_limit": 20,
						"buckets": [
							{"kind": "monthly_sub", "remaining": 100, "known_exact": true}
						]
					}
				]
			},
			"libtv": {
				"enabled": false,
				"endpoint": "https://mcp.libtv.example/mcp",
				"accounts": [
					{
						"id": "libtv-1",
						"enabled": true,
						"priority": 2,
						"buckets": [
							{"kind": "daily_free", "remaining": 10}
						]
					}
				]
			}
		},
		"accounts": [
			{
				"id": "payg-1",
				"provider": "payg",
				"alias": "PAYG Fallback",
				"enabled": true,
				"priority": 10,
				"max_concurrency": 5,
				"base_url": "https://api.example.com",
				"vault_key": "payg/key1",
				"cost_per_image": 0.04,
				"buckets": [
					{"kind": "payg_cash", "remaining": 50.5, "known_exact": true}
				]
			}
		]
	}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if cfg.ListenAddr != DefaultListenAddr {
		t.Fatalf("expected default listen_addr %q, got %q", DefaultListenAddr, cfg.ListenAddr)
	}
	if cfg.DataDir != filepath.Clean(filepath.Join(dir, "data")) {
		t.Fatalf("unexpected data_dir: %q", cfg.DataDir)
	}
	if !cfg.ProviderEnabled("dreamina") {
		t.Fatalf("expected dreamina provider enabled")
	}
	if cfg.ProviderEnabled("libtv") {
		t.Fatalf("expected libtv provider disabled")
	}

	accounts := cfg.ResolvedAccounts()
	if len(accounts) != 3 {
		t.Fatalf("expected 3 resolved accounts, got %d", len(accounts))
	}

	byID := make(map[string]AccountConfig, len(accounts))
	for _, acc := range accounts {
		byID[acc.ID] = acc
	}

	d1 := byID["dreamina-1"]
	if d1.Provider != "dreamina" || d1.Channel != domain.ChannelOfficialCLI || d1.Alias != "dreamina-1" {
		t.Fatalf("unexpected dreamina-1 resolved metadata: %+v", d1)
	}
	if !d1.Enabled || d1.ExpectedUserID != 123456 {
		t.Fatalf("unexpected dreamina-1 flags: %+v", d1)
	}
	if len(d1.Buckets) != 1 || d1.Buckets[0].DailySoftLimit != 20 {
		t.Fatalf("expected daily_soft_limit=20 propagated to bucket, got %+v", d1.Buckets)
	}

	l1 := byID["libtv-1"]
	if l1.Channel != domain.ChannelOfficialMCP || l1.Enabled {
		t.Fatalf("expected libtv-1 channel=official_mcp and enabled=false (provider disabled), got %+v", l1)
	}

	p1 := byID["payg-1"]
	if p1.Channel != domain.ChannelOfficialAPI || p1.Alias != "PAYG Fallback" || p1.CostPerImage != 0.04 {
		t.Fatalf("unexpected payg-1 resolved metadata: %+v", p1)
	}
}

func TestLoadValidationErrors(t *testing.T) {
	if _, err := Load("   "); !errors.Is(err, ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath, got %v", err)
	}

	cases := []struct {
		name string
		body string
	}{
		{name: "bad json", body: `{`},
		{name: "empty id", body: `{"accounts":[{"id":"","provider":"payg"}]}`},
		{name: "duplicate id", body: `{"accounts":[{"id":"a","provider":"payg"},{"id":"a","provider":"payg"}]}`},
		{name: "missing provider", body: `{"accounts":[{"id":"a"}]}`},
		{name: "bad channel", body: `{"accounts":[{"id":"a","provider":"payg","channel":"scrape"}]}`},
		{name: "negative concurrency", body: `{"accounts":[{"id":"a","provider":"payg","max_concurrency":-1}]}`},
		{name: "bad bucket kind", body: `{"accounts":[{"id":"a","provider":"payg","buckets":[{"kind":"invalid","remaining":1}]}]}`},
		{name: "negative remaining", body: `{"accounts":[{"id":"a","provider":"payg","buckets":[{"kind":"payg_cash","remaining":-5}]}]}`},
		{name: "negative asset_retention_hours", body: `{"asset_retention_hours":-1}`},
		{name: "negative asset_max_total_mb", body: `{"asset_max_total_mb":-10}`},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_")+".json")
			if err := os.WriteFile(p, []byte(tc.body), 0o600); err != nil {
				t.Fatalf("write temp config: %v", err)
			}
			if _, err := Load(p); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
		})
	}
}

func TestDefaultDataDir(t *testing.T) {
	fakeHome := t.TempDir()
	if runtime.GOOS == "windows" {
		t.Setenv("USERPROFILE", fakeHome)
	} else {
		t.Setenv("HOME", fakeHome)
	}
	got := DefaultDataDir()
	want := filepath.Join(fakeHome, ".difflo")
	if got != want {
		t.Fatalf("DefaultDataDir() = %q, want %q", got, want)
	}
}

func TestResolveVaultKeyEnvFormatsAndNoSecretLeak(t *testing.T) {
	dir := t.TempDir()
	rawKey := bytes.Repeat([]byte{0x42}, MasterKeyBytes)

	t.Run("hex", func(t *testing.T) {
		t.Setenv(MasterKeyEnvVar, hex.EncodeToString(rawKey))
		got, src, err := ResolveVaultKeyWithSource(dir)
		if err != nil {
			t.Fatalf("ResolveVaultKeyWithSource: %v", err)
		}
		if !bytes.Equal(got, rawKey) {
			t.Fatalf("decoded key mismatch")
		}
		if src != "env:"+MasterKeyEnvVar {
			t.Fatalf("unexpected source %q", src)
		}
		if _, statErr := os.Stat(filepath.Join(dir, MasterKeyFileName)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected master.key not created when env var is set")
		}
	})

	t.Run("base64", func(t *testing.T) {
		t.Setenv(MasterKeyEnvVar, base64.StdEncoding.EncodeToString(rawKey))
		got, err := ResolveVaultKey(dir)
		if err != nil {
			t.Fatalf("ResolveVaultKey: %v", err)
		}
		if !bytes.Equal(got, rawKey) {
			t.Fatalf("decoded base64 key mismatch")
		}
	})

	t.Run("raw 32 bytes", func(t *testing.T) {
		secret := "0123456789abcdef0123456789abcdef"
		t.Setenv(MasterKeyEnvVar, secret)
		got, err := ResolveVaultKey(dir)
		if err != nil {
			t.Fatalf("ResolveVaultKey: %v", err)
		}
		if string(got) != secret {
			t.Fatalf("raw key mismatch")
		}
	})

	t.Run("invalid env key does not leak raw secret", func(t *testing.T) {
		badSecret := "super-secret-too-short-value"
		t.Setenv(MasterKeyEnvVar, badSecret)
		_, err := ResolveVaultKey(dir)
		if !errors.Is(err, ErrInvalidMasterKey) {
			t.Fatalf("expected ErrInvalidMasterKey, got %v", err)
		}
		if strings.Contains(err.Error(), badSecret) {
			t.Fatalf("error leaked raw secret: %v", err)
		}
	})
}

func TestResolveVaultKeyFilePersistenceAndPermissions(t *testing.T) {
	t.Setenv(MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "nested", "difflo-data")

	k1, src1, err := ResolveVaultKeyWithSource(dataDir)
	if err != nil {
		t.Fatalf("first ResolveVaultKeyWithSource: %v", err)
	}
	if len(k1) != MasterKeyBytes {
		t.Fatalf("expected %d-byte key, got %d", MasterKeyBytes, len(k1))
	}
	keyPath := filepath.Join(dataDir, MasterKeyFileName)
	if src1 != "file:"+keyPath {
		t.Fatalf("unexpected source %q", src1)
	}

	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("stat master.key: %v", err)
	}
	if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
		t.Fatalf("expected 0600 permissions on master.key, got %#o", info.Mode().Perm())
	}

	k2, err := ResolveVaultKey(dataDir)
	if err != nil {
		t.Fatalf("second ResolveVaultKey: %v", err)
	}
	if !bytes.Equal(k1, k2) {
		t.Fatalf("expected persisted master.key to reload identical key")
	}

	badFileSecret := "corrupt-secret-material-leak-check"
	if err := os.WriteFile(keyPath, []byte(badFileSecret), 0o600); err != nil {
		t.Fatalf("overwrite corrupt key: %v", err)
	}
	if _, err := ResolveVaultKey(dataDir); !errors.Is(err, ErrInvalidMasterKey) {
		t.Fatalf("expected ErrInvalidMasterKey for corrupt file, got %v", err)
	} else if strings.Contains(err.Error(), badFileSecret) {
		t.Fatalf("error leaked corrupt master.key contents: %v", err)
	}
}

func TestIsLoopbackAddrAndResolveAPIToken(t *testing.T) {
	loopbackCases := []struct {
		addr string
		want bool
	}{
		{addr: "127.0.0.1:3426", want: true},
		{addr: "127.0.0.1", want: true},
		{addr: "127.25.88.9:8080", want: true},
		{addr: "localhost:3426", want: true},
		{addr: "LOCALHOST:3426", want: true},
		{addr: "localhost", want: true},
		{addr: "[::1]:3426", want: true},
		{addr: "::1", want: true},
		{addr: "[::1]", want: true},
		{addr: "[::ffff:127.0.0.1]:3426", want: true},
		{addr: "0.0.0.0:3426", want: false},
		{addr: "0.0.0.0", want: false},
		{addr: "[::]:3426", want: false},
		{addr: "::", want: false},
		{addr: ":3426", want: false},
		{addr: "", want: false},
		{addr: "   ", want: false},
		{addr: "192.168.1.10:3426", want: false},
		{addr: "10.0.0.8:3426", want: false},
		{addr: "example.com:3426", want: false},
	}

	for _, tc := range loopbackCases {
		if got := IsLoopbackAddr(tc.addr); got != tc.want {
			t.Fatalf("IsLoopbackAddr(%q) = %v, want %v", tc.addr, got, tc.want)
		}
	}

	t.Setenv(APITokenEnvVar, "")
	if got := ResolveAPIToken(Config{}); got != "" {
		t.Fatalf("expected empty token, got %q", got)
	}
	if got := ResolveAPIToken(Config{APIToken: "  cfg-token-123  "}); got != "cfg-token-123" {
		t.Fatalf("expected cfg token, got %q", got)
	}

	t.Setenv(APITokenEnvVar, "  env-override-token-456  ")
	if got := ResolveAPIToken(Config{APIToken: "cfg-token-123"}); got != "env-override-token-456" {
		t.Fatalf("expected DIFFLO_API_TOKEN to take precedence, got %q", got)
	}
}

func TestLoadRepositoryExampleConfig(t *testing.T) {
	examplePath := filepath.Join("..", "..", "difflo.example.json")
	cfg, err := Load(examplePath)
	if err != nil {
		t.Fatalf("Load(%q) failed: %v", examplePath, err)
	}
	if cfg.ListenAddr != DefaultListenAddr {
		t.Fatalf("expected listen_addr=%q, got %q", DefaultListenAddr, cfg.ListenAddr)
	}
	providers := []string{"dreamina", "flow", "kling", "libtv", "payg"}
	for _, name := range providers {
		accounts := cfg.Providers[name].Accounts
		if len(accounts) != 1 || accounts[0].Enabled {
			t.Fatalf("difflo.example.json 中的 %s 应仅含一个默认关闭的示例账号", name)
		}
	}
	if got := len(cfg.ResolvedAccounts()); got != len(providers) {
		t.Fatalf("示例配置应包含 %d 个账号，实际为 %d 个", len(providers), got)
	}
	flowProv := cfg.Providers["flow"]
	if flowProv.Channel != domain.ChannelWebSession {
		t.Fatalf("expected flow channel=%q, got %q", domain.ChannelWebSession, flowProv.Channel)
	}
	flowAcc := flowProv.Accounts[0]
	if flowAcc.ID != "flow-example" ||
		flowAcc.Alias != "Google Flow Web Session Example" ||
		flowAcc.Enabled ||
		flowAcc.Priority != 4 ||
		flowAcc.MaxConcurrency != 2 ||
		flowAcc.VaultKey != "flow/flow-example" ||
		len(flowAcc.Buckets) != 1 ||
		flowAcc.Buckets[0].Kind != domain.BucketMonthlySub ||
		flowAcc.Buckets[0].Remaining != 0 ||
		flowAcc.Buckets[0].KnownExact {
		t.Fatalf("unexpected flow-example account in difflo.example.json: %+v", flowAcc)
	}
	kling := cfg.Providers["kling"]
	if kling.Channel != domain.ChannelOfficialMCP || kling.Accounts[0].Region != "cn" {
		t.Fatal("可灵示例应使用中国站官方 Remote MCP")
	}
}

func TestLoadV020FourProviderConfigWithoutFlow(t *testing.T) {
	t.Parallel()
	v020Raw := `{
		"listen_addr": "127.0.0.1:3426",
		"providers": {
			"dreamina": {"channel": "official_cli", "binary": "dreamina", "accounts": [
				{"id": "dreamina-example", "enabled": false, "priority": 1, "max_concurrency": 2, "daily_soft_limit": 20,
				 "buckets": [{"kind": "monthly_sub", "remaining": 0, "known_exact": false, "daily_soft_limit": 20}]}
			]},
			"kling": {"channel": "official_mcp", "accounts": [
				{"region": "cn", "id": "kling-example", "enabled": false, "priority": 3, "max_concurrency": 1,
				 "buckets": [{"kind": "monthly_sub", "remaining": 0, "known_exact": false}]}
			]},
			"libtv": {"channel": "official_mcp", "accounts": [
				{"id": "libtv-example", "enabled": false, "priority": 2, "max_concurrency": 2, "daily_soft_limit": 50,
				 "buckets": [{"kind": "monthly_sub", "remaining": 0, "known_exact": false, "daily_soft_limit": 50}]}
			]},
			"payg": {"channel": "official_api", "accounts": [
				{"id": "payg-example", "enabled": false, "priority": 10, "max_concurrency": 4, "vault_key": "payg/default", "cost_per_image": 0.04,
				 "buckets": [{"kind": "payg_cash", "remaining": 0, "known_exact": true}]}
			]}
		}
	}`
	v020Path := filepath.Join(t.TempDir(), "difflo-v020.json")
	if err := os.WriteFile(v020Path, []byte(v020Raw), 0o600); err != nil {
		t.Fatalf("write v0.2.0 config: %v", err)
	}
	loaded, err := Load(v020Path)
	if err != nil {
		t.Fatalf("Load(v0.2.0 config without flow) failed: %v", err)
	}
	if _, hasFlow := loaded.Providers["flow"]; hasFlow {
		t.Fatal("expected v0.2.0 config not to synthesize a flow provider entry")
	}
	resolved := loaded.ResolvedAccounts()
	if len(resolved) != 4 {
		t.Fatalf("expected 4 resolved accounts for v0.2.0 config, got %d", len(resolved))
	}
	for _, acc := range resolved {
		if acc.Enabled {
			t.Fatalf("expected v0.2.0 example account %q disabled", acc.ID)
		}
	}
}

func TestProviderConfigShouldBypassProxy(t *testing.T) {
	var unset ProviderConfig
	if !unset.ShouldBypassProxy("libtv") {
		t.Fatal("libtv should default to bypass_proxy=true when unset")
	}
	if unset.ShouldBypassProxy("payg") {
		t.Fatal("payg should default to bypass_proxy=false when unset")
	}

	explicitFalse := false
	explicitTrue := true
	if (ProviderConfig{BypassProxy: &explicitFalse}).ShouldBypassProxy("libtv") {
		t.Fatal("explicit bypass_proxy=false must override libtv default")
	}
	if !(ProviderConfig{BypassProxy: &explicitTrue}).ShouldBypassProxy("payg") {
		t.Fatal("explicit bypass_proxy=true must enable bypass for payg")
	}
}

func TestFlowChannelAndAccountOptions(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "flow.json")
	raw := `{
		"providers": {
			"flow": {
				"endpoint": "https://flow.google.com",
				"accounts": [
					{
						"id": "flow-1",
						"enabled": true,
						"priority": 1,
						"proxy_url": "  socks5h://user:pass@127.0.0.1:1080  ",
						"image_concurrency": 3,
						"video_concurrency": 1,
						"base_url": "  https://flow.google.com  "
					}
				]
			}
		},
		"accounts": [
			{
				"id": "flow-top",
				"provider": "flow",
				"enabled": true,
				"proxy_url": "http://127.0.0.1:8080",
				"image_concurrency": 2,
				"video_concurrency": 2
			}
		]
	}`
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load flow config failed: %v", err)
	}
	accounts := cfg.ResolvedAccounts()
	if len(accounts) != 2 {
		t.Fatalf("expected 2 resolved flow accounts, got %d", len(accounts))
	}

	byID := make(map[string]AccountConfig, len(accounts))
	for _, acc := range accounts {
		byID[acc.ID] = acc
	}

	f1 := byID["flow-1"]
	if f1.Provider != "flow" || f1.Channel != domain.ChannelWebSession {
		t.Fatalf("expected flow-1 channel=web_session, got %+v", f1)
	}
	if f1.ProxyURL != "socks5h://user:pass@127.0.0.1:1080" {
		t.Fatalf("expected trimmed proxy_url, got %q", f1.ProxyURL)
	}
	if f1.BaseURL != "https://flow.google.com" {
		t.Fatalf("expected trimmed base_url, got %q", f1.BaseURL)
	}
	if f1.ImageConcurrency != 3 || f1.VideoConcurrency != 1 {
		t.Fatalf("unexpected concurrency limits: image=%d video=%d", f1.ImageConcurrency, f1.VideoConcurrency)
	}

	fTop := byID["flow-top"]
	if fTop.Provider != "flow" || fTop.Channel != domain.ChannelWebSession {
		t.Fatalf("expected top-level flow account to default to web_session, got %+v", fTop)
	}
	if fTop.ProxyURL != "http://127.0.0.1:8080" || fTop.ImageConcurrency != 2 || fTop.VideoConcurrency != 2 {
		t.Fatalf("unexpected top-level flow account options: %+v", fTop)
	}
}

func TestFlowAndProxyValidationErrors(t *testing.T) {
	t.Parallel()

	proxySecret := "SuperSecretProxyPass9988"
	endpointSecret := "SuperSecretEndpointPass7766"

	cases := []struct {
		name         string
		body         string
		forbidSubstr string
	}{
		{
			name: "unknown channel on provider with zero accounts",
			body: `{"providers":{"custom":{"channel":"unknown_channel"}}}`,
		},
		{
			name: "unknown channel on account",
			body: `{"accounts":[{"id":"a1","provider":"payg","channel":"unknown_channel"}]}`,
		},
		{
			name: "non-web_session channel on flow provider",
			body: `{"providers":{"flow":{"channel":"official_api"}}}`,
		},
		{
			name: "non-web_session channel on flow account",
			body: `{"accounts":[{"id":"f1","provider":"flow","channel":"official_mcp"}]}`,
		},
		{
			name: "negative image_concurrency",
			body: `{"accounts":[{"id":"f1","provider":"flow","image_concurrency":-1}]}`,
		},
		{
			name: "negative video_concurrency",
			body: `{"accounts":[{"id":"f1","provider":"flow","video_concurrency":-2}]}`,
		},
		{
			name:         "invalid proxy_url scheme does not leak password",
			body:         `{"accounts":[{"id":"f1","provider":"flow","proxy_url":"ftp://alice:` + proxySecret + `@proxy.example.com:8080"}]}`,
			forbidSubstr: proxySecret,
		},
		{
			name:         "invalid proxy_url missing host does not leak password",
			body:         `{"accounts":[{"id":"f1","provider":"flow","proxy_url":"http://alice:` + proxySecret + `@"}]}`,
			forbidSubstr: proxySecret,
		},
		{
			name:         "invalid proxy_url with whitespace does not leak password",
			body:         `{"accounts":[{"id":"f1","provider":"flow","proxy_url":"http://alice:` + proxySecret + `@proxy.example.com:8080/bad path"}]}`,
			forbidSubstr: proxySecret,
		},
		{
			name:         "invalid flow provider endpoint does not leak credentials",
			body:         `{"providers":{"flow":{"endpoint":"ftp://bob:` + endpointSecret + `@flow.example.com"}}}`,
			forbidSubstr: endpointSecret,
		},
		{
			name:         "invalid flow account base_url does not leak credentials",
			body:         `{"accounts":[{"id":"f1","provider":"flow","base_url":"ftp://bob:` + endpointSecret + `@flow.example.com"}]}`,
			forbidSubstr: endpointSecret,
		},
	}

	dir := t.TempDir()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, strings.ReplaceAll(tc.name, " ", "_")+".json")
			if err := os.WriteFile(p, []byte(tc.body), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(p)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
			if tc.forbidSubstr != "" && strings.Contains(err.Error(), tc.forbidSubstr) {
				t.Fatalf("validation error leaked secret material: %v", err)
			}
		})
	}
}

func TestProviderConfigCookieRotateInterval(t *testing.T) {
	t.Parallel()

	t.Run("parse_valid_and_empty", func(t *testing.T) {
		var empty ProviderConfig
		if d, ok, err := empty.ParseCookieRotateInterval(); err != nil || ok || d != 0 {
			t.Fatalf("empty ParseCookieRotateInterval = (%v, %v, %v), want (0, false, nil)", d, ok, err)
		}

		p30 := ProviderConfig{CookieRotateInterval: " 30m "}
		if d, ok, err := p30.ParseCookieRotateInterval(); err != nil || !ok || d != 30*time.Minute {
			t.Fatalf("30m ParseCookieRotateInterval = (%v, %v, %v), want (30m, true, nil)", d, ok, err)
		}

		pZero := ProviderConfig{CookieRotateInterval: "0s"}
		if d, ok, err := pZero.ParseCookieRotateInterval(); err != nil || !ok || d != 0 {
			t.Fatalf("0s ParseCookieRotateInterval = (%v, %v, %v), want (0, true, nil)", d, ok, err)
		}
	})

	t.Run("config_load_validates_cookie_rotate_interval", func(t *testing.T) {
		dir := t.TempDir()
		validPath := filepath.Join(dir, "valid.json")
		if err := os.WriteFile(validPath, []byte(`{"providers":{"flow":{"cookie_rotate_interval":"15m"}}}`), 0o600); err != nil {
			t.Fatalf("write valid config: %v", err)
		}
		cfg, err := Load(validPath)
		if err != nil {
			t.Fatalf("Load valid cookie_rotate_interval: %v", err)
		}
		d, ok, err := cfg.Providers["flow"].ParseCookieRotateInterval()
		if err != nil || !ok || d != 15*time.Minute {
			t.Fatalf("unexpected parsed interval: (%v, %v, %v)", d, ok, err)
		}

		for _, tc := range []struct {
			name string
			raw  string
		}{
			{name: "negative", raw: `{"providers":{"flow":{"cookie_rotate_interval":"-5m"}}}`},
			{name: "invalid_syntax", raw: `{"providers":{"flow":{"cookie_rotate_interval":"every_half_hour"}}}`},
		} {
			p := filepath.Join(dir, tc.name+".json")
			if err := os.WriteFile(p, []byte(tc.raw), 0o600); err != nil {
				t.Fatalf("write %s config: %v", tc.name, err)
			}
			if _, err := Load(p); !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("%s: expected ErrInvalidConfig, got %v", tc.name, err)
			}
		}
	})
}

func TestFlowCaptchaConfigValidation(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()

	t.Run("valid_yescaptcha_normalized", func(t *testing.T) {
		p := filepath.Join(dir, "valid_captcha.json")
		raw := `{
			"providers": {
				"flow": {
					"captcha": {
						"provider": "  YesCaptcha  ",
						"api_key": "  yc-key-123  ",
						"vault_key": "  flow/captcha/key  ",
						"base_url": "  https://api.yescaptcha.com/  ",
						"task_type": "  RecaptchaV3TaskProxylessM1S9  "
					},
					"accounts": [
						{"id": "flow-1", "enabled": true}
					]
				}
			}
		}`
		if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		cfg, err := Load(p)
		if err != nil {
			t.Fatalf("Load failed: %v", err)
		}
		capCfg := cfg.Providers["flow"].Captcha
		if capCfg == nil {
			t.Fatalf("expected non-nil captcha config")
		}
		if capCfg.Provider != "yescaptcha" ||
			capCfg.APIKey != "yc-key-123" ||
			capCfg.VaultKey != "flow/captcha/key" ||
			capCfg.BaseURL != "https://api.yescaptcha.com" ||
			capCfg.TaskType != "RecaptchaV3TaskProxylessM1S9" {
			t.Fatalf("unexpected normalized captcha config: %+v", capCfg)
		}
	})

	t.Run("empty_provider_allowed", func(t *testing.T) {
		p := filepath.Join(dir, "empty_captcha_provider.json")
		raw := `{
			"providers": {
				"flow": {
					"captcha": {
						"api_key": "yc-key-456"
					}
				}
			}
		}`
		if err := os.WriteFile(p, []byte(raw), 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		cfg, err := Load(p)
		if err != nil {
			t.Fatalf("Load failed: %v", err)
		}
		if cfg.Providers["flow"].Captcha == nil || cfg.Providers["flow"].Captcha.Provider != DefaultCaptchaProvider {
			t.Fatalf("unexpected captcha config: %+v", cfg.Providers["flow"].Captcha)
		}
	})

	captchaSecret := "SuperSecretCaptchaURLPass123"
	invalidCases := []struct {
		name         string
		body         string
		forbidSubstr string
	}{
		{
			name: "unsupported_provider",
			body: `{"providers":{"flow":{"captcha":{"provider":"unsupported_vendor"}}}}`,
		},
		{
			name:         "invalid_base_url_scheme_no_secret_leak",
			body:         `{"providers":{"flow":{"captcha":{"provider":"yescaptcha","base_url":"ftp://user:` + captchaSecret + `@captcha.example.com"}}}}`,
			forbidSubstr: captchaSecret,
		},
		{
			name:         "invalid_base_url_whitespace_no_secret_leak",
			body:         `{"providers":{"flow":{"captcha":{"base_url":"https://user:` + captchaSecret + `@captcha.example.com/bad path"}}}}`,
			forbidSubstr: captchaSecret,
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			p := filepath.Join(dir, tc.name+".json")
			if err := os.WriteFile(p, []byte(tc.body), 0o600); err != nil {
				t.Fatalf("write config: %v", err)
			}
			_, err := Load(p)
			if !errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("expected ErrInvalidConfig, got %v", err)
			}
			if tc.forbidSubstr != "" && strings.Contains(err.Error(), tc.forbidSubstr) {
				t.Fatalf("validation error leaked secret: %v", err)
			}
		})
	}
}
