package config

import (
	"bytes"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	DefaultListenAddr     = "127.0.0.1:3426"
	DefaultConfigFileName = "difflo.json"
	APITokenEnvVar        = "DIFFLO_API_TOKEN"
	MasterKeyEnvVar       = "DIFFLO_MASTER_KEY"
	MasterKeyFileName     = "master.key"
	VaultFileName         = "vault.enc"
	LedgerDBFileName      = "difflo.db"
	MasterKeyBytes        = 32

	CaptchaProviderYesCaptcha = "yescaptcha"
	CaptchaProviderCapSolver  = "capsolver"
	CaptchaProviderCaptchaRun = "captcha.run"
	CaptchaProviderTwoCaptcha = "2captcha"
	DefaultCaptchaProvider    = CaptchaProviderYesCaptcha
)

var (
	ErrInvalidConfigPath = errors.New("config: file path must not be empty")
	ErrInvalidConfig     = errors.New("config: invalid configuration")
	ErrInvalidMasterKey  = errors.New("config: invalid master key (must decode to 32 bytes)")
)

// Config defines the JSON configuration loaded by Difflo CLI subcommands.
type Config struct {
	DataDir             string                    `json:"data_dir,omitempty"`
	ListenAddr          string                    `json:"listen_addr,omitempty"`
	APIToken            string                    `json:"api_token,omitempty"`
	PublicBaseURL       string                    `json:"public_base_url,omitempty"`
	LogFile             string                    `json:"log_file,omitempty"`
	LogMaxSizeMB        int                       `json:"log_max_size_mb,omitempty"`
	LogMaxBackups       int                       `json:"log_max_backups,omitempty"`
	AssetRetentionHours int                       `json:"asset_retention_hours,omitempty"`
	AssetMaxTotalMB     int64                     `json:"asset_max_total_mb,omitempty"`
	Providers           map[string]ProviderConfig `json:"providers,omitempty"`
	Accounts            []AccountConfig           `json:"accounts,omitempty"`
}

// CaptchaConfig configures third-party captcha solving for web_session providers such as Flow.
type CaptchaConfig struct {
	Provider string `json:"provider,omitempty"`
	APIKey   string `json:"api_key,omitempty"`
	VaultKey string `json:"vault_key,omitempty"`
	BaseURL  string `json:"base_url,omitempty"`
	TaskType string `json:"task_type,omitempty"`
	Name     string `json:"name,omitempty"`
	Weight   int    `json:"weight,omitempty"`
	Priority *int   `json:"priority,omitempty"`
	Enabled  *bool  `json:"enabled,omitempty"`
}

// ProviderConfig configures an official provider channel and its pooled accounts.
type ProviderConfig struct {
	Enabled              *bool                 `json:"enabled,omitempty"`
	BypassProxy          *bool                 `json:"bypass_proxy,omitempty"`
	Binary               string                `json:"binary,omitempty"`
	Endpoint             string                `json:"endpoint,omitempty"`
	ExtraMediaDomains    []string              `json:"extra_media_domains,omitempty"`
	CookieRotateInterval string                `json:"cookie_rotate_interval,omitempty"`
	Channel              domain.ChannelKind    `json:"channel,omitempty"`
	Capabilities         *domain.CapabilitySet `json:"capabilities,omitempty"`
	Captcha              *CaptchaConfig        `json:"captcha,omitempty"`
	CaptchaStrategy      string                `json:"captcha_strategy,omitempty"`
	CaptchaPool          []CaptchaConfig       `json:"captcha_pool,omitempty"`
	Accounts             []AccountConfig       `json:"accounts,omitempty"`
}

// ParseCookieRotateInterval parses the optional cookie_rotate_interval duration string.
func (p ProviderConfig) ParseCookieRotateInterval() (time.Duration, bool, error) {
	raw := strings.TrimSpace(p.CookieRotateInterval)
	if raw == "" {
		return 0, false, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, false, fmt.Errorf("%w: invalid cookie_rotate_interval %q", ErrInvalidConfig, raw)
	}
	if d < 0 {
		return 0, false, fmt.Errorf("%w: cookie_rotate_interval must be >= 0", ErrInvalidConfig)
	}
	return d, true, nil
}

// IsEnabled reports whether the provider is enabled (defaults to true when omitted).
func (p ProviderConfig) IsEnabled() bool {
	return p.Enabled == nil || *p.Enabled
}

// ShouldBypassProxy 决定该上游通道是否跳过系统 HTTP_PROXY/HTTPS_PROXY 环境变量直连。
// 未显式配置时，国内直连官方端点（libtv）默认跳过代理，其余通道默认遵循系统代理。
func (p ProviderConfig) ShouldBypassProxy(providerName string) bool {
	if p.BypassProxy != nil {
		return *p.BypassProxy
	}
	return strings.EqualFold(strings.TrimSpace(providerName), "libtv")
}

// BucketConfig configures a shadow or known-exact credit bucket for an account.
type BucketConfig struct {
	Kind           domain.BucketKind `json:"kind"`
	Remaining      float64           `json:"remaining"`
	KnownExact     bool              `json:"known_exact,omitempty"`
	DailySoftLimit int               `json:"daily_soft_limit,omitempty"`
	DailyUsed      int               `json:"daily_used,omitempty"`
	ResetsAt       *time.Time        `json:"resets_at,omitempty"`
}

// AccountConfig configures a single provider account in the Difflo pool.
type AccountConfig struct {
	Region              string `json:"region,omitempty"`
	PreferWatermarkFree *bool  `json:"prefer_watermark_free,omitempty"`

	ID               string                `json:"id"`
	Provider         string                `json:"provider,omitempty"`
	Alias            string                `json:"alias,omitempty"`
	Tier             string                `json:"tier,omitempty"`
	Channel          domain.ChannelKind    `json:"channel,omitempty"`
	Enabled          bool                  `json:"enabled"`
	Priority         int                   `json:"priority,omitempty"`
	MaxConcurrency   int                   `json:"max_concurrency,omitempty"`
	ImageConcurrency int                   `json:"image_concurrency,omitempty"`
	VideoConcurrency int                   `json:"video_concurrency,omitempty"`
	ProxyURL         string                `json:"proxy_url,omitempty"`
	HomeDir          string                `json:"home_dir,omitempty"`
	ExpectedUserID   int64                 `json:"expected_user_id,omitempty"`
	ExtraEnv         map[string]string     `json:"extra_env,omitempty"`
	BaseURL          string                `json:"base_url,omitempty"`
	VaultKey         string                `json:"vault_key,omitempty"`
	CostPerImage     float64               `json:"cost_per_image,omitempty"`
	QuotaURL         string                `json:"quota_url,omitempty"`
	ProjectPrefix    string                `json:"project_prefix,omitempty"`
	ExpectedMember   bool                  `json:"expected_member,omitempty"`
	Buckets          []BucketConfig        `json:"buckets,omitempty"`
	DailySoftLimit   int                   `json:"daily_soft_limit,omitempty"`
	Capabilities     *domain.CapabilitySet `json:"capabilities,omitempty"`
}

// DefaultDataDir returns the default per-user Difflo data directory.
func DefaultDataDir() string {
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		return filepath.Join(os.TempDir(), "difflo")
	}
	return filepath.Join(home, ".difflo")
}

// Load reads, parses, normalizes, and validates a JSON configuration file.
func Load(path string) (Config, error) {
	cleaned := strings.TrimSpace(path)
	if cleaned == "" {
		return Config{}, ErrInvalidConfigPath
	}

	raw, err := os.ReadFile(cleaned)
	if err != nil {
		return Config{}, fmt.Errorf("config: read %q: %w", cleaned, err)
	}
	raw = bytes.TrimPrefix(raw, []byte{0xEF, 0xBB, 0xBF})

	var cfg Config
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return Config{}, fmt.Errorf("%w: parse JSON: %v", ErrInvalidConfig, err)
	}

	cfg.normalize()
	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ProviderEnabled reports whether the named provider is enabled.
func (c Config) ProviderEnabled(name string) bool {
	if c.Providers == nil {
		return true
	}
	p, ok := c.Providers[name]
	if !ok {
		return true
	}
	return p.IsEnabled()
}

// ResolvedAccounts returns all configured accounts in deterministic order with
// provider and channel defaults applied.
func (c Config) ResolvedAccounts() []AccountConfig {
	var out []AccountConfig

	if len(c.Providers) > 0 {
		names := make([]string, 0, len(c.Providers))
		for name := range c.Providers {
			names = append(names, name)
		}
		slices.Sort(names)

		for _, name := range names {
			prov := c.Providers[name]
			for _, acc := range prov.Accounts {
				resolved := resolveAccount(acc, name, prov.Channel)
				if !prov.IsEnabled() {
					resolved.Enabled = false
				}
				out = append(out, resolved)
			}
		}
	}

	for _, acc := range c.Accounts {
		var provChannel domain.ChannelKind
		provEnabled := true
		if prov, ok := c.Providers[acc.Provider]; ok {
			provChannel = prov.Channel
			provEnabled = prov.IsEnabled()
		}
		resolved := resolveAccount(acc, acc.Provider, provChannel)
		if !provEnabled {
			resolved.Enabled = false
		}
		out = append(out, resolved)
	}

	return out
}

func resolveAccount(acc AccountConfig, defaultProvider string, defaultChannel domain.ChannelKind) AccountConfig {
	out := acc
	out.ID = strings.TrimSpace(out.ID)
	out.Provider = strings.TrimSpace(out.Provider)
	if out.Provider == "" {
		out.Provider = strings.TrimSpace(defaultProvider)
	}
	out.Alias = strings.TrimSpace(out.Alias)
	out.Tier = strings.TrimSpace(out.Tier)
	out.Region = strings.TrimSpace(out.Region)
	if out.Provider == "kling" && out.Region == "" {
		out.Region = "cn"
	}
	if out.Alias == "" {
		out.Alias = out.ID
	}
	if out.Channel == "" {
		if defaultChannel != "" {
			out.Channel = defaultChannel
		} else {
			out.Channel = DefaultChannelForProvider(out.Provider)
		}
	}
	if out.HomeDir != "" {
		out.HomeDir = filepath.Clean(strings.TrimSpace(out.HomeDir))
	}
	out.BaseURL = strings.TrimSpace(out.BaseURL)
	out.ProxyURL = strings.TrimSpace(out.ProxyURL)
	out.VaultKey = strings.TrimSpace(out.VaultKey)
	out.QuotaURL = strings.TrimSpace(out.QuotaURL)
	out.ProjectPrefix = strings.TrimSpace(out.ProjectPrefix)
	if len(acc.ExtraEnv) > 0 {
		out.ExtraEnv = make(map[string]string, len(acc.ExtraEnv))
		for k, v := range acc.ExtraEnv {
			out.ExtraEnv[k] = v
		}
	}
	if len(acc.Buckets) > 0 {
		out.Buckets = make([]BucketConfig, len(acc.Buckets))
		for i, b := range acc.Buckets {
			if out.DailySoftLimit > 0 && b.DailySoftLimit == 0 {
				b.DailySoftLimit = out.DailySoftLimit
			}
			out.Buckets[i] = b
		}
	}
	return out
}

// DefaultChannelForProvider returns the default official channel kind for known providers.
func DefaultChannelForProvider(provider string) domain.ChannelKind {
	switch strings.ToLower(strings.TrimSpace(provider)) {
	case "dreamina":
		return domain.ChannelOfficialCLI
	case "libtv", "kling":
		return domain.ChannelOfficialMCP
	case "flow":
		return domain.ChannelWebSession
	default:
		return domain.ChannelOfficialAPI
	}
}

// NormalizeCaptchaProvider maps supported captcha provider aliases to their canonical name.
func NormalizeCaptchaProvider(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", CaptchaProviderYesCaptcha, "yes_captcha", "yes-captcha":
		return CaptchaProviderYesCaptcha, true
	case CaptchaProviderCapSolver, "cap_solver", "cap-solver":
		return CaptchaProviderCapSolver, true
	case CaptchaProviderCaptchaRun, "captcharun", "captcha_run", "captcha-run":
		return CaptchaProviderCaptchaRun, true
	case CaptchaProviderTwoCaptcha, "2_captcha", "2-captcha", "twocaptcha", "two_captcha", "two-captcha":
		return CaptchaProviderTwoCaptcha, true
	default:
		return "", false
	}
}

func (c *Config) normalize() {
	c.DataDir = strings.TrimSpace(c.DataDir)
	if c.DataDir != "" {
		c.DataDir = filepath.Clean(c.DataDir)
	}
	c.ListenAddr = strings.TrimSpace(c.ListenAddr)
	if c.ListenAddr == "" {
		c.ListenAddr = DefaultListenAddr
	}
	c.APIToken = strings.TrimSpace(c.APIToken)
	c.PublicBaseURL = strings.TrimRight(strings.TrimSpace(c.PublicBaseURL), "/")
	c.normalizeLogging()
	if c.Providers == nil {
		c.Providers = make(map[string]ProviderConfig)
	}
	for name, prov := range c.Providers {
		changed := false
		if len(prov.ExtraMediaDomains) > 0 {
			norm := make([]string, len(prov.ExtraMediaDomains))
			for i, d := range prov.ExtraMediaDomains {
				norm[i] = strings.ToLower(strings.TrimSpace(d))
			}
			prov.ExtraMediaDomains = norm
			changed = true
		}
		if prov.Captcha != nil {
			normalized := normalizeCaptchaConfig(*prov.Captcha)
			prov.Captcha = &normalized
			changed = true
		}
		if prov.CaptchaStrategy != "" {
			if canonical, ok := NormalizeCaptchaStrategy(prov.CaptchaStrategy); ok {
				prov.CaptchaStrategy = canonical
			} else {
				prov.CaptchaStrategy = strings.ToLower(strings.TrimSpace(prov.CaptchaStrategy))
			}
			changed = true
		}
		if len(prov.CaptchaPool) > 0 {
			normPool := make([]CaptchaConfig, len(prov.CaptchaPool))
			for i, entry := range prov.CaptchaPool {
				normPool[i] = normalizeCaptchaConfig(entry)
			}
			prov.CaptchaPool = normPool
			changed = true
		}
		if changed {
			c.Providers[name] = prov
		}
	}
}

func (c Config) validate() error {
	if err := c.validateLogging(); err != nil {
		return err
	}
	if c.AssetRetentionHours < 0 {
		return fmt.Errorf("%w: asset_retention_hours must be >= 0", ErrInvalidConfig)
	}
	if int64(c.AssetRetentionHours) > math.MaxInt64/int64(time.Hour) {
		return fmt.Errorf("%w: asset_retention_hours exceeds maximum duration", ErrInvalidConfig)
	}
	if c.AssetMaxTotalMB < 0 {
		return fmt.Errorf("%w: asset_max_total_mb must be >= 0", ErrInvalidConfig)
	}
	if c.AssetMaxTotalMB > math.MaxInt64>>20 {
		return fmt.Errorf("%w: asset_max_total_mb exceeds maximum bytes", ErrInvalidConfig)
	}
	if len(c.Providers) > 0 {
		names := make([]string, 0, len(c.Providers))
		for name := range c.Providers {
			names = append(names, name)
		}
		slices.Sort(names)

		for _, name := range names {
			prov := c.Providers[name]
			if prov.Channel != "" && !isValidChannel(prov.Channel) {
				return fmt.Errorf("%w: provider %q has unsupported channel %q", ErrInvalidConfig, name, prov.Channel)
			}
			if _, _, err := prov.ParseCookieRotateInterval(); err != nil {
				return fmt.Errorf("provider %q: %w", name, err)
			}
			for _, d := range prov.ExtraMediaDomains {
				if err := ValidateDomainSuffix(d); err != nil {
					return fmt.Errorf("%w: provider %q has invalid extra_media_domains entry %q: %v", ErrInvalidConfig, name, d, err)
				}
			}
			if err := validateCaptchaPoolConfig(name, prov); err != nil {
				return err
			}
			if strings.EqualFold(strings.TrimSpace(name), "flow") {
				if prov.Channel != "" && prov.Channel != domain.ChannelWebSession {
					return fmt.Errorf("%w: flow requires web_session channel", ErrInvalidConfig)
				}
				if ep := strings.TrimSpace(prov.Endpoint); ep != "" {
					if err := validateHTTPURL(ep); err != nil {
						return fmt.Errorf("%w: provider %q has invalid endpoint", ErrInvalidConfig, name)
					}
				}
			}
		}
	}

	seenIDs := make(map[string]struct{})
	for _, acc := range c.ResolvedAccounts() {
		if acc.ID == "" {
			return fmt.Errorf("%w: account id must not be empty", ErrInvalidConfig)
		}
		if _, exists := seenIDs[acc.ID]; exists {
			return fmt.Errorf("%w: duplicate account id %q", ErrInvalidConfig, acc.ID)
		}
		seenIDs[acc.ID] = struct{}{}

		if acc.Provider == "" {
			return fmt.Errorf("%w: account %q missing provider", ErrInvalidConfig, acc.ID)
		}
		if acc.Provider == "kling" {
			if acc.Channel != domain.ChannelOfficialMCP || (acc.Region != "cn" && acc.Region != "global") {
				return fmt.Errorf("%w: kling requires official_mcp and cn or global", ErrInvalidConfig)
			}
			if acc.BaseURL != "" || c.Providers["kling"].Endpoint != "" {
				return fmt.Errorf("%w: kling endpoints are fixed by region", ErrInvalidConfig)
			}
		}
		if !isValidChannel(acc.Channel) {
			return fmt.Errorf("%w: account %q has unsupported channel %q", ErrInvalidConfig, acc.ID, acc.Channel)
		}
		if strings.EqualFold(acc.Provider, "flow") {
			if acc.Channel != domain.ChannelWebSession {
				return fmt.Errorf("%w: account %q for flow requires web_session channel", ErrInvalidConfig, acc.ID)
			}
			if acc.BaseURL != "" {
				if err := validateHTTPURL(acc.BaseURL); err != nil {
					return fmt.Errorf("%w: account %q has invalid base_url", ErrInvalidConfig, acc.ID)
				}
			}
		}
		if acc.MaxConcurrency < 0 {
			return fmt.Errorf("%w: account %q max_concurrency must be >= 0", ErrInvalidConfig, acc.ID)
		}
		if acc.ImageConcurrency < 0 {
			return fmt.Errorf("%w: account %q image_concurrency must be >= 0", ErrInvalidConfig, acc.ID)
		}
		if acc.VideoConcurrency < 0 {
			return fmt.Errorf("%w: account %q video_concurrency must be >= 0", ErrInvalidConfig, acc.ID)
		}
		if acc.ProxyURL != "" {
			if err := validateProxyURL(acc.ProxyURL); err != nil {
				return fmt.Errorf("%w: account %q has invalid proxy_url", ErrInvalidConfig, acc.ID)
			}
		}
		if acc.Tier != "" {
			if _, ok := domain.ParseFlowTier(acc.Tier); !ok {
				return fmt.Errorf("%w: account %q has unsupported tier %q", ErrInvalidConfig, acc.ID, acc.Tier)
			}
		}
		if acc.DailySoftLimit < 0 {
			return fmt.Errorf("%w: account %q daily_soft_limit must be >= 0", ErrInvalidConfig, acc.ID)
		}
		if acc.CostPerImage < 0 {
			return fmt.Errorf("%w: account %q cost_per_image must be >= 0", ErrInvalidConfig, acc.ID)
		}
		for _, b := range acc.Buckets {
			if !isValidBucketKind(b.Kind) {
				return fmt.Errorf("%w: account %q has unsupported bucket kind %q", ErrInvalidConfig, acc.ID, b.Kind)
			}
			if b.Remaining < 0 {
				return fmt.Errorf("%w: account %q bucket %q remaining must be >= 0", ErrInvalidConfig, acc.ID, b.Kind)
			}
			if b.DailySoftLimit < 0 || b.DailyUsed < 0 {
				return fmt.Errorf("%w: account %q bucket %q daily limits must be >= 0", ErrInvalidConfig, acc.ID, b.Kind)
			}
		}
	}
	return nil
}

func hasWhitespaceOrControl(s string) bool {
	for _, r := range s {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return true
		}
	}
	return false
}

func validateHTTPURL(raw string) error {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return ErrInvalidConfig
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return ErrInvalidConfig
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
		return nil
	default:
		return ErrInvalidConfig
	}
}

func validateCaptchaBaseURL(raw string) error {
	if err := validateHTTPURL(raw); err != nil {
		return err
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" {
		return ErrInvalidConfig
	}
	return nil
}

func validateProxyURL(raw string) error {
	if raw == "" || hasWhitespaceOrControl(raw) {
		return ErrInvalidConfig
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return ErrInvalidConfig
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
		return nil
	default:
		return ErrInvalidConfig
	}
}

func isValidChannel(ch domain.ChannelKind) bool {
	switch ch {
	case domain.ChannelOfficialMCP, domain.ChannelOfficialCLI, domain.ChannelOfficialAPI, domain.ChannelWebSession:
		return true
	default:
		return false
	}
}

func isValidBucketKind(kind domain.BucketKind) bool {
	switch kind {
	case domain.BucketDailyFree, domain.BucketMonthlySub, domain.BucketRelaxFree, domain.BucketPaygCash:
		return true
	default:
		return false
	}
}

// ResolveAPIToken resolves the active HTTP gateway bearer token, prioritizing DIFFLO_API_TOKEN over cfg.APIToken.
func ResolveAPIToken(cfg Config) string {
	if envVal := strings.TrimSpace(os.Getenv(APITokenEnvVar)); envVal != "" {
		return envVal
	}
	return strings.TrimSpace(cfg.APIToken)
}

// IsLoopbackAddr reports whether addr targets a strict local loopback host (127.0.0.0/8, ::1, or localhost).
func IsLoopbackAddr(addr string) bool {
	trimmed := strings.TrimSpace(addr)
	if trimmed == "" {
		return false
	}
	host, _, err := net.SplitHostPort(trimmed)
	if err != nil {
		host = trimmed
		if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
			host = host[1 : len(host)-1]
		}
	}
	host = strings.TrimSpace(host)
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().IsLoopback()
	}
	return false
}

// ResolveVaultKey returns the 32-byte AES-256-GCM master key.
// It checks DIFFLO_MASTER_KEY first, then reads or creates master.key (0600) in dataDir.
func ResolveVaultKey(dataDir string) ([]byte, error) {
	key, _, err := ResolveVaultKeyWithSource(dataDir)
	return key, err
}

// ResolveVaultKeyWithSource returns the 32-byte master key and a non-sensitive
// source label ("env:DIFFLO_MASTER_KEY" or "file:<path>").
func ResolveVaultKeyWithSource(dataDir string) ([]byte, string, error) {
	if envVal := strings.TrimSpace(os.Getenv(MasterKeyEnvVar)); envVal != "" {
		key, err := decodeMasterKey(envVal)
		if err != nil {
			return nil, "", ErrInvalidMasterKey
		}
		return key, "env:" + MasterKeyEnvVar, nil
	}

	resolvedDir := strings.TrimSpace(dataDir)
	if resolvedDir == "" {
		resolvedDir = DefaultDataDir()
	}
	resolvedDir = filepath.Clean(resolvedDir)

	if err := os.MkdirAll(resolvedDir, 0o700); err != nil {
		return nil, "", fmt.Errorf("config: create data dir: %w", err)
	}

	keyPath := filepath.Join(resolvedDir, MasterKeyFileName)
	raw, err := os.ReadFile(keyPath)
	if err == nil {
		key, decErr := decodeMasterKey(strings.TrimSpace(string(raw)))
		clear(raw)
		if decErr != nil {
			return nil, "", ErrInvalidMasterKey
		}
		if chmodErr := os.Chmod(keyPath, 0o600); chmodErr != nil {
			clear(key)
			return nil, "", fmt.Errorf("config: enforce 0600 on master.key: %w", chmodErr)
		}
		return key, "file:" + keyPath, nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, "", fmt.Errorf("config: read master.key: %w", err)
	}

	key := make([]byte, MasterKeyBytes)
	if _, err := rand.Read(key); err != nil {
		return nil, "", fmt.Errorf("config: generate master key: %w", err)
	}

	encoded := hex.EncodeToString(key) + "\n"
	if err := writeKeyFileAtomic(keyPath, []byte(encoded)); err != nil {
		clear(key)
		return nil, "", err
	}
	return key, "file:" + keyPath, nil
}

func writeKeyFileAtomic(keyPath string, data []byte) error {
	dir := filepath.Dir(keyPath)
	tmpFile, err := os.CreateTemp(dir, ".master-key-*.tmp")
	if err != nil {
		return fmt.Errorf("config: create temp master.key: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("config: chmod temp master.key: %w", err)
	}
	if _, err := tmpFile.Write(data); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("config: write temp master.key: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return fmt.Errorf("config: sync temp master.key: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return fmt.Errorf("config: close temp master.key: %w", err)
	}
	if err := os.Rename(tmpPath, keyPath); err != nil {
		return fmt.Errorf("config: persist master.key: %w", err)
	}
	cleanup = false
	return nil
}

func decodeMasterKey(raw string) ([]byte, error) {
	if len(raw) == hex.EncodedLen(MasterKeyBytes) {
		if decoded, err := hex.DecodeString(raw); err == nil && len(decoded) == MasterKeyBytes {
			return decoded, nil
		}
	}
	if decoded, err := base64.StdEncoding.DecodeString(raw); err == nil && len(decoded) == MasterKeyBytes {
		return decoded, nil
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(raw); err == nil && len(decoded) == MasterKeyBytes {
		return decoded, nil
	}
	if len(raw) == MasterKeyBytes {
		return []byte(raw), nil
	}
	return nil, ErrInvalidMasterKey
}

// ValidateDomainSuffix checks that raw is a valid ASCII DNS domain suffix (e.g. "cdn.example.com")
// without wildcards, schemes, paths, ports, leading/trailing dots, or IP literals.
func ValidateDomainSuffix(raw string) error {
	d := strings.ToLower(strings.TrimSpace(raw))
	if d == "" {
		return errors.New("must not be empty")
	}
	if strings.Contains(d, "*") || strings.Contains(d, "://") || strings.ContainsAny(d, "/:?#@ \t\r\n") {
		return errors.New("must be a bare domain suffix without wildcard, scheme, path, or port")
	}
	if strings.HasPrefix(d, ".") || strings.HasSuffix(d, ".") || !strings.Contains(d, ".") {
		return errors.New("must contain at least one dot and have no leading or trailing dot")
	}
	if _, err := netip.ParseAddr(d); err == nil {
		return errors.New("must not be an IP address")
	}
	labels := strings.Split(d, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 {
			return errors.New("invalid domain label length")
		}
		if label[0] == '-' || label[len(label)-1] == '-' {
			return errors.New("domain label must not start or end with a hyphen")
		}
		for i := 0; i < len(label); i++ {
			ch := label[i]
			isLetter := ch >= 'a' && ch <= 'z'
			isDigit := ch >= '0' && ch <= '9'
			if !isLetter && !isDigit && ch != '-' {
				return errors.New("must contain only ASCII letters, digits, hyphens, and dots")
			}
		}
	}
	return nil
}
