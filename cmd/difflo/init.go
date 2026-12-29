package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type initOutput struct {
	Status      string `json:"status"`
	ConfigPath  string `json:"config_path"`
	DataDir     string `json:"data_dir"`
	VaultSource string `json:"vault_source"`
}

type initConfigTemplate struct {
	DataDir             string                          `json:"data_dir"`
	ListenAddr          string                          `json:"listen_addr"`
	APIToken            string                          `json:"api_token,omitempty"`
	AssetRetentionHours int                             `json:"asset_retention_hours"`
	AssetMaxTotalMB     int64                           `json:"asset_max_total_mb"`
	Providers           map[string]initProviderTemplate `json:"providers"`
}

type initProviderTemplate struct {
	Channel      domain.ChannelKind    `json:"channel"`
	Binary       string                `json:"binary,omitempty"`
	Endpoint     string                `json:"endpoint,omitempty"`
	DefaultModel string                `json:"default_model,omitempty"`
	Accounts     []initAccountTemplate `json:"accounts"`
}

type initAccountTemplate struct {
	Region         string               `json:"region,omitempty"`
	ID             string               `json:"id"`
	Alias          string               `json:"alias"`
	Enabled        bool                 `json:"enabled"`
	Priority       int                  `json:"priority"`
	MaxConcurrency int                  `json:"max_concurrency"`
	HomeDir        string               `json:"home_dir,omitempty"`
	ProjectPrefix  string               `json:"project_prefix,omitempty"`
	VaultKey       string               `json:"vault_key,omitempty"`
	CostPerImage   float64              `json:"cost_per_image,omitempty"`
	DailySoftLimit int                  `json:"daily_soft_limit,omitempty"`
	Buckets        []initBucketTemplate `json:"buckets"`
}

type initBucketTemplate struct {
	Kind           domain.BucketKind `json:"kind"`
	Remaining      float64           `json:"remaining"`
	KnownExact     bool              `json:"known_exact"`
	DailySoftLimit int               `json:"daily_soft_limit,omitempty"`
}

func runInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory (defaults to ~/.difflo)")
	force := fs.Bool("force", false, "Overwrite existing difflo.json if present")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printInitUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "difflo init flag error: %s\n", sanitizeFlagError(err))
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for init: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}

	resolvedDir := strings.TrimSpace(*dataDir)
	if resolvedDir == "" {
		resolvedDir = config.DefaultDataDir()
	}
	resolvedDir = filepath.Clean(resolvedDir)
	cfgPath := filepath.Join(resolvedDir, config.DefaultConfigFileName)

	if !*force {
		if _, err := os.Stat(cfgPath); err == nil {
			_, _ = fmt.Fprintf(stderr, "difflo init error: config already exists at %s (pass --force to overwrite)\n", gateway.SanitizeMessage(cfgPath))
			return 1
		} else if !errors.Is(err, os.ErrNotExist) {
			_, _ = fmt.Fprintf(stderr, "difflo init error: inspect %s: %s\n", gateway.SanitizeMessage(cfgPath), gateway.SanitizeMessage(err.Error()))
			return 1
		}
	}

	if err := os.MkdirAll(resolvedDir, 0o700); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: create data dir: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	key, vaultSource, err := config.ResolveVaultKeyWithSource(resolvedDir)
	clear(key)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	tmpl := defaultInitConfigTemplate(resolvedDir)
	encoded, err := json.MarshalIndent(tmpl, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: encode config: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}
	encoded = append(encoded, '\n')

	if err := writeInitConfigFile(cfgPath, encoded, *force); err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}

	out := initOutput{
		Status:      "ok",
		ConfigPath:  gateway.SanitizeMessage(cfgPath),
		DataDir:     gateway.SanitizeMessage(resolvedDir),
		VaultSource: gateway.SanitizeMessage(vaultSource),
	}
	rawOut, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo init encode error: %s\n", gateway.SanitizeMessage(err.Error()))
		return 1
	}
	_, _ = fmt.Fprintln(stdout, string(rawOut))
	return 0
}

func defaultInitConfigTemplate(resolvedDir string) initConfigTemplate {
	return initConfigTemplate{
		DataDir:             resolvedDir,
		ListenAddr:          config.DefaultListenAddr,
		AssetRetentionHours: 0,
		AssetMaxTotalMB:     0,
		Providers: map[string]initProviderTemplate{
			"dreamina": {
				Channel: domain.ChannelOfficialCLI,
				Binary:  "dreamina",
				Accounts: []initAccountTemplate{
					{
						ID:             "dreamina-example",
						Alias:          "Dreamina Official CLI Example",
						Enabled:        false,
						Priority:       1,
						MaxConcurrency: 2,
						HomeDir:        filepath.Join(resolvedDir, "accounts", "dreamina-example"),
						DailySoftLimit: 20,
						Buckets: []initBucketTemplate{
							{
								Kind:           domain.BucketMonthlySub,
								Remaining:      0,
								KnownExact:     false,
								DailySoftLimit: 20,
							},
						},
					},
				},
			},
			"gemini": {
				Channel:      domain.ChannelOfficialAPI,
				Endpoint:     "https://generativelanguage.googleapis.com",
				DefaultModel: "gemini-3.1-flash-image-preview",
				Accounts: []initAccountTemplate{
					{
						ID:             "gemini-example",
						Alias:          "Gemini Official API Example",
						Enabled:        false,
						Priority:       5,
						MaxConcurrency: 2,
						VaultKey:       "gemini/default",
						CostPerImage:   0.04,
						Buckets: []initBucketTemplate{
							{
								Kind:       domain.BucketPaygCash,
								Remaining:  0,
								KnownExact: true,
							},
						},
					},
				},
			},
			"kling": {
				Channel: domain.ChannelOfficialMCP,
				Accounts: []initAccountTemplate{{
					ID: "kling-example", Alias: "Kling Official Remote MCP Example",
					Region: "cn", Enabled: false, Priority: 3, MaxConcurrency: 1,
					Buckets: []initBucketTemplate{{Kind: domain.BucketMonthlySub}},
				}},
			},
			"libtv": {
				Channel:  domain.ChannelOfficialMCP,
				Endpoint: defaultLibTVEndpointURL(),
				Accounts: []initAccountTemplate{
					{
						ID:             "libtv-example",
						Alias:          "LibTV Official Remote MCP Example",
						Enabled:        false,
						Priority:       2,
						MaxConcurrency: 2,
						ProjectPrefix:  "difflo",
						DailySoftLimit: 50,
						Buckets: []initBucketTemplate{
							{
								Kind:           domain.BucketMonthlySub,
								Remaining:      0,
								KnownExact:     false,
								DailySoftLimit: 50,
							},
						},
					},
				},
			},
			"payg": {
				Channel:  domain.ChannelOfficialAPI,
				Endpoint: "https://api.openai.example",
				Accounts: []initAccountTemplate{
					{
						ID:             "payg-example",
						Alias:          "Pay-As-You-Go API Fallback Example",
						Enabled:        false,
						Priority:       10,
						MaxConcurrency: 4,
						VaultKey:       "payg/default",
						CostPerImage:   0.04,
						Buckets: []initBucketTemplate{
							{
								Kind:       domain.BucketPaygCash,
								Remaining:  0,
								KnownExact: true,
							},
						},
					},
				},
			},
		},
	}
}

func writeInitConfigFile(cfgPath string, data []byte, force bool) error {
	if !force {
		f, err := os.OpenFile(cfgPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("config already exists at %s (pass --force to overwrite)", cfgPath)
			}
			return fmt.Errorf("create %s: %w", cfgPath, err)
		}
		if _, err := f.Write(data); err != nil {
			_ = f.Close()
			_ = os.Remove(cfgPath)
			return fmt.Errorf("write %s: %w", cfgPath, err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(cfgPath)
			return fmt.Errorf("sync %s: %w", cfgPath, err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("close %s: %w", cfgPath, err)
		}
		return nil
	}

	dir := filepath.Dir(cfgPath)
	tmp, err := os.CreateTemp(dir, ".difflo-config-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp config: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("chmod temp config: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write temp config: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync temp config: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp config: %w", err)
	}
	if err := os.Rename(tmpPath, cfgPath); err != nil {
		return fmt.Errorf("persist %s: %w", cfgPath, err)
	}
	cleanup = false
	return nil
}

// discoverConfigPath returns an explicit --config path when provided, or
// <resolvedDataDir>/difflo.json if it exists on disk.
func discoverConfigPath(cfgPathFlag, dataDirFlag string) (string, bool) {
	if explicit := strings.TrimSpace(cfgPathFlag); explicit != "" {
		return explicit, false
	}
	baseDir := strings.TrimSpace(dataDirFlag)
	if baseDir == "" {
		baseDir = config.DefaultDataDir()
	}
	candidate := filepath.Join(filepath.Clean(baseDir), config.DefaultConfigFileName)
	info, err := os.Lstat(candidate)
	if err == nil {
		if !info.IsDir() {
			return candidate, true
		}
		return "", false
	}
	if !errors.Is(err, os.ErrNotExist) {
		return candidate, true
	}
	return "", false
}

func printInitUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo init [--data-dir dir] [--force]")
}
