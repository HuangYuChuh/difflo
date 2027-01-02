package config

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadLoggingConfigDefaultsNormalizationAndValidation(t *testing.T) {
	dir := t.TempDir()

	writeAndLoad := func(t *testing.T, payload map[string]any) (Config, error) {
		t.Helper()
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		path := filepath.Join(t.TempDir(), "difflo.json")
		if err := os.WriteFile(path, raw, 0o600); err != nil {
			t.Fatalf("write config: %v", err)
		}
		return Load(path)
	}

	t.Run("defaults_when_omitted", func(t *testing.T) {
		cfg, err := writeAndLoad(t, map[string]any{})
		if err != nil {
			t.Fatalf("Load empty config: %v", err)
		}
		if cfg.LogFile != "" {
			t.Fatalf("expected empty LogFile, got %q", cfg.LogFile)
		}
		if got := cfg.EffectiveLogMaxBytes(); got != 10*BytesPerMB {
			t.Fatalf("EffectiveLogMaxBytes() = %d, want %d", got, 10*BytesPerMB)
		}
		if got := cfg.EffectiveLogMaxBackups(); got != 3 {
			t.Fatalf("EffectiveLogMaxBackups() = %d, want 3", got)
		}
	})

	t.Run("trimmed_and_configured_values", func(t *testing.T) {
		rawLogPath := filepath.Join(dir, "logs", "..", "logs", "difflo.log")
		cfg, err := writeAndLoad(t, map[string]any{
			"log_file":        "  " + rawLogPath + "  \n",
			"log_max_size_mb": 25,
			"log_max_backups": 5,
		})
		if err != nil {
			t.Fatalf("Load configured logging: %v", err)
		}
		wantClean := filepath.Clean(rawLogPath)
		if cfg.LogFile != wantClean {
			t.Fatalf("LogFile = %q, want %q", cfg.LogFile, wantClean)
		}
		if got := cfg.EffectiveLogMaxBytes(); got != 25*BytesPerMB {
			t.Fatalf("EffectiveLogMaxBytes() = %d, want %d", got, 25*BytesPerMB)
		}
		if got := cfg.EffectiveLogMaxBackups(); got != 5 {
			t.Fatalf("EffectiveLogMaxBackups() = %d, want 5", got)
		}
	})

	t.Run("negative_limits_rejected", func(t *testing.T) {
		if _, err := writeAndLoad(t, map[string]any{"log_max_size_mb": -1}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative log_max_size_mb, got %v", err)
		}
		if _, err := writeAndLoad(t, map[string]any{"log_max_backups": -2}); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig for negative log_max_backups, got %v", err)
		}
	})
}
