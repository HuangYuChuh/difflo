package config

import (
	"fmt"
	"math"
	"path/filepath"
	"strings"
)

const (
	DefaultLogMaxSizeMB  = 10
	DefaultLogMaxBackups = 3
	BytesPerMB           = int64(1024 * 1024)
)

func (c *Config) normalizeLogging() {
	c.LogFile = strings.TrimSpace(c.LogFile)
	if c.LogFile != "" {
		c.LogFile = filepath.Clean(c.LogFile)
	}
}

func (c Config) validateLogging() error {
	if c.LogMaxSizeMB < 0 {
		return fmt.Errorf("%w: log_max_size_mb must be >= 0", ErrInvalidConfig)
	}
	if int64(c.LogMaxSizeMB) > math.MaxInt64/BytesPerMB {
		return fmt.Errorf("%w: log_max_size_mb exceeds maximum bytes", ErrInvalidConfig)
	}
	if c.LogMaxBackups < 0 {
		return fmt.Errorf("%w: log_max_backups must be >= 0", ErrInvalidConfig)
	}
	return nil
}

// EffectiveLogMaxBytes returns the configured maximum active log file size in bytes,
// defaulting to 10 MiB when unset or zero.
func (c Config) EffectiveLogMaxBytes() int64 {
	if c.LogMaxSizeMB > 0 {
		return int64(c.LogMaxSizeMB) * BytesPerMB
	}
	return int64(DefaultLogMaxSizeMB) * BytesPerMB
}

// EffectiveLogMaxBackups returns the configured maximum rotated log backup count,
// defaulting to 3 when unset or zero.
func (c Config) EffectiveLogMaxBackups() int {
	if c.LogMaxBackups > 0 {
		return c.LogMaxBackups
	}
	return DefaultLogMaxBackups
}
