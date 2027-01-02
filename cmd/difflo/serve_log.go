package main

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

var serveGlobalLogMu sync.Mutex

type serveLogSession struct {
	stderr   io.Writer
	logger   *slog.Logger
	redactor *vault.RedactingWriter
	rolling  *vault.RollingLogWriter

	closeOnce sync.Once
	closeErr  error
	restoreFn func()
}

func setupServeLogging(
	cfgPathFlag string,
	dataDirFlag string,
	logFileFlag string,
	rawStderr io.Writer,
	hooks serveHooks,
) (*serveLogSession, error) {
	if rawStderr == nil {
		rawStderr = io.Discard
	}

	var cfg config.Config
	if resolvedCfg, _ := discoverConfigPath(cfgPathFlag, dataDirFlag); resolvedCfg != "" {
		if loaded, err := config.Load(resolvedCfg); err == nil {
			cfg = loaded
		}
	}

	initialSecrets := collectConfigSecrets(cfg)

	logFilePath := strings.TrimSpace(logFileFlag)
	if logFilePath == "" {
		logFilePath = strings.TrimSpace(cfg.LogFile)
	}

	maxBytes := cfg.EffectiveLogMaxBytes()
	if hooks.logMaxBytes > 0 {
		maxBytes = hooks.logMaxBytes
	}
	maxBackups := cfg.EffectiveLogMaxBackups()
	if hooks.logMaxBackups > 0 {
		maxBackups = hooks.logMaxBackups
	}

	var rolling *vault.RollingLogWriter
	if logFilePath != "" {
		var err error
		rolling, err = vault.NewRollingLogWriter(vault.RollingLogConfig{
			Path:       logFilePath,
			MaxBytes:   maxBytes,
			MaxBackups: maxBackups,
		})
		if err != nil {
			return nil, errors.New(scrubSecrets(err.Error(), initialSecrets...))
		}
	}

	dest := rawStderr
	if rolling != nil {
		dest = io.MultiWriter(rawStderr, rolling)
	}
	redactor := vault.NewRedactingWriter(dest, initialSecrets...)

	serveGlobalLogMu.Lock()
	prevLogWriter := log.Writer()
	prevLogFlags := log.Flags()
	prevLogPrefix := log.Prefix()
	prevSlog := slog.Default()

	log.SetOutput(redactor)
	logger := slog.New(slog.NewTextHandler(redactor, nil))
	slog.SetDefault(logger)
	serveGlobalLogMu.Unlock()

	restoreFn := func() {
		serveGlobalLogMu.Lock()
		slog.SetDefault(prevSlog)
		log.SetOutput(prevLogWriter)
		log.SetFlags(prevLogFlags)
		log.SetPrefix(prevLogPrefix)
		serveGlobalLogMu.Unlock()
	}

	return &serveLogSession{
		stderr:    redactor,
		logger:    logger,
		redactor:  redactor,
		rolling:   rolling,
		restoreFn: restoreFn,
	}, nil
}

func (s *serveLogSession) UpdateSecrets(secrets ...string) {
	if s == nil || s.redactor == nil {
		return
	}
	s.redactor.SetSecrets(secrets...)
}

func (s *serveLogSession) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.restoreFn != nil {
			s.restoreFn()
		}
		if s.rolling != nil {
			s.closeErr = s.rolling.Close()
		}
	})
	return s.closeErr
}

// collectReadOnlyDataDirSecrets extracts existing vault secrets from dataDir without creating
// directories or master.key files when none exist on disk.
func collectReadOnlyDataDirSecrets(dataDir string, cfg config.Config, base []string) []string {
	cleanDir := strings.TrimSpace(dataDir)
	if cleanDir == "" {
		return base
	}
	cleanDir = filepath.Clean(cleanDir)

	key, ok := resolveExistingMasterKeyReadOnly(cleanDir)
	if !ok {
		return base
	}
	defer clear(key)

	secrets := base
	vaultPath := filepath.Join(cleanDir, config.VaultFileName)
	if info, err := os.Stat(vaultPath); err == nil && !info.IsDir() {
		if fv, vErr := vault.NewFileVault(vaultPath, key); vErr == nil {
			secrets = collectVaultSecrets(fv, cfg, secrets)
		}
	}

	flowCatalogPath := filepath.Join(cleanDir, "flow_accounts.enc")
	if info, err := os.Stat(flowCatalogPath); err == nil && !info.IsDir() {
		if fv, vErr := vault.NewFileVault(flowCatalogPath, key); vErr == nil {
			if sec, gErr := fv.Get("flow/console/catalog_v1"); gErr == nil {
				var cat struct {
					Accounts []struct {
						BaseURL  string `json:"base_url"`
						ProxyURL string `json:"proxy_url"`
					} `json:"accounts"`
				}
				if json.Unmarshal([]byte(sec.Expose()), &cat) == nil {
					for _, acc := range cat.Accounts {
						secrets = appendURLSecrets(secrets, acc.ProxyURL, acc.BaseURL)
					}
				}
			}
		}
	}
	return secrets
}

func resolveExistingMasterKeyReadOnly(dataDir string) ([]byte, bool) {
	if envVal := strings.TrimSpace(os.Getenv(config.MasterKeyEnvVar)); envVal != "" {
		key, ok := decodeMasterKeyReadOnly(envVal)
		return key, ok
	}
	keyPath := filepath.Join(dataDir, config.MasterKeyFileName)
	info, err := os.Stat(keyPath)
	if err != nil || info.IsDir() {
		return nil, false
	}
	raw, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, false
	}
	defer clear(raw)
	return decodeMasterKeyReadOnly(strings.TrimSpace(string(raw)))
}

func decodeMasterKeyReadOnly(raw string) ([]byte, bool) {
	if len(raw) == hex.EncodedLen(config.MasterKeyBytes) {
		if decoded, err := hex.DecodeString(raw); err == nil && len(decoded) == config.MasterKeyBytes {
			return decoded, true
		}
	}
	if decoded, err := base64.StdEncoding.DecodeString(raw); err == nil && len(decoded) == config.MasterKeyBytes {
		return decoded, true
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(raw); err == nil && len(decoded) == config.MasterKeyBytes {
		return decoded, true
	}
	if len(raw) == config.MasterKeyBytes {
		return []byte(raw), true
	}
	return nil, false
}
