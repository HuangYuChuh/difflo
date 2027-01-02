package vault

import (
	"cmp"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
)

const (
	DefaultRollingLogMaxBytes   int64 = 10 * 1024 * 1024
	DefaultRollingLogMaxBackups int   = 3
)

var ErrInvalidRollingLogPath = errors.New("vault: log file path must not be empty")

// RollingLogConfig configures size-bounded log file rotation.
type RollingLogConfig struct {
	Path       string
	MaxBytes   int64
	MaxBackups int
}

// RollingLogWriter is a thread-safe size-bounded file writer that enforces 0600 file permissions
// and closes active file handles before renaming so rotation and directory cleanup succeed on Windows.
type RollingLogWriter struct {
	mu         sync.Mutex
	path       string
	maxBytes   int64
	maxBackups int
	file       *os.File
	size       int64
	closed     bool
}

// NewRollingLogWriter creates parent directories with 0700 permissions and opens the active log file with 0600 permissions.
func NewRollingLogWriter(cfg RollingLogConfig) (*RollingLogWriter, error) {
	trimmed := strings.TrimSpace(cfg.Path)
	if trimmed == "" {
		return nil, ErrInvalidRollingLogPath
	}
	cleanPath := filepath.Clean(trimmed)
	if err := os.MkdirAll(filepath.Dir(cleanPath), 0o700); err != nil {
		return nil, fmt.Errorf("vault: create log dir: %w", err)
	}
	maxBytes := cfg.MaxBytes
	if maxBytes <= 0 {
		maxBytes = DefaultRollingLogMaxBytes
	}
	maxBackups := cfg.MaxBackups
	if maxBackups <= 0 {
		maxBackups = DefaultRollingLogMaxBackups
	}
	w := &RollingLogWriter{
		path:       cleanPath,
		maxBytes:   maxBytes,
		maxBackups: maxBackups,
	}
	if err := w.openActiveLocked(); err != nil {
		return nil, err
	}
	return w, nil
}

func (w *RollingLogWriter) openActiveLocked() error {
	f, err := os.OpenFile(w.path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return fmt.Errorf("vault: open log file: %w", err)
	}
	if err := os.Chmod(w.path, 0o600); err != nil {
		_ = f.Close()
		return fmt.Errorf("vault: chmod log file: %w", err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return fmt.Errorf("vault: stat log file: %w", err)
	}
	w.file = f
	w.size = info.Size()
	return nil
}

// Write appends p to the active log file, rotating backups first when p would exceed maxBytes.
// Writes arriving after Close return len(p), nil without reopening the file.
func (w *RollingLogWriter) Write(p []byte) (int, error) {
	if w == nil {
		return len(p), nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return len(p), nil
	}
	if len(p) == 0 {
		return 0, nil
	}
	if w.file == nil {
		if err := w.openActiveLocked(); err != nil {
			return 0, err
		}
	}
	if w.size > 0 && w.size+int64(len(p)) > w.maxBytes {
		if err := w.rotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := w.file.Write(p)
	w.size += int64(n)
	return n, err
}

func (w *RollingLogWriter) rotateLocked() error {
	if w.file != nil {
		_ = w.file.Sync()
		closeErr := w.file.Close()
		w.file = nil
		w.size = 0
		if closeErr != nil {
			return fmt.Errorf("vault: close active log before rotate: %w", closeErr)
		}
	}

	w.pruneExcessBackupsLocked()

	for i := w.maxBackups - 1; i >= 1; i-- {
		src := fmt.Sprintf("%s.%d", w.path, i)
		dst := fmt.Sprintf("%s.%d", w.path, i+1)
		if _, err := os.Stat(src); err != nil {
			continue
		}
		_ = os.Remove(dst)
		if err := os.Rename(src, dst); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("vault: rotate log backup %d: %w", i, err)
		}
		_ = os.Chmod(dst, 0o600)
	}

	dst1 := w.path + ".1"
	_ = os.Remove(dst1)
	if err := os.Rename(w.path, dst1); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("vault: rotate active log: %w", err)
	}
	if _, err := os.Stat(dst1); err == nil {
		_ = os.Chmod(dst1, 0o600)
	}

	return w.openActiveLocked()
}

func (w *RollingLogWriter) pruneExcessBackupsLocked() {
	dir := filepath.Dir(w.path)
	prefix := filepath.Base(w.path) + "."
	entries, err := os.ReadDir(dir)
	if err != nil {
		_ = os.Remove(fmt.Sprintf("%s.%d", w.path, w.maxBackups))
		return
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		suffix, ok := strings.CutPrefix(entry.Name(), prefix)
		if !ok || suffix == "" {
			continue
		}
		idx, convErr := strconv.Atoi(suffix)
		if convErr == nil && idx >= w.maxBackups {
			_ = os.Remove(filepath.Join(dir, entry.Name()))
		}
	}
}

// Close flushes and closes the active log file handle and prevents future writes from reopening it.
func (w *RollingLogWriter) Close() error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	w.closed = true
	if w.file == nil {
		return nil
	}
	_ = w.file.Sync()
	err := w.file.Close()
	w.file = nil
	w.size = 0
	return err
}

// ScrubSecrets replaces exact, URL-query-escaped, and URL-path-escaped secret values
// ordered longest-first before running Redact.
func ScrubSecrets(text string, secrets ...string) string {
	return scrubNormalizedSecrets(text, normalizeSecretList(secrets))
}

func scrubNormalizedSecrets(text string, sortedSecrets []string) string {
	if text == "" {
		return ""
	}
	out := text
	for _, sec := range sortedSecrets {
		out = strings.ReplaceAll(out, sec, RedactedPlaceholder)
		if qEsc := url.QueryEscape(sec); qEsc != "" && qEsc != sec && !strings.EqualFold(qEsc, RedactedPlaceholder) {
			out = strings.ReplaceAll(out, qEsc, RedactedPlaceholder)
		}
		if pEsc := url.PathEscape(sec); pEsc != "" && pEsc != sec && !strings.EqualFold(pEsc, RedactedPlaceholder) {
			out = strings.ReplaceAll(out, pEsc, RedactedPlaceholder)
		}
	}
	return Redact(out)
}

func normalizeSecretList(secrets []string) []string {
	if len(secrets) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(secrets))
	out := make([]string, 0, len(secrets))
	for _, raw := range secrets {
		if raw == "" || strings.EqualFold(raw, RedactedPlaceholder) {
			continue
		}
		if _, exists := seen[raw]; exists {
			continue
		}
		seen[raw] = struct{}{}
		out = append(out, raw)
	}
	slices.SortFunc(out, func(a, b string) int {
		if d := cmp.Compare(len(b), len(a)); d != 0 {
			return d
		}
		return cmp.Compare(a, b)
	})
	return out
}

// RedactingWriter scrubs dynamic runtime secrets and applies unified pattern redaction before writing to dst.
type RedactingWriter struct {
	dst     io.Writer
	writeMu sync.Mutex
	mu      sync.RWMutex
	secrets []string
}

// NewRedactingWriter wraps dst with thread-safe dynamic secret scrubbing and serialized writes.
func NewRedactingWriter(dst io.Writer, secrets ...string) *RedactingWriter {
	return &RedactingWriter{
		dst:     dst,
		secrets: normalizeSecretList(secrets),
	}
}

// SetSecrets atomically replaces the dynamic secret list scrubbed on subsequent writes.
func (w *RedactingWriter) SetSecrets(secrets ...string) {
	if w == nil {
		return
	}
	norm := normalizeSecretList(secrets)
	w.mu.Lock()
	w.secrets = norm
	w.mu.Unlock()
}

// Write sanitizes p and writes the redacted bytes atomically to the underlying writer.
func (w *RedactingWriter) Write(p []byte) (int, error) {
	if w == nil || w.dst == nil || len(p) == 0 {
		return len(p), nil
	}
	w.mu.RLock()
	secrets := w.secrets
	w.mu.RUnlock()

	clean := []byte(scrubNormalizedSecrets(string(p), secrets))
	w.writeMu.Lock()
	n, err := w.dst.Write(clean)
	w.writeMu.Unlock()
	if err != nil {
		return 0, err
	}
	if n != len(clean) {
		return 0, io.ErrShortWrite
	}
	return len(p), nil
}
