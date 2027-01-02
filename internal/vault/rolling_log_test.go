package vault

import (
	"bytes"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

func TestRollingLogWriterRotationPermissionsAndCleanClose(t *testing.T) {
	baseDir := t.TempDir()
	logDir := filepath.Join(baseDir, "nested", "logs")
	logPath := filepath.Join(logDir, "difflo.log")

	w, err := NewRollingLogWriter(RollingLogConfig{
		Path:       logPath,
		MaxBytes:   60,
		MaxBackups: 3,
	})
	if err != nil {
		t.Fatalf("NewRollingLogWriter: %v", err)
	}

	for i := 1; i <= 6; i++ {
		line := fmt.Sprintf("entry-%02d-payload-0123456789abcdef\n", i)
		n, wErr := w.Write([]byte(line))
		if wErr != nil || n != len(line) {
			t.Fatalf("write %d: n=%d err=%v", i, n, wErr)
		}
	}

	for _, candidate := range []string{
		logPath,
		logPath + ".1",
		logPath + ".2",
		logPath + ".3",
	} {
		info, statErr := os.Stat(candidate)
		if statErr != nil {
			t.Fatalf("expected %s to exist: %v", candidate, statErr)
		}
		if runtime.GOOS != "windows" && info.Mode().Perm() != 0o600 {
			t.Fatalf("expected 0600 on %s, got %#o", candidate, info.Mode().Perm())
		}
	}
	if _, err := os.Stat(logPath + ".4"); !os.IsNotExist(err) {
		t.Fatalf("expected %s.4 to be pruned, stat err=%v", logPath, err)
	}

	activeData, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("read active log: %v", err)
	}
	if !strings.Contains(string(activeData), "entry-06-") {
		t.Fatalf("expected newest entry in active log, got %q", string(activeData))
	}
	b1, err := os.ReadFile(logPath + ".1")
	if err != nil || !strings.Contains(string(b1), "entry-05-") {
		t.Fatalf("expected entry-05 in .1 backup, got %q err=%v", string(b1), err)
	}

	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if n, err := w.Write([]byte("late-write-after-close\n")); err != nil || n == 0 {
		t.Fatalf("expected clean no-op write after Close, got n=%d err=%v", n, err)
	}

	if err := os.RemoveAll(logDir); err != nil {
		t.Fatalf("RemoveAll(%s) after Close failed (leaked open handle): %v", logDir, err)
	}
	if _, err := os.Stat(logPath); !os.IsNotExist(err) {
		t.Fatalf("expected closed writer not to reopen deleted log file, stat err=%v", err)
	}
}

func TestRedactingWriterConcurrentTeeAndSecretUpdate(t *testing.T) {
	logDir := filepath.Join(t.TempDir(), "concurrent")
	logPath := filepath.Join(logDir, "serve.log")

	rolling, err := NewRollingLogWriter(RollingLogConfig{
		Path:       logPath,
		MaxBytes:   256,
		MaxBackups: 2,
	})
	if err != nil {
		t.Fatalf("NewRollingLogWriter: %v", err)
	}

	var stderrBuf bytes.Buffer

	initSecret := "InitialConfigAPITokenSecret1122"
	dynCookie := "DynamicFlowCookieSecret3344"
	dynCookiePair := "SID=" + dynCookie
	dynCaptcha := "DynamicPoolCaptchaKey5566"
	proxyUser := "ProxyUser7788"
	proxyPass := "ProxyPass9900"
	proxyURL := (&url.URL{
		Scheme: "http",
		User:   url.UserPassword(proxyUser, proxyPass),
		Host:   "127.0.0.1:8899",
	}).String()

	if got := ScrubSecrets("hdr "+dynCookiePair, dynCookie, dynCookiePair); got != "hdr "+RedactedPlaceholder {
		t.Fatalf("expected ScrubSecrets longest-first replacement, got %q", got)
	}

	rw := NewRedactingWriter(io.MultiWriter(&stderrBuf, rolling), initSecret)
	if _, err := rw.Write([]byte("boot token=" + initSecret + " proxy=" + proxyURL + "\n")); err != nil {
		t.Fatalf("initial write: %v", err)
	}

	rw.SetSecrets(initSecret, dynCookie, dynCookiePair, dynCaptcha)

	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				msg := fmt.Sprintf("worker=%d step=%d raw_cookie=%s pool_key=%s Authorization: Bearer LiveBearerTok_%d\n",
					id, j, dynCookie, dynCaptcha, id)
				if _, wErr := rw.Write([]byte(msg)); wErr != nil {
					t.Errorf("concurrent write failed: %v", wErr)
					return
				}
			}
		}(g)
	}
	wg.Wait()

	if err := rolling.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	var allDisk strings.Builder
	allDisk.WriteString(stderrBuf.String())
	for _, suffix := range []string{"", ".1", ".2"} {
		if raw, rErr := os.ReadFile(logPath + suffix); rErr == nil {
			allDisk.Write(raw)
		}
	}
	combined := allDisk.String()
	for _, secret := range []string{
		initSecret,
		dynCookie,
		dynCaptcha,
		proxyUser,
		proxyPass,
		"LiveBearerTok_",
	} {
		if strings.Contains(combined, secret) {
			t.Fatalf("leaked secret in redacted output")
		}
	}
	if !strings.Contains(combined, RedactedPlaceholder) {
		t.Fatalf("expected %s in redacted logs", RedactedPlaceholder)
	}
}
