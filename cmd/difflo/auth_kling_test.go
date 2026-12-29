package main

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

func runKlingAuth(t *testing.T, dir string, input io.Reader, want int, args ...string) (string, string) {
	t.Helper()
	var out, diagnostic bytes.Buffer
	argv := append([]string{"auth"}, args...)
	argv = append(argv, "--data-dir", dir)
	if code := run(t.Context(), argv, input, &out, &diagnostic, serveHooks{}); code != want {
		t.Fatalf("命令退出码 %d，预期 %d", code, want)
	}
	return out.String(), diagnostic.String()
}

func TestKlingAuthRejectsInvalidArgsBeforeOpeningVault(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "unused")
	secret := rand.Text()
	for _, args := range [][]string{
		{"kling-login"},
		{"kling-login", "--account", "x/y"},
		{"kling-login", "--account", "cn", "--region", secret},
		{"kling-login", "--account", "cn", "--check", "--browser"},
		{"kling-login", "--account", "cn", "--listen", "--browser"},
		{"kling-login", "--account", "cn", "--listen", "--check"},
		{"kling-login", "--account", "cn", "--listen", "--callback-stdin"},
		{"kling-login", "--account", "cn", "--check", "--callback-stdin"},
		{"kling-login", "--account", "cn", "--browser", "--callback-stdin"},
		{"kling-login", "--account", "cn", "--callback-stdin"},
		{"kling-login", "--account", "cn", "--check-task-stdin"},
		{"kling-login", "--account", "cn", "--callback-url", secret},
	} {
		out, diag := runKlingAuth(t, dir, nil, 2, args...)
		assertNoSecretLeak(t, "invalid arguments", out+diag, secret)
	}
	for _, prefix := range []string{kling.PendingPrefix, kling.TokenPrefix} {
		out, diag := runKlingAuth(t, dir, strings.NewReader(secret), 2, "set-key", "--stdin", "--key", prefix+"cn/private")
		assertNoSecretLeak(t, "reserved key", out+diag, secret)
		if !strings.Contains(diag, "reserved") {
			t.Fatal("内部凭据键必须保留")
		}
	}
	for _, input := range []string{"  \r\n", strings.Repeat(secret, maxStdinSecretBytes/len(secret)+1)} {
		runKlingAuth(t, dir, strings.NewReader(input), 2, "kling-login", "--account", "cn", "--callback-stdin")
	}
	for _, action := range []string{"--allow-generation", "--check", "--callback-stdin", "--listen", "--browser"} {
		runKlingAuth(t, dir, strings.NewReader(secret), 2, "kling-login", "--account", "cn", "--check-task-stdin", action)
	}
	for _, input := range []string{" ", strings.Repeat(secret, 16), "https://kling.ai/?id=" + secret} {
		out, diag := runKlingAuth(t, dir, strings.NewReader(input), 2, "kling-login", "--account", "cn", "--check-task-stdin")
		assertNoSecretLeak(t, "invalid generation ID", out+diag, secret)
	}
	if _, err := os.Stat(dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("参数错误时不能创建凭据库")
	}
}

func TestKlingCallbackStdinAndPendingKeyPrivacy(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	const name = "cn"
	auth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault:     openDataDirVault(t, dir),
		KeyLayout: mcpclient.PrefixKeyLayout(kling.TokenPrefix+"cn/", kling.PendingPrefix+"cn/"),
	})
	pkce, err := mcpclient.GeneratePKCEPair()
	if err != nil {
		t.Fatal(err)
	}
	p := mcpclient.PendingSession{
		AccountID: name, Endpoint: "https://klingai.com/mcp", Resource: "https://klingai.com/mcp",
		RedirectURI:   "http://" + defaultLoopbackHost + defaultOAuthCallbackPath,
		TokenEndpoint: "https://klingai.com/auth/token", State: rand.Text(),
		ClientID: rand.Text(), Verifier: pkce.Verifier, CreatedAt: time.Now(),
	}
	if err := auth.SavePendingSession(name, p); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, config.VaultFileName))
	if err != nil {
		t.Fatal(err)
	}
	assertNoSecretLeak(t, "encrypted pending login", string(raw), p.State, p.Verifier.Expose(), p.ClientID, p.RedirectURI)
	out, diag := runKlingAuth(t, dir, nil, 0, "list")
	var listed authListOutput
	if err := json.Unmarshal([]byte(out), &listed); err != nil || len(listed.Keys) != 0 {
		t.Fatal("auth list 不应列出等待回调的凭据")
	}
	assertNoSecretLeak(t, "auth list", out+diag, p.State, p.Verifier.Expose())
	out, diag = runKlingAuth(t, dir, nil, 1, "kling-login", "--account", name, "--check")
	if !strings.Contains(diag, "[login_pending]") || !strings.Contains(diag, "打开 Difflo Read Only") ||
		!strings.Contains(diag, dir) || out != "" {
		t.Fatal("账号仍待授权时应给出恢复提示")
	}
	assertNoSecretLeak(t, "pending check", diag, p.State, p.Verifier.Expose(), p.ClientID, p.RedirectURI)
	reason := rand.Text()
	url := p.RedirectURI + "?state=" + p.State + "&error=access_denied&error_description=" + reason
	complete := func(region string) string {
		out, diag := runKlingAuth(t, dir, strings.NewReader(url+"\r\n"), 1,
			"kling-login", "--account", name, "--region", region, "--callback-stdin")
		assertNoSecretLeak(t, "callback", out+diag, p.State, reason, p.Verifier.Expose())
		return diag
	}
	if !strings.Contains(complete("global"), "no matching login") {
		t.Fatal("海外站接受了中国站回调")
	}
	if !strings.Contains(complete("cn"), "authorization was denied") {
		t.Fatal("未识别授权拒绝")
	}
	if !strings.Contains(complete("cn"), "no matching login") || len(openDataDirVault(t, dir).List()) != 0 {
		t.Fatal("拒绝后的回调不能重复使用")
	}
	_, diag = runKlingAuth(t, dir, nil, 1, "kling-login", "--account", name, "--check")
	if !strings.Contains(diag, "no matching login") {
		t.Fatal("没有授权时应报告未登录")
	}
}

func TestCheckTaskRequiresSavedLogin(t *testing.T) {
	setIsolatedHome(t)
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	id := rand.Text()
	for _, region := range []string{"cn", "global"} {
		out, diag := runKlingAuth(t, dir, strings.NewReader(id+"\r\n"), 1,
			"kling-login", "--account", t.Name(), "--region", region, "--check-task-stdin")
		assertNoSecretLeak(t, "check task", out+diag, id)
		if out != "" || !strings.Contains(diag, "no matching login") || len(openDataDirVault(t, dir).List()) != 0 {
			t.Fatal("核验现有任务不能启动新授权")
		}
	}
}
