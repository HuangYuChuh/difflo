package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type klingLoopback struct {
	*klingBrowser
	store  *vault.FileVault
	log    bytes.Buffer
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

func newKlingLoopback(t *testing.T) *klingLoopback {
	t.Helper()
	return newKlingLoopbackWith(t, kling.RegionCN, kling.New)
}

func newKlingLoopbackWith(t *testing.T, region kling.Region, newClient func(kling.Region, vault.Vault, *bool) (*kling.Client, error)) *klingLoopback {
	t.Helper()
	t.Setenv("DIFFLO_MASTER_KEY", "")
	store := openDataDirVault(t, t.TempDir())
	client, err := newClient(region, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	s := &klingLoopback{store: store, cancel: cancel, done: make(chan struct{})}
	s.klingBrowser = newKlingBrowser(client, "studio", ln.Addr(), &s.log)
	go func() {
		defer close(s.done)
		_, s.err = s.run(ctx, ln, false)
	}()
	t.Cleanup(func() { cancel(); s.wait(t) })
	return s
}

func (s *klingLoopback) wait(t *testing.T) {
	t.Helper()
	select {
	case <-s.done:
	case <-time.After(10 * time.Second):
		t.Fatal("授权监听未结束")
	}
}

func (s *klingLoopback) visit(t *testing.T, method, path, origin string, want int) (string, http.Header) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.origin+path, nil)
	if err != nil {
		t.Fatal("无效的本机请求")
	}
	req.Header.Set("Origin", origin)
	client := http.Client{
		Timeout:       60 * time.Second,
		Transport:     &http.Transport{},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("本机请求失败")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("页面状态 %d，期望 %d，不允许缓存", resp.StatusCode, want)
	}
	return string(body), resp.Header
}

func (s *klingLoopback) progressReader(t *testing.T) io.Reader {
	t.Helper()
	client := &http.Client{Timeout: 90 * time.Second, Transport: &http.Transport{}}
	req, err := http.NewRequestWithContext(t.Context(), "GET", s.origin+"/progress", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Origin", s.origin)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close(); client.CloseIdleConnections() })
	if resp.StatusCode != 200 || !strings.Contains(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatal("未能建立进度连接")
	}
	return resp.Body
}

func TestKlingBrowserBeforeConsent(t *testing.T) {
	s := newKlingLoopback(t)
	body, headers := s.visit(t, "GET", "/", "", 200)
	if !strings.Contains(body, "打开 Difflo Read Only") || strings.Contains(body, "Difflo Media") ||
		!strings.Contains(body, "前往可灵官网授权") || headers.Get("Referrer-Policy") != "same-origin" {
		t.Fatal("本机页面缺少只读授权说明或无法发送同源请求")
	}
	if !strings.Contains(body, "同意授权") || !strings.Contains(body, "可灵已连接") || !strings.Contains(body, "积分和模型数量") {
		t.Fatal("离开本机页之前应能看到官网的两个步骤及完成标志")
	}
	s.visit(t, "POST", "/begin", "null", 403)
	s.visit(t, "POST", "/complete", "null", 403)
	s.visit(t, "POST", "/complete", s.origin, 400)
	s.visit(t, "GET", "/progress", "null", 403)
	stream := s.progressReader(t)
	secret := rand.Text()
	unexpected, _ := s.visit(t, "GET", "/"+secret, "", 404)
	reply, h := s.visit(t, "GET", defaultOAuthCallbackPath+"?state="+secret, "", 400)
	if h.Get("Referrer-Policy") != "no-referrer" {
		t.Fatal("回调页面不得外传来源地址")
	}
	s.cancel()
	s.wait(t)
	events, err := io.ReadAll(stream)
	if err != nil || !strings.Contains(string(events), "event: finished") || strings.Contains(string(events), "账号已连接") {
		t.Fatal("取消登录后，原页面没有收到结束消息", err)
	}
	if !errors.Is(s.err, context.Canceled) || len(s.store.List()) != 0 {
		t.Fatal("未点击授权时不应保存任何记录")
	}
	log := s.log.String()
	assertNoSecretLeak(t, "状态参数", log+body+reply+unexpected+string(events), secret)
	for _, stage := range []string{"[listening]", "[page_loaded]", "[progress_opened]", "[unexpected_path]", "[origin_rejected]", "[callback_rejected]"} {
		if !strings.Contains(log, stage) {
			t.Fatal("缺少阶段", stage)
		}
	}
	if !strings.Contains(s.timeoutError().Error(), "[not_started]") {
		t.Fatal("等待点击授权时未识别用户所处阶段")
	}
}

func TestKlingGlobalPageShowsRegionAndWaitsForReadback(t *testing.T) {
	s := newKlingLoopbackWith(t, kling.RegionGlobal, kling.New)
	body, _ := s.visit(t, "GET", "/", "", 200)
	if !strings.Contains(body, "海外站 · kling.ai") || strings.Contains(body, "klingai.com") ||
		!strings.Contains(body, "打开 Difflo Read Only") {
		t.Fatal("海外站入口需要明确站点和授权应用")
	}
	stream := s.progressReader(t)
	s.cancel()
	s.wait(t)
	events, err := io.ReadAll(stream)
	if err != nil || !strings.Contains(string(events), "本机正在等待授权") ||
		strings.Contains(string(events), "event: verified") || strings.Contains(string(events), "已连接") {
		t.Fatal("仅打开本机页面不能显示授权成功", err)
	}
}

func TestKlingMediaReturnButton(t *testing.T) {
	s := newKlingLoopbackWith(t, kling.RegionCN, kling.NewGenerationClient)
	body, _ := s.visit(t, "GET", "/", "", 200)
	if !strings.Contains(body, "中国站 · klingai.com") ||
		!strings.Contains(body, "打开 Difflo Media") || strings.Contains(body, "Difflo Read Only") {
		t.Fatal("返回按钮应与当前注册的应用名称一致")
	}
}

func (s *klingLoopback) submitAddress(t *testing.T, address string, want int) {
	t.Helper()
	values := url.Values{"callback": {address}}
	req, err := http.NewRequestWithContext(t.Context(), "POST", s.origin+"/complete", strings.NewReader(values.Encode()))
	if err != nil {
		t.Fatal("无法构造本机表单")
	}
	req.Header.Set("Origin", s.origin)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	client := &http.Client{Transport: &http.Transport{}, Timeout: 10 * time.Second}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("提交本机表单失败")
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != want || resp.Header.Get("Cache-Control") != "no-store" {
		t.Fatalf("补交结果 %d，预期 %d", resp.StatusCode, want)
	}
	assertNoSecretLeak(t, "本机表单", string(body), address)
}

func TestKlingBrowserNoPage(t *testing.T) {
	s := newKlingLoopback(t)
	s.cancel()
	s.wait(t)
	if !strings.Contains(s.timeoutError().Error(), "[page_not_opened]") {
		t.Fatal("未访问本机入口时不应归因为官网无回调")
	}
}

func TestKlingPendingReservationAcrossVaults(t *testing.T) {
	t.Setenv("DIFFLO_MASTER_KEY", "")
	dir := t.TempDir()
	layout := mcpclient.PrefixKeyLayout(kling.TokenPrefix+"cn/", kling.PendingPrefix+"cn/")
	client := func() *mcpclient.OAuthClient {
		return mcpclient.NewOAuthClient(mcpclient.OAuthConfig{Vault: openDataDirVault(t, dir), KeyLayout: layout})
	}
	const account = "studio"
	first, second := client(), client()
	begin := make(chan struct{})
	done := make(chan error, 2)
	for _, c := range []*mcpclient.OAuthClient{first, second} {
		go func() {
			<-begin
			req := mcpclient.PendingSession{AccountID: account, State: rand.Text(), CreatedAt: time.Now().UTC()}
			done <- c.ReservePendingSession(account, req, kling.LoginTimeout)
		}()
	}
	close(begin)
	a, b := <-done, <-done
	if a != nil {
		a, b = b, a
	}
	if a != nil || !errors.Is(b, mcpclient.ErrLoginPending) {
		t.Fatal("同时发起登录时只能写入一个请求")
	}
}

func TestKlingPendingOwnership(t *testing.T) {
	t.Setenv("DIFFLO_MASTER_KEY", "")
	dir := t.TempDir()
	cfg := mcpclient.OAuthConfig{
		Vault:     openDataDirVault(t, dir),
		KeyLayout: mcpclient.PrefixKeyLayout(kling.TokenPrefix+"cn/", kling.PendingPrefix+"cn/"),
	}
	first := mcpclient.NewOAuthClient(cfg)
	cfg.Vault = openDataDirVault(t, dir)
	second := mcpclient.NewOAuthClient(cfg)
	const account = "studio"
	older, newer := rand.Text(), rand.Text()
	for _, state := range []string{older, newer} {
		if err := first.SavePendingSession(account, mcpclient.PendingSession{AccountID: account, State: state}); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := second.ConsumePendingSession(account, older); ok || err != nil {
		t.Fatal("旧窗口不能清除新窗口的请求", err)
	}
	results := make(chan bool, 2)
	var wg sync.WaitGroup
	for _, client := range []*mcpclient.OAuthClient{first, second} {
		wg.Go(func() {
			ok, err := client.ConsumePendingSession(account, newer)
			if err != nil {
				t.Error(err)
			}
			results <- ok
		})
	}
	wg.Wait()
	if <-results == <-results {
		t.Fatal("两个窗口只能有一个取到当前请求")
	}
	if _, err := first.LoadPendingSession(account); !errors.Is(err, mcpclient.ErrTokenMissing) {
		t.Fatal("已用的授权请求仍然存在", err)
	}
}
