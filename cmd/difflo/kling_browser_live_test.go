//go:build klinglive

package main

import (
	"context"
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// 持有凭据库的锁，确保回调连接在命令完成核验前关闭。
func (s *klingLoopback) disconnectBeforeVerification(req *http.Request) error {
	return s.store.Update(func(vault.Vault) error {
		conn, err := net.DialTimeout("tcp4", req.Host, 5*time.Second)
		if err != nil {
			return err
		}
		if err := req.Write(conn); err != nil {
			return errors.Join(err, conn.Close())
		}
		select {
		case <-s.received:
			return conn.Close()
		case <-time.After(5 * time.Second):
			return errors.Join(errors.New("本机未收到回调"), conn.Close())
		}
	})
}

// 真实注册只读应用，检查本机跳转及拒绝路径，不打开官网，也不申请生成。
func TestLiveKlingBrowserHandshake(t *testing.T) {
	t.Run("cn", func(t *testing.T) {
		checkKlingBrowserHandshake(t, kling.RegionCN, "klingai.com")
	})
	t.Run("global", func(t *testing.T) {
		checkKlingBrowserHandshake(t, kling.RegionGlobal, "kling.ai")
	})
}

func checkKlingBrowserHandshake(t *testing.T, region kling.Region, host string) {
	t.Helper()
	s := newKlingLoopbackWith(t, region, kling.New)
	s.visit(t, "GET", "/", "", 200)
	stream := s.progressReader(t)
	body, h := s.visit(t, "POST", "/begin", s.origin, 303)
	if body != "" {
		t.Fatal("跳转页不应将授权参数写进正文")
	}
	link := h.Get("Location")
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.Host != host || u.Path != "/auth/authorize" {
		t.Fatal("未跳转到所选区域的可灵授权页")
	}
	q := u.Query()
	if q.Get("resource") != "https://"+host+"/mcp/plugin" {
		t.Fatal("新授权必须绑定所选区域的插件地址")
	}
	if q.Get("redirect_uri") != s.origin+defaultOAuthCallbackPath || q.Get("scope") != "generation.read account.credit.read" ||
		q.Get("state") == "" || q.Get("code_challenge") == "" || q.Get("code_challenge_method") != "S256" {
		t.Fatal("授权范围、回调地址或 PKCE 异常")
	}
	_, again := s.visit(t, "POST", "/begin", s.origin, 303)
	if again.Get("Location") != link {
		t.Fatal("重复点击不应改变本次授权")
	}
	if message := s.timeoutError().Error(); !strings.Contains(message, "[callback_missing]") ||
		!strings.Contains(message, "打开 Difflo Read Only") {
		t.Fatal("回调超时后应提示下次如何从官网返回")
	}
	reason := rand.Text()
	s.visit(t, "GET", "/unexpected?state="+reason, "", 400)
	s.visit(t, "POST", defaultOAuthCallbackPath, s.origin, 400)
	s.visit(t, "GET", defaultOAuthCallbackPath+"?state="+reason+"&state="+reason, "", 400)
	bad, _ := s.visit(t, "GET", defaultOAuthCallbackPath+"?state="+reason, "", 400)
	denied := url.Values{"state": {q.Get("state")}, "error": {"access_denied"}, "error_description": {reason}}
	reply, _ := s.visit(t, "GET", defaultOAuthCallbackPath+"?"+denied.Encode(), "", 403)
	s.wait(t)
	if s.err == nil || !strings.Contains(s.err.Error(), "[denied]") || !strings.Contains(reply, "未授予权限") ||
		!strings.Contains(s.timeoutError().Error(), "[callback_rejected]") || len(s.store.List()) != 0 {
		t.Fatal("拒绝授权后必须提示失败且不得留下凭据")
	}
	for _, phase := range []string{"[progress_opened]", "[redirect_sent]", "[redirect_reused]", "打开 Difflo Read Only", "原因 path", "原因 method", "原因 parameters", "原因 state", "[callback_received]"} {
		if !strings.Contains(s.log.String(), phase) {
			t.Fatal("缺少阶段", phase)
		}
	}
	events, err := io.ReadAll(stream)
	if err != nil || !strings.Contains(string(events), "event: finished") || !strings.Contains(string(events), "未授予权限") {
		t.Fatal("进度页未收到授权拒绝结果", err)
	}
	assertNoSecretLeak(t, "授权诊断", s.log.String()+reply+bad+s.err.Error()+string(events), link, q.Get("state"), reason, q.Get("client_id"))
}

// 使用真实注册的回调地址和 state，省略授权码，不向可灵换取凭据。
func TestLiveKlingBrowserDisconnect(t *testing.T) {
	s := newKlingLoopback(t)
	s.visit(t, "GET", "/", "", 200)
	stream := s.progressReader(t)
	_, h := s.visit(t, "POST", "/begin", s.origin, 303)
	link, err := url.Parse(h.Get("Location"))
	if err != nil || link.Query().Get("redirect_uri") != s.origin+defaultOAuthCallbackPath || link.Query().Get("state") == "" {
		t.Fatal("未取得本次注册的本机回调地址")
	}
	query := url.Values{"state": {link.Query().Get("state")}}
	req, err := http.NewRequest(http.MethodGet, link.Query().Get("redirect_uri")+"?"+query.Encode(), nil)
	if err != nil {
		t.Fatal("无法构造本机请求")
	}
	if err := s.disconnectBeforeVerification(req); err != nil {
		t.Fatal(err)
	}
	s.wait(t)
	events, err := io.ReadAll(stream)
	if err != nil || s.err == nil || !strings.Contains(s.err.Error(), "[missing_code]") ||
		!strings.Contains(string(events), "event: finished") || !strings.Contains(string(events), "未收到唯一的授权码") ||
		len(s.store.List()) != 0 {
		t.Fatal("回调连接关闭后，进度页和命令必须保留核验结果")
	}
	assertNoSecretLeak(t, "断开后的诊断", s.log.String()+s.err.Error()+string(events), link.String(), query.Get("state"))
}

func TestLiveKlingCancelKeepsPending(t *testing.T) {
	s := newKlingLoopback(t)
	s.visit(t, "GET", "/", "", 200)
	_, h := s.visit(t, "POST", "/begin", s.origin, 303)
	s.cancel()
	s.wait(t)
	if !errors.Is(s.err, context.Canceled) {
		t.Fatal("未观察到终端取消")
	}
	if !strings.Contains(s.log.String(), "[canceled]") || !strings.Contains(s.log.String(), s.expiresAt.Local().Format("15:04:05")) {
		t.Fatal("取消等待时应告知用户恢复方式及原截止时间")
	}
	waiting, err := s.client.ResumeLogin(s.account)
	if err != nil || waiting == nil || waiting.AuthorizeURL != h.Get("Location") || !waiting.ExpiresAt.Equal(s.expiresAt) {
		t.Fatal("取消等待不应清除有效的授权请求")
	}
	q := url.Values{"state": {s.state}, "error": {"access_denied"}}
	_, err = s.client.CompleteLogin(t.Context(), s.account, waiting.RedirectURI+"?"+q.Encode())
	var failure *kling.LoginError
	if !errors.As(err, &failure) || failure.Stage != "denied" || len(s.store.List()) != 0 {
		t.Fatal("恢复后的拒绝回调必须消耗原请求")
	}
}

func TestLiveKlingManualReturn(t *testing.T) {
	s := newKlingLoopback(t)
	html, _ := s.visit(t, "GET", "/", "", 200)
	if !strings.Contains(html, `method="post" action="/complete"`) {
		t.Fatal("应提供仅在本机补交的表单")
	}
	_, h := s.visit(t, "POST", "/begin", s.origin, 303)
	u, err := url.Parse(h.Get("Location"))
	if err != nil || u.Query().Get("state") == "" {
		t.Fatal("没有授权请求")
	}
	state := u.Query().Get("state")
	denied := url.Values{"state": {state}, "error": {"access_denied"}}
	redirect := u.Query().Get("redirect_uri")
	s.submitAddress(t, redirect+"?"+denied.Encode()+"&state="+state, 400)
	s.submitAddress(t, redirect+"?"+denied.Encode(), 403)
	s.wait(t)
	if s.err == nil || !strings.Contains(s.err.Error(), "[denied]") ||
		!strings.Contains(s.log.String(), "[manual_callback]") || len(s.store.List()) != 0 {
		t.Fatal("应报告拒绝授权并清理待授权记录")
	}
	assertNoSecretLeak(t, "本机补交日志", s.log.String()+s.err.Error(), state, u.String())
}

// 第二个窗口不能让原窗口已发出的只读授权失效。
func TestLiveKlingSecondLoginKeepsOriginal(t *testing.T) {
	s := newKlingLoopback(t)
	s.visit(t, "GET", "/", "", 200)
	_, headers := s.visit(t, "POST", "/begin", s.origin, 303)
	link, err := url.Parse(headers.Get("Location"))
	if err != nil || link.Query().Get("state") == "" {
		t.Fatal("缺少原始授权请求")
	}
	other, err := kling.New(kling.RegionCN, s.store, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = browserKlingLogin(t.Context(), other, s.account, io.Discard, false)
	if err == nil || !strings.Contains(err.Error(), "[login_pending]") || !strings.Contains(err.Error(), "--callback-stdin") ||
		!strings.Contains(err.Error(), s.expiresAt.Local().Format("15:04:05")) {
		t.Fatal("端口仍被占用时应提示已有请求、截止时间及补交方式")
	}
	assertNoSecretLeak(t, "占用端口时的提示", err.Error(), s.state, link.String(), link.Query().Get("client_id"))
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	_, err = other.BeginLogin(t.Context(), s.account, "http://"+ln.Addr().String()+defaultOAuthCallbackPath)
	var failure *kling.LoginError
	if !errors.As(err, &failure) || failure.Stage != "login_pending" {
		t.Fatal("另一端口必须明确提醒用户原请求仍在等待")
	}
	resumed, err := other.ResumeLogin(s.account)
	if err != nil || resumed == nil || resumed.AuthorizeURL != link.String() ||
		!resumed.ExpiresAt.Equal(s.expiresAt) || resumed.RedirectURI != s.origin+defaultOAuthCallbackPath {
		t.Fatal("恢复后应使用原请求、原端口和原有效期")
	}
	query := url.Values{"state": {link.Query().Get("state")}}
	s.submitAddress(t, resumed.RedirectURI+"?"+query.Encode(), 400)
	s.submitAddress(t, resumed.RedirectURI+"/other?"+query.Encode(), 400)
	s.submitAddress(t, s.origin+"/begin?"+query.Encode(), 400)
	s.visit(t, "GET", defaultOAuthCallbackPath+"?"+query.Encode(), "", 400)
	s.wait(t)
	if s.err == nil || !strings.Contains(s.err.Error(), "[missing_code]") {
		t.Fatal("原始请求的回调标识应继续有效")
	}
}
