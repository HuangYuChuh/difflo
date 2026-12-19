//go:build klinglive

package main

import (
	"crypto/rand"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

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
	s := newKlingLoopback(t)
	s.visit(t, "GET", "/", "", 200)
	stream := s.progressReader(t)
	body, h := s.visit(t, "POST", "/begin", s.origin, 303)
	if body != "" {
		t.Fatal("跳转页不应将授权参数写进正文")
	}
	link := h.Get("Location")
	u, err := url.Parse(link)
	if err != nil || u.Scheme != "https" || u.Host != "klingai.com" || u.Path != "/auth/authorize" {
		t.Fatal("未跳转到可灵中国站")
	}
	q := u.Query()
	if q.Get("redirect_uri") != s.origin+defaultOAuthCallbackPath || q.Get("scope") != "generation.read account.credit.read" ||
		q.Get("state") == "" || q.Get("code_challenge_method") != "S256" {
		t.Fatal("授权范围、回调地址或 PKCE 异常")
	}
	_, again := s.visit(t, "POST", "/begin", s.origin, 303)
	if again.Get("Location") != link {
		t.Fatal("重复点击不应改变本次授权")
	}
	if !strings.Contains(s.timeoutError().Error(), "[callback_missing]") {
		t.Fatal("未能诊断等待回调")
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
	for _, phase := range []string{"[redirect_sent]", "原因 path", "原因 method", "原因 parameters", "原因 state", "[callback_received]"} {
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
