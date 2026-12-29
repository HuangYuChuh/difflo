package main

import (
	"context"
	"crypto/rand"
	_ "embed"
	"errors"
	"fmt"
	"html/template"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
)

//go:embed kling_login.html
var klingLoginHTML string

var klingLoginPage = template.Must(template.New("login").Parse(klingLoginHTML))

type klingPage struct {
	status                     int
	redirect                   string
	Title, Detail, Application string
	Region                     kling.Region
	Nonce                      string
	Start                      bool
	Report                     *kling.Report
}

type klingVisit struct {
	request *http.Request
	reply   chan klingPage
}

// 登录命令串行处理请求，重复点击不会创建第二份授权。
type klingBrowser struct {
	client   *kling.Client
	account  string
	origin   string
	progress *log.Logger
	visits   chan klingVisit
	stopped  chan struct{}
	sent     chan struct{}
	received chan struct{}
	outcome  string
	verified bool

	loaded              bool
	authorizeURL, state string
	rejected            string
	expiresAt           time.Time
}

func newKlingBrowser(c *kling.Client, account string, addr net.Addr, stderr io.Writer) *klingBrowser {
	return &klingBrowser{
		client: c, account: account, origin: "http://" + addr.String(),
		progress: log.New(stderr, "difflo kling ", log.Ltime),
		visits:   make(chan klingVisit), stopped: make(chan struct{}),
		sent: make(chan struct{}), received: make(chan struct{}),
	}
}

func (b *klingBrowser) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h := w.Header()
	h.Set("Cache-Control", "no-store")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; base-uri 'none'")
	h.Set("Connection", "close")
	if r.Method == http.MethodGet && r.RequestURI == "/progress" {
		b.stream(w, r)
		return
	}

	visit := klingVisit{request: r, reply: make(chan klingPage)}
	select {
	case b.visits <- visit:
	case <-b.stopped:
		w.WriteHeader(http.StatusGone)
		return
	}
	page := <-visit.reply
	if page.redirect != "" {
		h.Set("Location", page.redirect)
		w.WriteHeader(http.StatusSeeOther)
		if err := http.NewResponseController(w).Flush(); err != nil {
			b.progress.Print("[redirect_failed] 跳转未能写入本机连接，请重新打开本机入口")
		} else {
			b.progress.Print("[redirect_sent] 已向本机连接发送官网跳转")
		}
		return
	}
	if page.Start {
		// 同源表单必须发送 Origin，离开本机时仍不传 Referer。
		h.Set("Referrer-Policy", "same-origin")
	}
	page.Region = b.client.Region()
	page.Nonce = rand.Text()
	h.Set("Content-Security-Policy", h.Get("Content-Security-Policy")+"; connect-src 'self'; script-src 'nonce-"+page.Nonce+"'")
	h.Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(page.status)
	if err := klingLoginPage.Execute(w, page); err != nil {
		b.progress.Print("[page_write_failed] 浏览器未接收完整页面，请查看终端结果")
	}
}

func browserKlingLogin(ctx context.Context, c *kling.Client, account string, stderr io.Writer, open bool) (kling.Report, error) {
	waiting, err := c.ResumeLogin(account)
	if err != nil {
		return kling.Report{}, err
	}
	address := "127.0.0.1:0"
	if waiting != nil {
		u, err := url.Parse(waiting.RedirectURI)
		if err != nil {
			return kling.Report{}, errors.New("[pending_load] 原回调地址无效")
		}
		address = u.Host
	}
	ln, err := net.Listen("tcp4", address)
	if err != nil {
		if waiting != nil {
			return kling.Report{}, fmt.Errorf("[login_pending] 原回调端口无法监听，请查看原来的 Difflo 窗口。%s"+
				"若原进程已经退出，可在 %s 前用 --callback-stdin 在本机补交已有回调，或等到期后重新授权。%w",
				klingReturnHint(c), waiting.ExpiresAt.Local().Format("15:04:05"), err)
		}
		return kling.Report{}, fmt.Errorf("[listen] %w", err)
	}
	b := newKlingBrowser(c, account, ln.Addr(), stderr)
	if waiting != nil {
		if err := b.useLogin(waiting); err != nil {
			return kling.Report{}, errors.Join(err, ln.Close())
		}
	}
	return b.run(ctx, ln, open)
}

func (b *klingBrowser) run(ctx context.Context, ln net.Listener, open bool) (_ kling.Report, loginErr error) {
	server := &http.Server{Handler: b, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, MaxHeaderBytes: 32 << 10}
	serveErr := make(chan error, 1)
	go func() { serveErr <- server.Serve(ln) }()
	defer func() {
		if b.outcome == "" {
			b.outcome = "本次连接已结束，请查看终端中的诊断结果。"
		}
		close(b.stopped)
		drain, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		if err := server.Shutdown(drain); err != nil {
			loginErr = errors.Join(loginErr, err, server.Close())
		}
		if loginErr != nil && b.state != "" && !time.Now().Before(b.expiresAt) {
			loginErr = errors.Join(loginErr, b.client.CancelLogin(b.account, b.state))
		}
	}()

	remaining := kling.LoginTimeout
	if b.state != "" {
		b.progress.Printf("[resumed] 已恢复同一次授权。请在本机打开 %s/ ，有效至 %s。%s",
			b.origin, b.expiresAt.Local().Format("15:04:05"), klingReturnHint(b.client))
		remaining = time.Until(b.expiresAt)
	} else {
		b.progress.Printf("[listening] 在这台电脑打开 %s/ 并点击「前往可灵官网授权」", b.origin)
	}
	launched := make(chan error, 1)
	if open {
		launchCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { launched <- openKlingBrowser(launchCtx, b.origin+"/") }()
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	for {
		select {
		case err := <-launched:
			if err != nil {
				return kling.Report{}, fmt.Errorf("[browser_launch] %w", err)
			}
			b.progress.Print("[browser_launch] 系统已接收打开请求")
		case v := <-b.visits:
			started := b.state != ""
			page, err := b.handle(ctx, v.request)
			if !started && b.state != "" {
				timer.Reset(time.Until(b.expiresAt))
			}
			v.reply <- page
			if err != nil {
				b.outcome = page.Title + "。" + page.Detail
				return kling.Report{}, err
			}
			if page.Report != nil {
				b.verified = true
				b.outcome = "授权已保存。Difflo 已在本机读回凭据并核实账号、积分和模型。"
				return *page.Report, nil
			}
		case err := <-serveErr:
			return kling.Report{}, fmt.Errorf("[listener] %w", err)
		case <-ctx.Done():
			if b.state != "" && time.Now().Before(b.expiresAt) {
				b.outcome = "本机等待已中断，请在 " + b.expiresAt.Local().Format("15:04:05") + " 前重新运行同一登录命令，继续本次授权。"
				b.progress.Print("[canceled] " + b.outcome)
			}
			return kling.Report{}, ctx.Err()
		case <-timer.C:
			err := b.timeoutError()
			b.outcome = "本次授权已超时。" + err.Error()
			return kling.Report{}, err
		}
	}
}

func (b *klingBrowser) timeoutError() error {
	switch {
	case !b.loaded && b.state == "":
		return errors.New("[page_not_opened] 本机页面未收到访问请求")
	case b.state == "":
		return errors.New("[not_started] 本机页面已打开，未收到前往官网的请求")
	case b.rejected != "":
		return fmt.Errorf("[callback_rejected] 收到回调但未通过校验，最后原因 %s", b.rejected)
	default:
		return fmt.Errorf("[callback_missing] 有效期内未收到回调。下次授权时，%s", klingReturnHint(b.client))
	}
}

func (b *klingBrowser) handle(ctx context.Context, r *http.Request) (klingPage, error) {
	if "http://"+r.Host != b.origin || r.URL.IsAbs() {
		if r.URL.Path == defaultOAuthCallbackPath {
			return b.reject("host")
		}
		b.progress.Print("[host_rejected] 请求地址与本机入口不符")
		return klingPage{status: http.StatusBadRequest, Title: "请打开终端中的本机地址"}, nil
	}
	if r.Method == http.MethodGet && r.RequestURI == "/" {
		if !b.loaded {
			b.progress.Print("[page_loaded] 已访问本机页面，等待点击授权按钮")
			b.loaded = true
		}
		return klingPage{status: http.StatusOK, Title: "连接可灵账号", Application: b.client.LoginName(), Start: true}, nil
	}
	if r.Method == http.MethodPost && (r.RequestURI == "/begin" || r.RequestURI == "/complete") {
		if !b.loaded || r.Header.Get("Origin") != b.origin {
			b.progress.Print("[origin_rejected] 请在本机页面发起授权")
			return klingPage{status: http.StatusForbidden, Title: "请在本机页面发起授权"}, nil
		}
		if r.RequestURI == "/complete" {
			return b.manual(ctx, r)
		}
		return b.begin(ctx)
	}
	if r.URL.EscapedPath() != defaultOAuthCallbackPath {
		if r.URL.Query().Has("state") {
			return b.reject("path")
		}
		if r.URL.Path != "/favicon.ico" {
			b.progress.Print("[unexpected_path] 本机收到未知路径的请求")
		}
		return klingPage{status: http.StatusNotFound, Title: "请核对本机地址"}, nil
	}
	if r.Method != http.MethodGet {
		return b.reject("method")
	}
	return b.complete(ctx, r.URL.RawQuery)
}

// 手动补交只接收本次回调。复制不完整时保留原请求，绝不访问输入的网址。
func (b *klingBrowser) manual(ctx context.Context, r *http.Request) (klingPage, error) {
	invalid := klingPage{status: http.StatusBadRequest, Title: "回调地址与此次授权不符",
		Detail: "请回到原进度页，核对同一个标签页中的完整本机地址。"}
	if b.state == "" || r.ContentLength > maxStdinSecretBytes {
		return invalid, nil
	}
	r.Body = http.MaxBytesReader(nil, r.Body, maxStdinSecretBytes)
	if err := r.ParseForm(); err != nil || len(r.PostForm) != 1 || len(r.PostForm["callback"]) != 1 {
		return invalid, nil
	}
	raw, ok := strings.CutPrefix(strings.TrimSpace(r.PostForm.Get("callback")), b.origin+defaultOAuthCallbackPath+"?")
	if !ok || strings.ContainsAny(raw, "#\r\n") {
		return invalid, nil
	}
	q, err := url.ParseQuery(raw)
	if err != nil || len(q["state"]) != 1 || !constantTimeStateEqual(b.state, q.Get("state")) {
		return invalid, nil
	}
	hasCode := len(q["code"]) == 1 && strings.TrimSpace(q.Get("code")) != "" && !q.Has("error")
	denied := len(q["error"]) == 1 && q.Get("error") == "access_denied" && !q.Has("code")
	if !hasCode && !denied {
		return invalid, nil
	}
	b.progress.Print("[manual_callback] 已收到本机补交的回调")
	return b.complete(ctx, raw)
}

func (b *klingBrowser) complete(ctx context.Context, rawQuery string) (klingPage, error) {
	q, err := url.ParseQuery(rawQuery)
	if err != nil || len(q["state"]) != 1 {
		return b.reject("parameters")
	}
	if !constantTimeStateEqual(b.state, q.Get("state")) {
		return b.reject("state")
	}
	b.progress.Print("[callback_received] 回调已匹配，正在向可灵核验")
	close(b.received)
	// 关闭浏览器标签页不会中断已进入核验阶段的命令。
	report, err := b.client.CompleteLogin(ctx, b.account, b.origin+defaultOAuthCallbackPath+"?"+rawQuery)
	if err != nil {
		return loginFailure(err)
	}
	b.progress.Print("[verified] 已查到模型和积分，已保存并读回授权")
	return klingPage{status: http.StatusOK, Title: "可灵账号已连接", Report: &report}, nil
}

func (b *klingBrowser) begin(ctx context.Context) (klingPage, error) {
	if b.authorizeURL == "" {
		b.progress.Print("[begin] 已点击授权按钮，正在向可灵注册")
		login, err := b.client.BeginLogin(ctx, b.account, b.origin+defaultOAuthCallbackPath)
		if err != nil {
			return loginFailure(err)
		}
		if err := b.useLogin(login); err != nil {
			return loginFailure(err)
		}
		b.progress.Printf("[redirect] 等待回调至 %s。%s", b.expiresAt.Local().Format("15:04:05"), klingReturnHint(b.client))
	} else {
		b.progress.Print("[redirect_reused] 继续同一次授权。", klingReturnHint(b.client))
	}
	return klingPage{redirect: b.authorizeURL}, nil
}

func (b *klingBrowser) useLogin(login *kling.LoginRequest) error {
	u, err := url.Parse(login.AuthorizeURL)
	if err != nil || u.Query().Get("state") == "" || u.Query().Get("redirect_uri") != b.origin+defaultOAuthCallbackPath {
		return errors.New("invalid authorization URL")
	}
	b.authorizeURL, b.state, b.rejected = login.AuthorizeURL, u.Query().Get("state"), ""
	b.expiresAt = login.ExpiresAt
	close(b.sent)
	return nil
}

func (b *klingBrowser) reject(reason string) (klingPage, error) {
	b.rejected = reason
	b.progress.Printf("[callback_rejected] 收到不匹配的回调，原因 %s，继续等待", reason)
	return klingPage{status: http.StatusBadRequest, Title: "回调与本次授权不符", Detail: "请返回当前终端提供的本机入口。"}, nil
}

func loginFailure(err error) (klingPage, error) {
	page := klingPage{status: http.StatusBadGateway, Title: "未完成可灵授权", Detail: "请查看终端中的诊断结果。"}
	var failure *kling.LoginError
	if errors.As(err, &failure) {
		page.Detail = "中断阶段 " + failure.Stage + "。请查看终端中的诊断结果。"
		switch failure.Stage {
		case "login_pending":
			page.status, page.Title = http.StatusConflict, "已有授权在等待，请返回原窗口"
		case "expired":
			page.status, page.Title = http.StatusGone, "本次授权已过期"
		case "clock_skew":
			page.status, page.Title = http.StatusConflict, "请校准本机时间后继续本次授权"
		case "callback_mismatch", "superseded":
			page.status, page.Title = http.StatusConflict, "授权请求已被替换或不匹配"
		case "permissions":
			page.status, page.Title = http.StatusForbidden, "授权权限与申请不符"
		case "denied":
			page.status, page.Title = http.StatusForbidden, "可灵未授予权限"
		case "missing_code":
			page.status, page.Title = http.StatusBadRequest, "未收到唯一的授权码"
		case "exchange":
			page.Title = "未能向可灵换取凭据"
		case "who_am_i":
			page.Title = "未能核对账号与模型"
		case "tools_list":
			page.Title = "未能取得可灵工具目录"
		case "query_membership_and_credits":
			page.Title = "未能核对会员与积分"
		case "save":
			page.Title = "未能保存授权"
		case "readback":
			page.Title = "已写入授权，未能读回核实"
		}
	}
	return page, err
}

// 本机进度页只显示阶段，不转发 URL、账号、上游报错和凭据。
func (b *klingBrowser) stream(w http.ResponseWriter, r *http.Request) {
	if "http://"+r.Host != b.origin || r.URL.IsAbs() || (r.Header.Get("Origin") != "" && r.Header.Get("Origin") != b.origin) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream; charset=utf-8")
	controller := http.NewResponseController(w)
	send := func(event, message string) bool {
		_, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", event, message)
		if err != nil || controller.Flush() != nil {
			b.progress.Print("[progress_closed] 本机进度页已断开")
			return false
		}
		return true
	}
	if !send("ready", "本机正在等待授权。") {
		return
	}
	b.progress.Print("[progress_opened] 本机进度页已连接")
	sent, received := b.sent, b.received
	for {
		select {
		case <-r.Context().Done():
			b.progress.Print("[progress_closed] 本机进度页已断开")
			return
		case <-b.stopped:
			if b.verified {
				send("verified", b.outcome)
			} else {
				send("finished", b.outcome)
			}
			return
		case <-sent:
			sent = nil
			message := "本机尚未收到授权。请在官网登录并返回 Difflo，有效至 " + b.expiresAt.Local().Format("15:04:05") + "。"
			if !send("waiting", message) {
				return
			}
		case <-received:
			sent, received = nil, nil
			if !send("checking", "已收到匹配的回调，正在核验账号和积分。") {
				return
			}
		}
	}
}
