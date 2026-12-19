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

	loaded              bool
	authorizeURL, state string
	rejected            string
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
	page.Nonce = rand.Text()
	h.Set("Content-Security-Policy", h.Get("Content-Security-Policy")+"; connect-src 'self'; script-src 'nonce-"+page.Nonce+"'")
	h.Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(page.status)
	if err := klingLoginPage.Execute(w, page); err != nil {
		b.progress.Print("[page_write_failed] 浏览器未接收完整页面，请查看终端结果")
	}
}

func browserKlingLogin(ctx context.Context, c *kling.Client, account string, stderr io.Writer, open bool) (kling.Report, error) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return kling.Report{}, fmt.Errorf("[listen] %w", err)
	}
	b := newKlingBrowser(c, account, ln.Addr(), stderr)
	return b.run(ctx, ln, open)
}

func (b *klingBrowser) run(ctx context.Context, ln net.Listener, open bool) (_ kling.Report, loginErr error) {
	server := &http.Server{Handler: b, ReadHeaderTimeout: 5 * time.Second, MaxHeaderBytes: 32 << 10}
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
		if loginErr != nil && b.state != "" {
			loginErr = errors.Join(loginErr, b.client.CancelLogin(b.account, b.state))
		}
	}()

	b.progress.Printf("[listening] 在这台电脑打开 %s/ 并点击「前往可灵官网授权」", b.origin)
	launched := make(chan error, 1)
	if open {
		launchCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() { launched <- openKlingBrowser(launchCtx, b.origin+"/") }()
	}
	timer := time.NewTimer(kling.LoginTimeout)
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
				timer.Reset(kling.LoginTimeout)
			}
			v.reply <- page
			if err != nil {
				b.outcome = page.Title + "。" + page.Detail
				return kling.Report{}, err
			}
			if page.Report != nil {
				b.outcome = "账号已连接，授权已加密保存并读回。可用积分和模型清单见终端。"
				return *page.Report, nil
			}
		case err := <-serveErr:
			return kling.Report{}, fmt.Errorf("[listener] %w", err)
		case <-ctx.Done():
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
	case !b.loaded:
		return errors.New("[page_not_opened] 本机页面未收到访问请求")
	case b.state == "":
		return errors.New("[not_started] 本机页面已打开，未收到前往官网的请求")
	case b.rejected != "":
		return fmt.Errorf("[callback_rejected] 收到回调但未通过校验，最后原因 %s", b.rejected)
	default:
		return errors.New("[callback_missing] 已生成官网跳转，未收到回调")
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
	if r.Method == http.MethodPost && r.RequestURI == "/begin" {
		if !b.loaded || r.Header.Get("Origin") != b.origin {
			b.progress.Print("[origin_rejected] 请在本机页面发起授权")
			return klingPage{status: http.StatusForbidden, Title: "请在本机页面发起授权"}, nil
		}
		return b.begin(ctx)
	}
	if r.URL.EscapedPath() != defaultOAuthCallbackPath {
		if r.URL.Query().Has("state") {
			return b.reject("path")
		}
		return klingPage{status: http.StatusNotFound, Title: "请核对本机地址"}, nil
	}
	if r.Method != http.MethodGet {
		return b.reject("method")
	}
	q, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(q["state"]) != 1 {
		return b.reject("parameters")
	}
	if !constantTimeStateEqual(b.state, q.Get("state")) {
		return b.reject("state")
	}
	b.progress.Print("[callback_received] 回调已匹配，正在向可灵核验")
	close(b.received)
	// 关闭浏览器标签页不会中断已进入核验阶段的命令。
	report, err := b.client.CompleteLogin(ctx, b.account, b.origin+r.RequestURI)
	if err != nil {
		return loginFailure(err)
	}
	b.progress.Print("[verified] 已查到模型和积分，已保存并读回授权")
	return klingPage{status: http.StatusOK, Title: "可灵账号已连接", Report: &report}, nil
}

func (b *klingBrowser) begin(ctx context.Context) (klingPage, error) {
	if b.authorizeURL == "" {
		b.progress.Print("[begin] 已点击授权按钮，正在向可灵注册")
		link, err := b.client.BeginLogin(ctx, b.account, b.origin+defaultOAuthCallbackPath)
		if err != nil {
			return loginFailure(err)
		}
		u, err := url.Parse(link)
		if err != nil || u.Query().Get("state") == "" {
			return loginFailure(errors.New("invalid authorization URL"))
		}
		b.authorizeURL, b.state, b.rejected = link, u.Query().Get("state"), ""
		close(b.sent)
		b.progress.Printf("[redirect] 已生成官网跳转，等待回调至 %s", time.Now().Add(kling.LoginTimeout).Format("15:04:05"))
	}
	return klingPage{redirect: b.authorizeURL}, nil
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
		case "expired":
			page.status, page.Title = http.StatusGone, "本次授权已过期"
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
	if !send("ready", "已连接本机") {
		return
	}
	sent, received := b.sent, b.received
	for {
		select {
		case <-r.Context().Done():
			return
		case <-b.stopped:
			send("finished", b.outcome)
			return
		case <-sent:
			sent = nil
			if !send("waiting", "请在新标签页完成可灵授权。Difflo 正在等待回调。") {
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
