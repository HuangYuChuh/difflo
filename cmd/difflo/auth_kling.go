package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

func runAuthKlingLogin(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("auth kling-login", flag.ContinueOnError)
	name := fs.String("account", "", "Local Kling account name")
	region := fs.String("region", "cn", "cn or global")
	cfgPath := fs.String("config", "", "JSON configuration file")
	dataDir := fs.String("data-dir", "", "Difflo data directory")
	browser := fs.Bool("browser", false, "Open browser and receive the callback locally")
	callback := fs.Bool("callback-stdin", false, "Read the callback URL from stdin")
	check := fs.Bool("check", false, "Check the saved account and credits")
	create := fs.Bool("allow-generation", false, "Also request Kling generation permission")
	if code, ok := parseAuthFlagSet(fs, "kling-login", args, stdout, stderr); !ok {
		return code
	}
	account := strings.TrimSpace(*name)
	if account == "" || (*browser && *callback) || (*check && (*browser || *callback)) {
		_, _ = fmt.Fprintln(stderr, "difflo auth kling-login: specify an account and at most one action")
		return 2
	}
	site := kling.Region(*region)
	if err := site.ValidateAccount(account); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}
	var callbackURL string
	if *callback {
		if stdin != nil {
			reader := bufio.NewScanner(stdin)
			if reader.Scan() {
				callbackURL = strings.TrimSpace(reader.Text())
			}
		}
		if callbackURL == "" {
			_, _ = fmt.Fprintln(stderr, "difflo auth kling-login: missing or unreadable callback")
			return 2
		}
	}
	store, cfg, _, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, scrubSecrets(err.Error()))
		return 1
	}
	newClient := kling.New
	if *create {
		newClient = kling.NewGenerationClient
	}
	client, err := newClient(site, store, cfg.Providers["kling"].BypassProxy)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, scrubSecrets(err.Error()))
		return 2
	}
	var report kling.Report
	switch {
	case *check:
		report, err = client.Check(ctx, account)
	case *browser:
		report, err = browserKlingLogin(ctx, client, account)
	case *callback:
		report, err = client.CompleteLogin(ctx, account, callbackURL)
	default:
		redirect := "http://" + defaultLoopbackHost + defaultOAuthCallbackPath
		var link string
		link, err = client.BeginLogin(ctx, account, redirect)
		if err == nil {
			return writeAuthJSON(stdout, stderr, map[string]string{
				"account": account, "authorize_url": link, "region": *region,
			})
		}
	}
	if errors.Is(err, mcpclient.ErrTokenMissing) {
		err = errors.New("no matching login for this account and region")
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth kling-login: %s\n", scrubSecrets(err.Error()))
		return 1
	}
	if len(report.DuplicateLogins) > 0 {
		_, _ = fmt.Fprintln(stderr, "Kling account already linked in this region. Its credits are shared.")
	}
	return writeAuthJSON(stdout, stderr, report)
}

func browserKlingLogin(ctx context.Context, c *kling.Client, account string) (_ kling.Report, loginErr error) {
	ln, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		return kling.Report{}, err
	}
	defer ln.Close()
	redirect := "http://" + ln.Addr().String() + defaultOAuthCallbackPath
	link, err := c.BeginLogin(ctx, account, redirect)
	if err != nil {
		return kling.Report{}, err
	}
	defer func() {
		if loginErr != nil {
			loginErr = errors.Join(loginErr, c.CancelLogin(account))
		}
	}()
	authURL, err := url.Parse(link)
	if err != nil {
		return kling.Report{}, errors.New("invalid Kling authorization URL")
	}
	ctx, cancel := context.WithTimeout(ctx, kling.LoginTimeout)
	defer cancel()
	callback := make(chan string, 1)
	serveErr := make(chan error, 1)
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+defaultOAuthCallbackPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Referrer-Policy", "no-referrer")
		q, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || r.Method != http.MethodGet || r.Host != ln.Addr().String() || len(q["state"]) != 1 ||
			!constantTimeStateEqual(q.Get("state"), authURL.Query().Get("state")) {
			http.Error(w, "Invalid OAuth callback", http.StatusBadRequest)
			return
		}
		select {
		case callback <- redirect + "?" + r.URL.RawQuery:
			_, _ = io.WriteString(w, "Callback received. Check Difflo for the result. You can close this page.")
		default:
			http.Error(w, "Callback already received", http.StatusConflict)
		}
	})
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	defer server.Close()
	go func() { serveErr <- server.Serve(ln) }()
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.CommandContext(ctx, "rundll32.exe", "url.dll,FileProtocolHandler", link)
	case "darwin":
		cmd = exec.CommandContext(ctx, "open", link)
	default:
		cmd = exec.CommandContext(ctx, "xdg-open", link)
	}
	if err := cmd.Run(); err != nil {
		return kling.Report{}, fmt.Errorf("open browser: %w", err)
	}
	select {
	case cb := <-callback:
		if err := server.Shutdown(ctx); err != nil {
			return kling.Report{}, err
		}
		return c.CompleteLogin(ctx, account, cb)
	case err := <-serveErr:
		return kling.Report{}, err
	case <-ctx.Done():
		return kling.Report{}, ctx.Err()
	}
}
