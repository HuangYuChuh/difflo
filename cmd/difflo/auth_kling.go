package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

func klingReturnHint(client *kling.Client) string {
	return "若官网停在「可灵已连接」，请点击「打开 " + client.LoginName() + "」。"
}

func runAuthKlingLogin(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("auth kling-login", flag.ContinueOnError)
	name := fs.String("account", "", "Local Kling account name")
	region := fs.String("region", "cn", "cn or global")
	cfgPath := fs.String("config", "", "JSON configuration file")
	dataDir := fs.String("data-dir", "", "Difflo data directory")
	browser := fs.Bool("browser", false, "Open browser and receive the callback locally")
	listen := fs.Bool("listen", false, "Print the local login page without launching a browser")
	callback := fs.Bool("callback-stdin", false, "Read the callback URL from stdin")
	check := fs.Bool("check", false, "Check the saved account and credits")
	task := fs.Bool("check-task-stdin", false, "Read an existing generation ID from stdin and report only task status and media hosts")
	create := fs.Bool("allow-generation", false, "Also request Kling generation permission")
	if code, ok := parseAuthFlagSet(fs, "kling-login", args, stdout, stderr); !ok {
		return code
	}
	account := strings.TrimSpace(*name)
	actions := 0
	for _, selected := range []bool{*browser, *listen, *callback, *check, *task} {
		if selected {
			actions++
		}
	}
	if account == "" || actions > 1 || (*task && *create) {
		_, _ = fmt.Fprintln(stderr, "difflo auth kling-login: specify an account and at most one action")
		return 2
	}
	site := kling.Region(*region)
	if err := site.ValidateAccount(account); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 2
	}
	var input string
	if *callback || *task {
		if stdin != nil {
			reader := bufio.NewScanner(stdin)
			if reader.Scan() && reader.Err() == nil {
				input = strings.TrimSpace(reader.Text())
			}
		}
		if input == "" || (*task && !kling.ValidGenerationID(input)) {
			_, _ = fmt.Fprintln(stderr, "difflo auth kling-login: missing or invalid input on stdin")
			return 2
		}
	}
	store, cfg, _, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, scrubSecrets(err.Error()))
		return 1
	}
	if *browser || *check || *listen {
		resolved, err := filepath.Abs(cfg.DataDir)
		if err != nil {
			_, _ = fmt.Fprintln(stderr, scrubSecrets(err.Error()))
			return 1
		}
		_, _ = fmt.Fprintln(stderr, "difflo kling [vault] 本机数据目录", scrubSecrets(resolved))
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
	case *task:
		var snapshot kling.TaskReport
		snapshot, err = client.CheckTask(ctx, account, input)
		if err == nil {
			return writeAuthJSON(stdout, stderr, snapshot)
		}
	case *check:
		report, err = client.Check(ctx, account)
		if errors.Is(err, mcpclient.ErrTokenMissing) {
			waiting, pendingErr := client.ResumeLogin(account)
			if pendingErr != nil {
				err = pendingErr
			} else if waiting != nil {
				err = fmt.Errorf("[login_pending] 授权未完成。%s如原进程已退出，请在 %s 前重新运行原登录命令",
					klingReturnHint(client), waiting.ExpiresAt.Local().Format("15:04:05"))
			}
		}
	case *browser || *listen:
		report, err = browserKlingLogin(ctx, client, account, stderr, *browser)
	case *callback:
		report, err = client.CompleteLogin(ctx, account, input)
	default:
		redirect := "http://" + defaultLoopbackHost + defaultOAuthCallbackPath
		var login *kling.LoginRequest
		login, err = client.BeginLogin(ctx, account, redirect)
		if err == nil {
			_, _ = fmt.Fprintln(stderr, klingReturnHint(client))
			return writeAuthJSON(stdout, stderr, map[string]string{
				"account": account, "authorize_url": login.AuthorizeURL, "region": *region,
			})
		}
	}
	if errors.Is(err, mcpclient.ErrTokenMissing) {
		var failure *kling.LoginError
		if errors.As(err, &failure) {
			err = fmt.Errorf("[%s] no matching login for this account and region", failure.Stage)
		} else {
			err = errors.New("no matching login for this account and region")
		}
	}
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth kling-login: %s\n", scrubSecrets(err.Error(), input))
		return 1
	}
	if len(report.DuplicateLogins) > 0 {
		_, _ = fmt.Fprintln(stderr, "Kling account already linked in this region. Its credits are shared.")
	}
	return writeAuthJSON(stdout, stderr, report)
}

func openKlingBrowser(ctx context.Context, link string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "windows":
		cmd = exec.CommandContext(ctx, "rundll32.exe", "url.dll,FileProtocolHandler", link)
	case "darwin":
		cmd = exec.CommandContext(ctx, "open", link)
	default:
		cmd = exec.CommandContext(ctx, "xdg-open", link)
	}
	return cmd.Run()
}
