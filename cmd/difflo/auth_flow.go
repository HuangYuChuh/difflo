package main

import (
	"context"
	"encoding/base64"
	"flag"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	maxFlowCookieInputBytes = 1 << 20
	minFlowSecretScrubLen   = 8
)

type flowLoginOutput struct {
	Status      string `json:"status"`
	Email       string `json:"email"`
	AccountID   string `json:"account_id,omitempty"`
	VaultKey    string `json:"vault_key"`
	Updated     bool   `json:"updated"`
	VaultSource string `json:"vault_source"`
}

func runAuthFlowLogin(
	ctx context.Context,
	args []string,
	stdin io.Reader,
	stdout, stderr io.Writer,
	hooks serveHooks,
) int {
	if ctx == nil {
		ctx = context.Background()
	}

	fs := flag.NewFlagSet("auth flow-login", flag.ContinueOnError)
	fromStdin := fs.Bool("stdin", false, "Read Flow cookies (JSON or Cookie header) from stdin")
	fileFlag := fs.String("file", "", "Read Flow cookies (JSON or Cookie header) from a file")
	accountFlag := fs.String("account", "", "Optional Flow account ID from config")
	proxyFlag := fs.String("proxy", "", "Optional HTTP/HTTPS/SOCKS5 proxy URL")
	endpointFlag := fs.String("endpoint", "", "Optional Flow base URL override")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")

	if code, ok := parseAuthFlagSet(fs, "flow-login", args, stdout, stderr); !ok {
		return code
	}

	cleanFile := strings.TrimSpace(*fileFlag)
	if (*fromStdin && cleanFile != "") || (!*fromStdin && cleanFile == "") {
		_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: specify exactly one of --stdin or --file")
		return 2
	}

	rawCookies, code, ok := readFlowCookieInput(*fromStdin, cleanFile, stdin, stderr)
	if !ok {
		return code
	}

	cleanAccount := strings.TrimSpace(*accountFlag)
	proxyURL := strings.TrimSpace(*proxyFlag)
	endpoint := strings.TrimSpace(*endpointFlag)

	secrets := collectFlowSecrets(rawCookies, proxyURL, endpoint)

	var cfg config.Config
	if resolvedCfg, _ := discoverConfigPath(*cfgPath, *dataDir); resolvedCfg != "" {
		loaded, err := config.Load(resolvedCfg)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth flow-login config error: %s\n", scrubSecrets(err.Error(), secrets...))
			return 1
		}
		cfg = loaded
	}

	bypassProxy := cfg.Providers[flow.ProviderName].ShouldBypassProxy(flow.ProviderName)
	if cleanAccount != "" {
		for _, acc := range cfg.ResolvedAccounts() {
			if acc.ID == cleanAccount && strings.EqualFold(acc.Provider, flow.ProviderName) {
				if proxyURL == "" && acc.ProxyURL != "" {
					proxyURL = acc.ProxyURL
				}
				if endpoint == "" && acc.BaseURL != "" {
					endpoint = acc.BaseURL
				}
				break
			}
		}
	}
	if endpoint == "" {
		endpoint = strings.TrimSpace(cfg.Providers[flow.ProviderName].Endpoint)
	}
	secrets = appendURLSecrets(secrets, proxyURL, endpoint)

	httpClient := hooks.flowHTTPClient
	if httpClient == nil || proxyURL != "" {
		var err error
		httpClient, err = flow.NewHTTPClientWithBase(hooks.flowHTTPClient, flow.DefaultValidationTimeout, proxyURL, bypassProxy)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth flow-login proxy error: %s\n", scrubSecrets(err.Error(), secrets...))
			return 1
		}
	}

	validator := &flow.Validator{
		BaseURL:    endpoint,
		HTTPClient: httpClient,
	}
	validated, err := validator.ValidateSession(ctx, rawCookies)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth flow-login validation error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	for _, c := range validated.Cookies {
		if len(c.Value) >= minFlowSecretScrubLen {
			secrets = append(secrets, c.Value)
		}
	}

	fv, _, vaultSource, err := openAuthVault(*cfgPath, *dataDir)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth flow-login vault error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	vaultKey, updated, err := flow.SaveSession(fv, flow.SessionRecord{
		Email:     validated.Email,
		AccountID: cleanAccount,
		Cookies:   validated.Cookies,
	}, time.Now().UTC())
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo auth flow-login save error: %s\n", scrubSecrets(err.Error(), secrets...))
		return 1
	}

	return writeAuthJSON(stdout, stderr, flowLoginOutput{
		Status:      "authenticated",
		Email:       validated.Email,
		AccountID:   cleanAccount,
		VaultKey:    vaultKey,
		Updated:     updated,
		VaultSource: vaultSource,
	}, secrets...)
}

func readFlowCookieInput(fromStdin bool, filePath string, stdin io.Reader, stderr io.Writer) (string, int, bool) {
	var (
		rawBytes []byte
		err      error
	)
	if fromStdin {
		if stdin == nil {
			_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: stdin is unavailable")
			return "", 2, false
		}
		rawBytes, err = io.ReadAll(io.LimitReader(stdin, maxFlowCookieInputBytes+1))
		if err != nil {
			clear(rawBytes)
			_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: failed to read stdin")
			return "", 1, false
		}
	} else {
		f, openErr := os.Open(filePath)
		if openErr != nil {
			_, _ = fmt.Fprintf(stderr, "difflo auth flow-login: failed to open cookie file: %s\n", scrubSecrets(openErr.Error()))
			return "", 1, false
		}
		rawBytes, err = io.ReadAll(io.LimitReader(f, maxFlowCookieInputBytes+1))
		_ = f.Close()
		if err != nil {
			clear(rawBytes)
			_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: failed to read cookie file")
			return "", 1, false
		}
	}

	if len(rawBytes) > maxFlowCookieInputBytes {
		clear(rawBytes)
		_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: cookie input exceeds 1 MiB limit")
		return "", 1, false
	}

	raw := string(rawBytes)
	clear(rawBytes)
	if strings.TrimSpace(raw) == "" {
		_, _ = fmt.Fprintln(stderr, "difflo auth flow-login: cookie input must not be empty")
		return "", 1, false
	}
	return raw, 0, true
}

func collectFlowSecrets(rawCookies, proxyURL, endpoint string) []string {
	var secrets []string
	if len(rawCookies) >= minFlowSecretScrubLen {
		secrets = append(secrets, rawCookies)
	}
	if trimmed := strings.TrimSpace(rawCookies); len(trimmed) >= minFlowSecretScrubLen && trimmed != rawCookies {
		secrets = append(secrets, trimmed)
	}
	if parsed, err := flow.ParseCookies(rawCookies); err == nil {
		for _, c := range parsed {
			if len(c.Value) >= minFlowSecretScrubLen {
				secrets = append(secrets, c.Value)
			}
		}
	}
	return appendURLSecrets(secrets, proxyURL, endpoint)
}

func appendURLSecrets(secrets []string, rawURLs ...string) []string {
	for _, raw := range rawURLs {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		parsed, err := url.Parse(trimmed)
		if err != nil {
			continue
		}
		if parsed.User != nil {
			user := parsed.User.Username()
			if len(user) >= 3 {
				secrets = append(secrets, user)
			}
			pass, hasPass := parsed.User.Password()
			if hasPass && len(pass) >= 3 {
				secrets = append(secrets, pass)
			}
			if userinfo := parsed.User.String(); userinfo != "" && (strings.Contains(userinfo, ":") || len(userinfo) >= 3) {
				secrets = append(secrets, userinfo)
			}
			if user != "" || hasPass {
				if encoded := base64.StdEncoding.EncodeToString([]byte(user + ":" + pass)); len(encoded) >= 4 {
					secrets = append(secrets, encoded)
				}
			}
		}
		for k, vals := range parsed.Query() {
			if !vault.IsSensitiveKey(k) && !strings.EqualFold(strings.TrimSpace(k), "key") {
				continue
			}
			for _, v := range vals {
				if clean := strings.TrimSpace(v); len(clean) >= 3 {
					secrets = append(secrets, clean)
				}
			}
		}
	}
	return secrets
}

