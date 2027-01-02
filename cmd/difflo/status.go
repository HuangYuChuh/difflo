package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultStatusTimeout   = 10 * time.Second
	maxStatusRespBodyBytes = 4 << 20
)

var errStatusUnauthorized = errors.New("unauthorized: missing or invalid bearer token")

func runStatus(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	return runStatusWithHooks(ctx, args, stdout, stderr, serveHooks{})
}

func runStatusWithHooks(ctx context.Context, args []string, stdout, stderr io.Writer, hooks serveHooks) int {
	if ctx == nil {
		ctx = context.Background()
	}

	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	addrFlag := fs.String("addr", "", "Optional target Difflo gateway URL or host:port")
	cfgPath := fs.String("config", "", "Optional JSON configuration file path")
	dataDir := fs.String("data-dir", "", "Optional Difflo data directory")
	fmtFlags := bindInspectFormatFlags(fs)

	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			printStatusUsage(stdout)
			return 0
		}
		_, _ = fmt.Fprintf(stderr, "difflo status flag error: %s\n", sanitizeFlagError(err))
		return 2
	}
	if fs.NArg() > 0 {
		_, _ = fmt.Fprintf(stderr, "unexpected arguments for status: %s\n", gateway.SanitizeMessage(strings.Join(fs.Args(), " ")))
		return 2
	}
	mode, ok := fmtFlags.resolve(fs, "status", stderr)
	if !ok {
		return 2
	}

	secrets := collectConfigSecrets(config.Config{})
	secrets = appendURLSecrets(secrets, *addrFlag)

	var cfg config.Config
	resolvedCfg, autoDiscovered := discoverConfigPath(*cfgPath, *dataDir)
	if resolvedCfg != "" {
		loaded, err := config.Load(resolvedCfg)
		if err != nil {
			cleanErr := scrubSecrets(err.Error(), secrets...)
			rep := emptyStatusReport("")
			rep.Status = "error"
			rep.Ready = false
			rep.Error = cleanErr
			_ = writeStatusOutput(stdout, stderr, mode, rep, secrets...)
			_, _ = fmt.Fprintf(stderr, "difflo status config error: %s\n", cleanErr)
			return 1
		}
		cfg = loaded
	}

	secrets = append(secrets, collectConfigSecrets(cfg)...)
	effectiveDataDir := strings.TrimSpace(*dataDir)
	if effectiveDataDir == "" {
		effectiveDataDir = strings.TrimSpace(cfg.DataDir)
	}
	if effectiveDataDir == "" && autoDiscovered && resolvedCfg != "" {
		effectiveDataDir = filepath.Dir(resolvedCfg)
	}
	if effectiveDataDir == "" {
		defaultDir := config.DefaultDataDir()
		if info, err := os.Stat(defaultDir); err == nil && info.IsDir() {
			effectiveDataDir = defaultDir
		}
	}
	secrets = collectReadOnlyDataDirSecrets(effectiveDataDir, cfg, secrets)

	apiToken := config.ResolveAPIToken(cfg)
	if len(apiToken) >= 4 {
		secrets = append(secrets, apiToken)
	}

	targetURL, baseEndpoint, err := resolveStatusBaseURL(*addrFlag, cfg.ListenAddr)
	if err != nil {
		cleanErr := scrubSecrets(err.Error(), secrets...)
		rep := emptyStatusReport("")
		rep.Status = "error"
		rep.Ready = false
		rep.Error = cleanErr
		_ = writeStatusOutput(stdout, stderr, mode, rep, secrets...)
		_, _ = fmt.Fprintf(stderr, "difflo status address error: %s\n", cleanErr)
		return 1
	}

	client, closeClient := newStatusHTTPClient(targetURL, hooks.statusHTTPClient)
	defer closeClient()

	reqCtx, cancel := context.WithTimeout(ctx, defaultStatusTimeout)
	defer cancel()

	report, fetchErr := queryLiveGatewayStatus(reqCtx, client, baseEndpoint, apiToken, secrets)
	encodedOK := writeStatusOutput(stdout, stderr, mode, report, secrets...)
	if fetchErr != nil {
		_, _ = fmt.Fprintf(stderr, "difflo status error: %s\n", scrubSecrets(fetchErr.Error(), secrets...))
		return 1
	}
	if !encodedOK || !report.Ready {
		if report.Error != "" {
			_, _ = fmt.Fprintf(stderr, "difflo status error: %s\n", scrubSecrets(report.Error, secrets...))
		}
		return 1
	}
	return 0
}

func resolveStatusBaseURL(addrFlag, cfgListenAddr string) (*url.URL, string, error) {
	raw := firstNonEmptyAuth(addrFlag, cfgListenAddr, config.DefaultListenAddr)
	for _, r := range raw {
		if r < 0x20 || r == 0x7f || r == ' ' || r == '\t' || r == '\r' || r == '\n' {
			return nil, "", errors.New("invalid gateway address")
		}
	}
	candidate := raw
	if !strings.Contains(candidate, "://") {
		candidate = "http" + "://" + candidate
	}
	parsed, err := url.Parse(candidate)
	if err != nil || parsed.Host == "" {
		return nil, "", fmt.Errorf("invalid gateway address %q", vault.Redact(raw))
	}
	scheme := strings.ToLower(strings.TrimSpace(parsed.Scheme))
	if scheme != "http" && scheme != "https" {
		return nil, "", fmt.Errorf("unsupported gateway scheme %q", scheme)
	}
	parsed.Scheme = scheme
	parsed.User = nil
	parsed.RawQuery = ""
	parsed.Fragment = ""
	parsed.Path = strings.TrimRight(parsed.Path, "/")
	parsed.RawPath = ""

	host, port, splitErr := net.SplitHostPort(parsed.Host)
	if splitErr == nil {
		cleanHost := strings.TrimSpace(host)
		if strings.TrimSpace(port) == "" {
			return nil, "", fmt.Errorf("missing port in gateway address %q", vault.Redact(raw))
		}
		if cleanHost == "" {
			parsed.Host = net.JoinHostPort("127.0.0.1", port)
		} else if ip, ipErr := netip.ParseAddr(cleanHost); ipErr == nil && ip.Unmap().IsUnspecified() {
			parsed.Host = net.JoinHostPort("127.0.0.1", port)
		}
	} else {
		cleanHost := strings.TrimPrefix(strings.TrimSuffix(strings.TrimSpace(parsed.Host), "]"), "[")
		if cleanHost == "" || (strings.Contains(cleanHost, ":") && !strings.HasPrefix(parsed.Host, "[")) {
			return nil, "", fmt.Errorf("invalid gateway address %q", vault.Redact(raw))
		}
		if ip, ipErr := netip.ParseAddr(cleanHost); ipErr == nil && ip.Unmap().IsUnspecified() {
			parsed.Host = "127.0.0.1"
		}
	}

	return parsed, strings.TrimRight(parsed.String(), "/"), nil
}

func newStatusHTTPClient(target *url.URL, override *http.Client) (*http.Client, func()) {
	denyRedirect := func(*http.Request, []*http.Request) error {
		return errors.New("redirects are disabled for difflo status")
	}
	if override != nil {
		cloned := *override
		if cloned.Timeout <= 0 {
			cloned.Timeout = defaultStatusTimeout
		}
		cloned.CheckRedirect = denyRedirect
		return &cloned, func() {}
	}

	tr := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   5 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		TLSHandshakeTimeout:   5 * time.Second,
		ResponseHeaderTimeout: defaultStatusTimeout,
	}
	if target == nil || !config.IsLoopbackAddr(target.Host) {
		tr.Proxy = http.ProxyFromEnvironment
	}
	client := &http.Client{
		Transport:     tr,
		Timeout:       defaultStatusTimeout,
		CheckRedirect: denyRedirect,
	}
	return client, tr.CloseIdleConnections
}

func queryLiveGatewayStatus(
	ctx context.Context,
	client *http.Client,
	baseEndpoint string,
	apiToken string,
	secrets []string,
) (statusReport, error) {
	rep := emptyStatusReport(scrubSecrets(baseEndpoint, secrets...))

	var healthPayload struct {
		Status  string `json:"status"`
		Service string `json:"service"`
		Version string `json:"version"`
		Time    string `json:"time"`
	}
	healthCode, healthRaw, err := doStatusGET(ctx, client, baseEndpoint+"/healthz", apiToken)
	if err != nil {
		rep.Status = "offline"
		rep.Ready = false
		rep.Error = scrubSecrets(err.Error(), secrets...)
		return rep, fmt.Errorf("connect %s: %s", rep.Endpoint, rep.Error)
	}
	if healthCode == http.StatusUnauthorized || healthCode == http.StatusForbidden {
		rep.Status = "unauthorized"
		rep.Ready = false
		rep.Error = errStatusUnauthorized.Error()
		return rep, errStatusUnauthorized
	}
	if healthCode != http.StatusOK {
		rep.Status = "unhealthy"
		rep.Ready = false
		msg := extractAPIErrorMessage(healthRaw, fmt.Sprintf("/healthz returned HTTP %d", healthCode))
		rep.Error = scrubSecrets(msg, secrets...)
		return rep, errors.New(rep.Error)
	}
	if err := json.Unmarshal(healthRaw, &healthPayload); err != nil {
		rep.Status = "unhealthy"
		rep.Ready = false
		rep.Error = "invalid /healthz JSON response"
		return rep, errors.New(rep.Error)
	}
	rep.Service = scrubSecrets(strings.TrimSpace(healthPayload.Service), secrets...)
	rep.Version = scrubSecrets(strings.TrimSpace(healthPayload.Version), secrets...)
	rep.ServerTime = scrubSecrets(strings.TrimSpace(healthPayload.Time), secrets...)

	metaCode, metaRaw, err := doStatusGET(ctx, client, baseEndpoint+"/console/api/meta", apiToken)
	if err != nil {
		rep.Status = "offline"
		rep.Ready = false
		rep.Error = scrubSecrets(err.Error(), secrets...)
		return rep, errors.New(rep.Error)
	}
	if metaCode == http.StatusUnauthorized || metaCode == http.StatusForbidden {
		rep.Status = "unauthorized"
		rep.Ready = false
		rep.Error = scrubSecrets(extractAPIErrorMessage(metaRaw, errStatusUnauthorized.Error()), secrets...)
		return rep, errors.New(rep.Error)
	}
	if metaCode == http.StatusOK {
		var metaPayload struct {
			Version     string `json:"version"`
			AuthEnabled bool   `json:"auth_enabled"`
		}
		if json.Unmarshal(metaRaw, &metaPayload) == nil {
			rep.AuthEnabled = metaPayload.AuthEnabled
			if rep.Version == "" {
				rep.Version = scrubSecrets(strings.TrimSpace(metaPayload.Version), secrets...)
			}
		}
	} else if metaCode != http.StatusNotFound && metaCode != http.StatusServiceUnavailable {
		rep.Status = "unhealthy"
		rep.Ready = false
		rep.Error = scrubSecrets(extractAPIErrorMessage(metaRaw, fmt.Sprintf("/console/api/meta returned HTTP %d", metaCode)), secrets...)
		return rep, errors.New(rep.Error)
	}

	if flowAccounts, fErr := fetchStatusFlowAccounts(ctx, client, baseEndpoint, apiToken, secrets); fErr != nil {
		return failStatusReport(rep, fErr, secrets)
	} else {
		rep.FlowAccounts = flowAccounts
	}

	if klingAccounts, kErr := fetchStatusKlingAccounts(ctx, client, baseEndpoint, apiToken, secrets); kErr != nil {
		return failStatusReport(rep, kErr, secrets)
	} else {
		rep.KlingAccounts = klingAccounts
	}

	if capPool, cErr := fetchStatusCaptchaPool(ctx, client, baseEndpoint, apiToken, secrets); cErr != nil {
		return failStatusReport(rep, cErr, secrets)
	} else {
		rep.CaptchaPool = capPool
	}

	if logSummary, lErr := fetchStatusRequestLogs(ctx, client, baseEndpoint, apiToken, secrets); lErr != nil {
		return failStatusReport(rep, lErr, secrets)
	} else {
		rep.RequestLogs = logSummary
	}

	rep.AccountsSummary = summarizeStatusAccounts(rep.FlowAccounts, rep.KlingAccounts)
	if strings.EqualFold(strings.TrimSpace(healthPayload.Status), "ok") {
		rep.Status = "ok"
		rep.Ready = true
		return rep, nil
	}
	rep.Status = scrubSecrets(firstNonEmptyAuth(healthPayload.Status, "unhealthy"), secrets...)
	rep.Ready = false
	rep.Error = fmt.Sprintf("gateway health status is %q", rep.Status)
	return rep, errors.New(rep.Error)
}

func failStatusReport(rep statusReport, err error, secrets []string) (statusReport, error) {
	if errors.Is(err, errStatusUnauthorized) {
		rep.Status = "unauthorized"
	} else {
		rep.Status = "error"
	}
	rep.Ready = false
	rep.Error = scrubSecrets(err.Error(), secrets...)
	return rep, errors.New(rep.Error)
}

func fetchStatusFlowAccounts(ctx context.Context, client *http.Client, baseEndpoint, apiToken string, secrets []string) ([]statusFlowAccount, error) {
	code, raw, err := doStatusGET(ctx, client, baseEndpoint+"/console/api/flow/accounts", apiToken)
	if err != nil {
		return nil, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return nil, fmt.Errorf("%w: %s", errStatusUnauthorized, extractAPIErrorMessage(raw, "unauthorized"))
	}
	if code == http.StatusServiceUnavailable || code == http.StatusNotFound {
		return []statusFlowAccount{}, nil
	}
	if code != http.StatusOK {
		return nil, errors.New(extractAPIErrorMessage(raw, fmt.Sprintf("/console/api/flow/accounts returned HTTP %d", code)))
	}
	var payload struct {
		Accounts []gateway.FlowAccountView `json:"accounts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, errors.New("invalid flow accounts JSON response")
	}
	out := make([]statusFlowAccount, len(payload.Accounts))
	for i, acc := range payload.Accounts {
		out[i] = statusFlowAccount{
			ID:                scrubSecrets(acc.ID, secrets...),
			Email:             scrubSecrets(acc.Email, secrets...),
			Alias:             scrubSecrets(acc.Alias, secrets...),
			Tier:              scrubSecrets(firstNonEmptyAuth(acc.Tier, "unknown"), secrets...),
			Credits:           acc.Credits,
			CreditsKnown:      acc.CreditsKnown,
			CreditsDisplay:    scrubSecrets(firstNonEmptyAuth(acc.CreditsDisplay, "unknown"), secrets...),
			Status:            scrubSecrets(string(acc.Status), secrets...),
			Enabled:           acc.Enabled,
			DisabledReason:    scrubSecrets(acc.DisabledReason, secrets...),
			StatusReason:      scrubSecrets(acc.StatusReason, secrets...),
			Proxy:             scrubSecrets(vault.RedactURL(acc.Proxy), secrets...),
			ActiveSlots:       acc.ActiveSlots,
			ActiveImageSlots:  acc.ActiveImageSlots,
			ActiveVideoSlots:  acc.ActiveVideoSlots,
			MaxConcurrency:    acc.MaxConcurrency,
			RotationStatus:    scrubSecrets(acc.RotationStatus, secrets...),
			LastRotatedAt:     acc.LastRotatedAt,
			NextRotationAt:    acc.NextRotationAt,
			LastRotationError: scrubSecrets(acc.LastRotationError, secrets...),
		}
	}
	return out, nil
}

func fetchStatusKlingAccounts(ctx context.Context, client *http.Client, baseEndpoint, apiToken string, secrets []string) ([]statusKlingAccount, error) {
	code, raw, err := doStatusGET(ctx, client, baseEndpoint+"/console/api/kling/accounts", apiToken)
	if err != nil {
		return nil, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return nil, fmt.Errorf("%w: %s", errStatusUnauthorized, extractAPIErrorMessage(raw, "unauthorized"))
	}
	if code == http.StatusServiceUnavailable || code == http.StatusNotFound {
		return []statusKlingAccount{}, nil
	}
	if code != http.StatusOK {
		return nil, errors.New(extractAPIErrorMessage(raw, fmt.Sprintf("/console/api/kling/accounts returned HTTP %d", code)))
	}
	var payload struct {
		Accounts []gateway.KlingConsoleAccount `json:"accounts"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return nil, errors.New("invalid kling accounts JSON response")
	}
	out := make([]statusKlingAccount, len(payload.Accounts))
	for i, acc := range payload.Accounts {
		out[i] = statusKlingAccount{
			ID:               scrubSecrets(acc.ID, secrets...),
			Alias:            scrubSecrets(acc.Alias, secrets...),
			Region:           scrubSecrets(acc.Region, secrets...),
			Enabled:          acc.Enabled,
			DisabledReason:   scrubSecrets(acc.DisabledReason, secrets...),
			AuthStatus:       scrubSecrets(acc.AuthStatus, secrets...),
			AuthScope:        scrubSecrets(acc.AuthScope, secrets...),
			CanGenerate:      acc.CanGenerate,
			AvailableCredits: acc.AvailableCredits,
			MembershipType:   scrubSecrets(acc.MembershipType, secrets...),
			ActiveSlots:      acc.ActiveSlots,
			HasPendingJobs:   acc.HasPendingJobs,
		}
	}
	return out, nil
}

func fetchStatusCaptchaPool(ctx context.Context, client *http.Client, baseEndpoint, apiToken string, secrets []string) (statusCaptchaPool, error) {
	empty := statusCaptchaPool{Strategy: "balanced", Providers: []statusCaptchaProvider{}}
	code, raw, err := doStatusGET(ctx, client, baseEndpoint+"/console/api/flow/captcha-status", apiToken)
	if err != nil {
		return empty, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return empty, fmt.Errorf("%w: %s", errStatusUnauthorized, extractAPIErrorMessage(raw, "unauthorized"))
	}
	if code == http.StatusServiceUnavailable || code == http.StatusNotFound {
		return empty, nil
	}
	if code != http.StatusOK {
		return empty, errors.New(extractAPIErrorMessage(raw, fmt.Sprintf("/console/api/flow/captcha-status returned HTTP %d", code)))
	}
	var view gateway.FlowCaptchaPoolStatusView
	if err := json.Unmarshal(raw, &view); err != nil {
		return empty, errors.New("invalid captcha-status JSON response")
	}
	providers := make([]statusCaptchaProvider, len(view.Providers))
	for i, p := range view.Providers {
		providers[i] = statusCaptchaProvider{
			ID:                  scrubSecrets(p.ID, secrets...),
			Name:                scrubSecrets(p.Name, secrets...),
			Provider:            scrubSecrets(p.Provider, secrets...),
			Enabled:             p.Enabled,
			Priority:            p.Priority,
			Weight:              p.Weight,
			Status:              scrubSecrets(p.Status, secrets...),
			CooldownUntil:       p.CooldownUntil,
			CooldownRemainingS:  p.CooldownRemainingS,
			CooldownReason:      scrubSecrets(p.CooldownReason, secrets...),
			ConsecutiveFailures: p.ConsecutiveFailures,
		}
	}
	return statusCaptchaPool{
		Strategy:  scrubSecrets(firstNonEmptyAuth(view.Strategy, "balanced"), secrets...),
		Providers: providers,
	}, nil
}

func fetchStatusRequestLogs(ctx context.Context, client *http.Client, baseEndpoint, apiToken string, secrets []string) (statusRequestLogsSummary, error) {
	code, raw, err := doStatusGET(ctx, client, baseEndpoint+"/console/api/request-logs?limit=1000", apiToken)
	if err == nil && code == http.StatusNotFound {
		code, raw, err = doStatusGET(ctx, client, baseEndpoint+"/console/api/flow/request-logs?limit=1000", apiToken)
	}
	if err != nil {
		return statusRequestLogsSummary{}, err
	}
	if code == http.StatusUnauthorized || code == http.StatusForbidden {
		return statusRequestLogsSummary{}, fmt.Errorf("%w: %s", errStatusUnauthorized, extractAPIErrorMessage(raw, "unauthorized"))
	}
	if code == http.StatusServiceUnavailable || code == http.StatusNotFound {
		return statusRequestLogsSummary{}, nil
	}
	if code != http.StatusOK {
		return statusRequestLogsSummary{}, errors.New(extractAPIErrorMessage(raw, fmt.Sprintf("request-logs returned HTTP %d", code)))
	}
	var payload struct {
		Logs  []gateway.FlowRequestLogView `json:"logs"`
		Total int                          `json:"total"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return statusRequestLogsSummary{}, errors.New("invalid request-logs JSON response")
	}
	return summarizeStatusRequestLogs(payload.Logs, payload.Total, secrets), nil
}

func doStatusGET(ctx context.Context, client *http.Client, targetURL, apiToken string) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Accept", "application/json")
	if tok := strings.TrimSpace(apiToken); tok != "" {
		req.Header.Set("Authorization", "Bearer "+tok)
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxStatusRespBodyBytes))
	if err != nil {
		return resp.StatusCode, nil, err
	}
	return resp.StatusCode, raw, nil
}

func extractAPIErrorMessage(raw []byte, fallback string) string {
	var parsed struct {
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(raw, &parsed) == nil {
		switch {
		case strings.TrimSpace(parsed.Message) != "":
			return strings.TrimSpace(parsed.Message)
		case strings.TrimSpace(parsed.Error) != "":
			return strings.TrimSpace(parsed.Error)
		}
	}
	return fallback
}
