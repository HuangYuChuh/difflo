package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type inspectOutputMode string

const (
	inspectOutputJSON inspectOutputMode = "json"
	inspectOutputText inspectOutputMode = "text"
	minCLICookieScrub                   = 6
)

type inspectFormatFlags struct {
	jsonOut *bool
	textOut *bool
	format  *string
}

func bindInspectFormatFlags(fs *flag.FlagSet) inspectFormatFlags {
	return inspectFormatFlags{
		jsonOut: fs.Bool("json", false, "Format output as JSON (default)"),
		textOut: fs.Bool("text", false, "Format output as human-readable text"),
		format:  fs.String("format", "", "Output format: json or text"),
	}
}

func (f inspectFormatFlags) resolve(fs *flag.FlagSet, subcmd string, stderr io.Writer) (inspectOutputMode, bool) {
	var jsonVisited, textVisited, formatVisited bool
	fs.Visit(func(fl *flag.Flag) {
		switch fl.Name {
		case "json":
			jsonVisited = true
		case "text":
			textVisited = true
		case "format":
			formatVisited = true
		}
	})

	var mode inspectOutputMode
	if formatVisited {
		switch strings.ToLower(strings.TrimSpace(*f.format)) {
		case "json":
			mode = inspectOutputJSON
		case "text":
			mode = inspectOutputText
		default:
			_, _ = fmt.Fprintf(stderr, "difflo %s flag error: unsupported --format (use json or text)\n", subcmd)
			return "", false
		}
	}

	if jsonVisited && textVisited && *f.jsonOut == *f.textOut {
		_, _ = fmt.Fprintf(stderr, "difflo %s flag error: conflicting --json and --text flags\n", subcmd)
		return "", false
	}

	if jsonVisited {
		want := inspectOutputText
		if *f.jsonOut {
			want = inspectOutputJSON
		}
		if mode != "" && mode != want {
			_, _ = fmt.Fprintf(stderr, "difflo %s flag error: conflicting --json and --format flags\n", subcmd)
			return "", false
		}
		mode = want
	}

	if textVisited {
		want := inspectOutputJSON
		if *f.textOut {
			want = inspectOutputText
		}
		if mode != "" && mode != want {
			_, _ = fmt.Fprintf(stderr, "difflo %s flag error: conflicting --text and --format flags\n", subcmd)
			return "", false
		}
		mode = want
	}

	if mode == "" {
		mode = inspectOutputJSON
	}
	return mode, true
}

func collectConfigSecrets(cfg config.Config) []string {
	var secrets []string
	if tok := strings.TrimSpace(cfg.APIToken); len(tok) >= 4 {
		secrets = append(secrets, tok)
	}
	if envTok := strings.TrimSpace(os.Getenv(config.APITokenEnvVar)); len(envTok) >= 4 {
		secrets = append(secrets, envTok)
	}
	secrets = appendURLSecrets(secrets, cfg.PublicBaseURL)
	for _, prov := range cfg.Providers {
		secrets = appendURLSecrets(secrets, prov.Endpoint)
		if prov.Captcha != nil {
			if key := strings.TrimSpace(prov.Captcha.APIKey); len(key) >= 4 {
				secrets = append(secrets, key)
			}
			secrets = appendURLSecrets(secrets, prov.Captcha.BaseURL)
		}
		for _, entry := range prov.CaptchaPool {
			if key := strings.TrimSpace(entry.APIKey); len(key) >= 4 {
				secrets = append(secrets, key)
			}
			secrets = appendURLSecrets(secrets, entry.BaseURL)
		}
	}
	for _, acc := range cfg.ResolvedAccounts() {
		secrets = appendURLSecrets(secrets, acc.ProxyURL, acc.BaseURL, acc.QuotaURL)
		for k, v := range acc.ExtraEnv {
			if vault.IsSensitiveKey(k) {
				if cleanVal := strings.TrimSpace(v); len(cleanVal) >= 4 {
					secrets = append(secrets, cleanVal)
				}
			}
		}
	}
	return secrets
}

func collectRuntimeSecrets(rt *app.Runtime, cfg config.Config, base []string) []string {
	if rt == nil {
		return slices.Clone(base)
	}
	return collectVaultSecrets(rt.Vault, cfg, base)
}

func collectVaultSecrets(v vault.Vault, cfg config.Config, base []string) []string {
	secrets := slices.Clone(base)
	if v == nil {
		return secrets
	}
	addPlainVaultKey := func(rawKey string) {
		vk := strings.TrimSpace(rawKey)
		if vk == "" {
			return
		}
		if sec, err := v.Get(vk); err == nil {
			if val := strings.TrimSpace(sec.Expose()); len(val) >= 4 && !strings.HasPrefix(val, "{") && !strings.HasPrefix(val, "[") {
				secrets = append(secrets, val)
			}
		}
	}
	for _, prov := range cfg.Providers {
		if prov.Captcha != nil {
			addPlainVaultKey(prov.Captcha.VaultKey)
		}
		for _, entry := range prov.CaptchaPool {
			addPlainVaultKey(entry.VaultKey)
		}
	}
	for _, acc := range cfg.ResolvedAccounts() {
		if !strings.EqualFold(acc.Provider, flow.ProviderName) {
			addPlainVaultKey(acc.VaultKey)
		}
	}
	if sessions, err := flow.ListSessions(v); err == nil {
		for _, rec := range sessions {
			for _, c := range rec.Cookies {
				if c.Name != "" && c.Value != "" {
					secrets = append(secrets, c.Name+"="+c.Value)
				}
				if len(c.Value) >= minCLICookieScrub {
					secrets = append(secrets, c.Value)
				}
			}
		}
	}
	for _, key := range v.List() {
		if !strings.HasPrefix(key, kling.TokenPrefix) &&
			!strings.HasPrefix(key, kling.PendingPrefix) &&
			!strings.HasPrefix(key, libtvPendingKeyPrefix) &&
			!strings.HasPrefix(key, "libtv/oauth/") &&
			!strings.HasPrefix(key, "mcp/oauth/") &&
			!strings.HasPrefix(key, "mcp/oauth_pending/") {
			continue
		}
		sec, err := v.Get(key)
		if err != nil {
			continue
		}
		var bundle struct {
			AccessToken  string `json:"access_token"`
			RefreshToken string `json:"refresh_token"`
			ClientSecret string `json:"client_secret"`
			Verifier     string `json:"verifier"`
		}
		if json.Unmarshal([]byte(sec.Expose()), &bundle) == nil {
			for _, tok := range []string{bundle.AccessToken, bundle.RefreshToken, bundle.ClientSecret, bundle.Verifier} {
				if clean := strings.TrimSpace(tok); len(clean) >= minCLICookieScrub {
					secrets = append(secrets, clean)
				}
			}
		}
	}
	return secrets
}

func sanitizeDoctorReport(report app.DoctorReport, secrets ...string) app.DoctorReport {
	clean := report
	clean.DataDir = scrubSecrets(clean.DataDir, secrets...)
	clean.VaultSource = scrubSecrets(clean.VaultSource, secrets...)
	clean.DBPath = scrubSecrets(clean.DBPath, secrets...)
	clean.Error = scrubSecrets(clean.Error, secrets...)
	if len(report.FlowAccounts) > 0 {
		clean.FlowAccounts = make([]app.FlowDoctorCheck, len(report.FlowAccounts))
		for i, chk := range report.FlowAccounts {
			chk.ProxyURL = scrubSecrets(vault.RedactURL(chk.ProxyURL), secrets...)
			chk.DisabledReason = scrubSecrets(chk.DisabledReason, secrets...)
			chk.Error = scrubSecrets(chk.Error, secrets...)
			clean.FlowAccounts[i] = chk
		}
	}
	return clean
}

func sanitizeQuotaReport(report app.QuotaReport, secrets ...string) app.QuotaReport {
	clean := report
	if len(report.FlowAccounts) > 0 {
		clean.FlowAccounts = make([]app.FlowAccountQuota, len(report.FlowAccounts))
		for i, fa := range report.FlowAccounts {
			fa.ProxyURL = scrubSecrets(vault.RedactURL(fa.ProxyURL), secrets...)
			fa.DisabledReason = scrubSecrets(fa.DisabledReason, secrets...)
			fa.Error = scrubSecrets(fa.Error, secrets...)
			clean.FlowAccounts[i] = fa
		}
	}
	if len(report.SyncResults) > 0 {
		clean.SyncResults = make([]app.QuotaSyncResult, len(report.SyncResults))
		for i, sr := range report.SyncResults {
			sr.Error = scrubSecrets(sr.Error, secrets...)
			clean.SyncResults[i] = sr
		}
	}
	if len(report.Accounts) > 0 {
		clean.Accounts = make([]domain.AccountState, len(report.Accounts))
		for i, acc := range report.Accounts {
			acc.ProxyURL = scrubSecrets(vault.RedactURL(acc.ProxyURL), secrets...)
			acc.DisabledReason = scrubSecrets(acc.DisabledReason, secrets...)
			clean.Accounts[i] = acc
		}
	}
	return clean
}

func writeDoctorOutput(stdout, stderr io.Writer, mode inspectOutputMode, report app.DoctorReport, secrets ...string) bool {
	clean := sanitizeDoctorReport(report, secrets...)
	if mode == inspectOutputText {
		_, _ = io.WriteString(stdout, formatDoctorText(clean))
		return true
	}
	raw, err := json.MarshalIndent(clean, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo doctor encode error: %s\n", scrubSecrets(err.Error(), secrets...))
		return false
	}
	_, _ = fmt.Fprintln(stdout, string(raw))
	return true
}

func writeQuotaOutput(stdout, stderr io.Writer, mode inspectOutputMode, report app.QuotaReport, secrets ...string) bool {
	clean := sanitizeQuotaReport(report, secrets...)
	if mode == inspectOutputText {
		_, _ = io.WriteString(stdout, formatQuotaText(clean))
		return true
	}
	raw, err := json.MarshalIndent(clean, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo quota encode error: %s\n", scrubSecrets(err.Error(), secrets...))
		return false
	}
	_, _ = fmt.Fprintln(stdout, string(raw))
	return true
}

func formatDoctorText(report app.DoctorReport) string {
	var buf bytes.Buffer
	adaptersLabel := "none"
	if len(report.Adapters) > 0 {
		adaptersLabel = strings.Join(report.Adapters, ", ")
	}
	_, _ = fmt.Fprintf(
		&buf,
		"Status: %s  Ready: %t  Version: %s  Ledger: %s  Adapters: %s (%d)  Accounts: %d\n",
		report.Status,
		report.Ready,
		report.Version,
		report.LedgerBackend,
		adaptersLabel,
		report.AdapterCount,
		report.AccountCount,
	)

	if len(report.FlowAccounts) > 0 {
		_, _ = fmt.Fprintln(&buf, "\nFlow Accounts:")
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ACCOUNT\tEMAIL\tENABLED\tVALID\tSTATUS\tPROXY\tDETAIL")
		for _, chk := range report.FlowAccounts {
			email := dashIfEmpty(chk.Email)
			proxy := dashIfEmpty(vault.RedactURL(chk.ProxyURL))
			detail := "ok"
			switch {
			case chk.Error != "":
				detail = chk.Error
			case chk.DisabledReason != "":
				detail = chk.DisabledReason
			case !chk.Valid:
				detail = chk.Status
			}
			_, _ = fmt.Fprintf(
				tw,
				"%s\t%s\t%t\t%t\t%s\t%s\t%s\n",
				cleanTableCell(chk.AccountID),
				cleanTableCell(email),
				chk.Enabled,
				chk.Valid,
				cleanTableCell(chk.Status),
				cleanTableCell(proxy),
				cleanTableCell(detail),
			)
		}
		_ = tw.Flush()
	}

	if report.Error != "" {
		_, _ = fmt.Fprintf(&buf, "Error: %s\n", cleanTableCell(report.Error))
	}
	return buf.String()
}

func formatQuotaText(report app.QuotaReport) string {
	var buf bytes.Buffer
	_, _ = fmt.Fprintf(
		&buf,
		"Version: %s  Ledger: %s  Accounts: %d\n",
		report.Version,
		report.LedgerBackend,
		len(report.Accounts),
	)

	if len(report.FlowAccounts) > 0 {
		_, _ = fmt.Fprintln(&buf, "\nFlow Accounts:")
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ACCOUNT\tEMAIL\tFLOW TIER\tCREDITS\tSTATUS\tDETAIL")
		for _, fa := range report.FlowAccounts {
			credits := "-"
			if fa.KnownExact && fa.RemainingCredits != nil {
				credits = strconv.FormatFloat(*fa.RemainingCredits, 'f', -1, 64)
			}
			var details []string
			if fa.Error != "" {
				details = append(details, fa.Error)
			}
			if fa.DisabledReason != "" {
				details = append(details, fa.DisabledReason)
			}
			if fa.ProxyURL != "" {
				details = append(details, "proxy="+vault.RedactURL(fa.ProxyURL))
			}
			if fa.ResetsAt != nil {
				details = append(details, "resets="+fa.ResetsAt.UTC().Format("2006-01-02T15:04:05Z"))
			}
			detailText := "-"
			if len(details) > 0 {
				detailText = strings.Join(details, "; ")
			}
			_, _ = fmt.Fprintf(
				tw,
				"%s\t%s\t%s\t%s\t%s\t%s\n",
				cleanTableCell(fa.AccountID),
				cleanTableCell(dashIfEmpty(fa.Email)),
				cleanTableCell(fa.Tier.Display()),
				credits,
				cleanTableCell(fa.Status),
				cleanTableCell(detailText),
			)
		}
		_ = tw.Flush()
	}

	var nonFlow []domain.AccountState
	for _, acc := range report.Accounts {
		if !strings.EqualFold(acc.Provider, flow.ProviderName) {
			nonFlow = append(nonFlow, acc)
		}
	}
	if len(nonFlow) > 0 {
		heading := "\nAccounts:"
		if len(report.FlowAccounts) > 0 {
			heading = "\nOther Accounts:"
		}
		_, _ = fmt.Fprintln(&buf, heading)
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ACCOUNT\tPROVIDER\tENABLED\tCREDITS")
		for _, acc := range nonFlow {
			credits := "-"
			for _, b := range acc.Buckets {
				if b.KnownExact {
					credits = fmt.Sprintf("%s:%s", b.Kind, strconv.FormatFloat(b.Remaining, 'f', -1, 64))
					break
				}
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%t\t%s\n", cleanTableCell(acc.ID), cleanTableCell(acc.Provider), acc.Enabled, credits)
		}
		_ = tw.Flush()
	}

	return buf.String()
}

var tableCellReplacer = strings.NewReplacer("\r\n", " ", "\n", " ", "\r", " ", "\t", " ")

func cleanTableCell(s string) string {
	return tableCellReplacer.Replace(strings.TrimSpace(s))
}

func dashIfEmpty(s string) string {
	if trimmed := strings.TrimSpace(s); trimmed != "" {
		return trimmed
	}
	return "-"
}

func printDoctorUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo doctor [--config path] [--data-dir dir] [--db path] [--json | --text | --format json|text]")
}

func printQuotaUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo quota [--config path] [--data-dir dir] [--db path] [--sync=true] [--json | --text | --format json|text]")
}
