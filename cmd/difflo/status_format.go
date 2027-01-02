package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type statusReport struct {
	Status          string                   `json:"status"`
	Ready           bool                     `json:"ready"`
	Service         string                   `json:"service,omitempty"`
	Version         string                   `json:"version,omitempty"`
	Endpoint        string                   `json:"endpoint,omitempty"`
	ServerTime      string                   `json:"server_time,omitempty"`
	AuthEnabled     bool                     `json:"auth_enabled"`
	AccountsSummary statusAccountsSummary    `json:"accounts_summary"`
	FlowAccounts    []statusFlowAccount      `json:"flow_accounts"`
	KlingAccounts   []statusKlingAccount     `json:"kling_accounts"`
	CaptchaPool     statusCaptchaPool        `json:"captcha_pool"`
	RequestLogs     statusRequestLogsSummary `json:"request_logs"`
	Error           string                   `json:"error,omitempty"`
}

type statusAccountsSummary struct {
	Total       int `json:"total"`
	Enabled     int `json:"enabled"`
	FlowTotal   int `json:"flow_total"`
	FlowActive  int `json:"flow_active"`
	FlowExpired int `json:"flow_expired"`
	KlingTotal  int `json:"kling_total"`
	KlingReady  int `json:"kling_ready"`
}

type statusFlowAccount struct {
	ID                string     `json:"id"`
	Email             string     `json:"email,omitempty"`
	Alias             string     `json:"alias,omitempty"`
	Tier              string     `json:"tier"`
	Credits           *float64   `json:"credits,omitempty"`
	CreditsKnown      bool       `json:"credits_known"`
	CreditsDisplay    string     `json:"credits_display"`
	Status            string     `json:"status"`
	Enabled           bool       `json:"enabled"`
	DisabledReason    string     `json:"disabled_reason,omitempty"`
	StatusReason      string     `json:"status_reason,omitempty"`
	Proxy             string     `json:"proxy,omitempty"`
	ActiveSlots       int        `json:"active_slots"`
	ActiveImageSlots  int        `json:"active_image_slots,omitempty"`
	ActiveVideoSlots  int        `json:"active_video_slots,omitempty"`
	MaxConcurrency    int        `json:"max_concurrency,omitempty"`
	RotationStatus    string     `json:"rotation_status,omitempty"`
	LastRotatedAt     *time.Time `json:"last_rotated_at,omitempty"`
	NextRotationAt    *time.Time `json:"next_rotation_at,omitempty"`
	LastRotationError string     `json:"last_rotation_error,omitempty"`
}

type statusKlingAccount struct {
	ID               string   `json:"id"`
	Alias            string   `json:"alias,omitempty"`
	Region           string   `json:"region"`
	Enabled          bool     `json:"enabled"`
	DisabledReason   string   `json:"disabled_reason,omitempty"`
	AuthStatus       string   `json:"auth_status"`
	AuthScope        string   `json:"auth_scope"`
	CanGenerate      bool     `json:"can_generate"`
	AvailableCredits *float64 `json:"available_credits,omitempty"`
	MembershipType   string   `json:"membership_type,omitempty"`
	ActiveSlots      int      `json:"active_slots"`
	HasPendingJobs   bool     `json:"has_pending_jobs,omitempty"`
}

type statusCaptchaPool struct {
	Strategy  string                  `json:"strategy"`
	Providers []statusCaptchaProvider `json:"providers"`
}

type statusCaptchaProvider struct {
	ID                  string     `json:"id"`
	Name                string     `json:"name"`
	Provider            string     `json:"provider"`
	Enabled             bool       `json:"enabled"`
	Priority            int        `json:"priority"`
	Weight              int        `json:"weight"`
	Status              string     `json:"status"`
	CooldownUntil       *time.Time `json:"cooldown_until,omitempty"`
	CooldownRemainingS  int64      `json:"cooldown_remaining_seconds"`
	CooldownReason      string     `json:"cooldown_reason,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
}

type statusRequestLogsSummary struct {
	Total            int                    `json:"total"`
	InspectedCount   int                    `json:"inspected_count"`
	SucceededCount   int                    `json:"succeeded_count"`
	FailedCount      int                    `json:"failed_count"`
	CanceledCount    int                    `json:"canceled_count,omitempty"`
	FailedByProvider map[string]int         `json:"failed_by_provider,omitempty"`
	ByStatus         map[string]int         `json:"by_status,omitempty"`
	LatestFailure    *statusFailureSnapshot `json:"latest_failure,omitempty"`
}

type statusFailureSnapshot struct {
	Provider  string    `json:"provider,omitempty"`
	Account   string    `json:"account,omitempty"`
	Model     string    `json:"model,omitempty"`
	Status    string    `json:"status"`
	Error     string    `json:"error,omitempty"`
	CreatedAt time.Time `json:"created_at"`
}

func emptyStatusReport(endpoint string) statusReport {
	return statusReport{
		Endpoint:      endpoint,
		FlowAccounts:  []statusFlowAccount{},
		KlingAccounts: []statusKlingAccount{},
		CaptchaPool: statusCaptchaPool{
			Strategy:  "balanced",
			Providers: []statusCaptchaProvider{},
		},
	}
}

func summarizeStatusRequestLogs(logs []gateway.FlowRequestLogView, total int, secrets []string) statusRequestLogsSummary {
	summary := statusRequestLogsSummary{
		Total:          max(total, len(logs)),
		InspectedCount: len(logs),
	}
	if len(logs) == 0 {
		return summary
	}

	byStatus := make(map[string]int)
	failedByProvider := make(map[string]int)
	for _, entry := range logs {
		st := strings.ToLower(strings.TrimSpace(entry.Status))
		if st == "" {
			st = "unknown"
		}
		byStatus[scrubSecrets(st, secrets...)]++
		switch st {
		case "succeeded":
			summary.SucceededCount++
		case "canceled", "cancelled":
			summary.CanceledCount++
		case "queued", "running", "preparing", "submitted", "polling", "reconciling":
		default:
			summary.FailedCount++
			prov := scrubSecrets(firstNonEmptyAuth(strings.ToLower(strings.TrimSpace(entry.Provider)), "flow"), secrets...)
			failedByProvider[prov]++
			if summary.LatestFailure == nil {
				summary.LatestFailure = &statusFailureSnapshot{
					Provider:  prov,
					Account:   scrubSecrets(entry.Account, secrets...),
					Model:     scrubSecrets(entry.Model, secrets...),
					Status:    scrubSecrets(st, secrets...),
					Error:     scrubSecrets(entry.Error, secrets...),
					CreatedAt: entry.CreatedAt,
				}
			}
		}
	}
	if len(byStatus) > 0 {
		summary.ByStatus = byStatus
	}
	if len(failedByProvider) > 0 {
		summary.FailedByProvider = failedByProvider
	}
	return summary
}

func summarizeStatusAccounts(flowAccounts []statusFlowAccount, klingAccounts []statusKlingAccount) statusAccountsSummary {
	sum := statusAccountsSummary{
		Total:      len(flowAccounts) + len(klingAccounts),
		FlowTotal:  len(flowAccounts),
		KlingTotal: len(klingAccounts),
	}
	for _, acc := range flowAccounts {
		if acc.Enabled {
			sum.Enabled++
		}
		switch strings.ToLower(strings.TrimSpace(acc.Status)) {
		case "active":
			sum.FlowActive++
		case "expired":
			sum.FlowExpired++
		}
		if strings.EqualFold(strings.TrimSpace(acc.RotationStatus), "expired") && !strings.EqualFold(strings.TrimSpace(acc.Status), "expired") {
			sum.FlowExpired++
		}
	}
	for _, acc := range klingAccounts {
		if acc.Enabled {
			sum.Enabled++
		}
		if acc.Enabled && (acc.CanGenerate || strings.EqualFold(strings.TrimSpace(acc.AuthStatus), "authenticated")) {
			sum.KlingReady++
		}
	}
	return sum
}

func writeStatusOutput(stdout, stderr io.Writer, mode inspectOutputMode, report statusReport, secrets ...string) bool {
	if mode == inspectOutputText {
		_, _ = io.WriteString(stdout, formatStatusText(report))
		return true
	}
	raw, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "difflo status encode error: %s\n", scrubSecrets(err.Error(), secrets...))
		return false
	}
	_, _ = fmt.Fprintln(stdout, scrubSecrets(string(raw), secrets...))
	return true
}

func formatStatusText(report statusReport) string {
	var buf bytes.Buffer
	_, _ = fmt.Fprintf(
		&buf,
		"Status: %s  Ready: %t  Version: %s  Endpoint: %s  Auth: %t  Accounts: %d (enabled %d)\n",
		cleanTableCell(dashIfEmpty(report.Status)),
		report.Ready,
		cleanTableCell(dashIfEmpty(report.Version)),
		cleanTableCell(dashIfEmpty(report.Endpoint)),
		report.AuthEnabled,
		report.AccountsSummary.Total,
		report.AccountsSummary.Enabled,
	)

	if len(report.FlowAccounts) > 0 {
		_, _ = fmt.Fprintln(&buf, "\nFlow Accounts:")
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ACCOUNT\tEMAIL\tTIER\tCREDITS\tSTATUS\tROTATION\tLAST ROTATED\tDETAIL")
		for _, acc := range report.FlowAccounts {
			lastRot := "-"
			if acc.LastRotatedAt != nil && !acc.LastRotatedAt.IsZero() {
				lastRot = acc.LastRotatedAt.UTC().Format(time.RFC3339)
			}
			var details []string
			if acc.LastRotationError != "" {
				details = append(details, acc.LastRotationError)
			}
			if acc.DisabledReason != "" {
				details = append(details, acc.DisabledReason)
			}
			if acc.StatusReason != "" && !slices.Contains(details, acc.StatusReason) {
				details = append(details, acc.StatusReason)
			}
			if acc.Proxy != "" {
				details = append(details, "proxy="+acc.Proxy)
			}
			detail := "-"
			if len(details) > 0 {
				detail = strings.Join(details, "; ")
			}
			_, _ = fmt.Fprintf(
				tw,
				"%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				cleanTableCell(acc.ID),
				cleanTableCell(dashIfEmpty(acc.Email)),
				cleanTableCell(dashIfEmpty(acc.Tier)),
				cleanTableCell(dashIfEmpty(acc.CreditsDisplay)),
				cleanTableCell(dashIfEmpty(acc.Status)),
				cleanTableCell(dashIfEmpty(acc.RotationStatus)),
				cleanTableCell(lastRot),
				cleanTableCell(detail),
			)
		}
		_ = tw.Flush()
	}

	if len(report.KlingAccounts) > 0 {
		_, _ = fmt.Fprintln(&buf, "\nKling Accounts:")
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "ACCOUNT\tREGION\tENABLED\tAUTH\tSCOPE\tCREDITS\tACTIVE SLOTS")
		for _, acc := range report.KlingAccounts {
			credits := "-"
			if acc.AvailableCredits != nil {
				credits = strconv.FormatFloat(*acc.AvailableCredits, 'f', -1, 64)
			}
			_, _ = fmt.Fprintf(
				tw,
				"%s\t%s\t%t\t%s\t%s\t%s\t%d\n",
				cleanTableCell(acc.ID),
				cleanTableCell(dashIfEmpty(acc.Region)),
				acc.Enabled,
				cleanTableCell(dashIfEmpty(acc.AuthStatus)),
				cleanTableCell(dashIfEmpty(acc.AuthScope)),
				credits,
				acc.ActiveSlots,
			)
		}
		_ = tw.Flush()
	}

	_, _ = fmt.Fprintf(&buf, "\nCaptcha Pool: strategy=%s  providers=%d\n",
		cleanTableCell(dashIfEmpty(report.CaptchaPool.Strategy)),
		len(report.CaptchaPool.Providers),
	)
	if len(report.CaptchaPool.Providers) > 0 {
		tw := tabwriter.NewWriter(&buf, 0, 0, 2, ' ', 0)
		_, _ = fmt.Fprintln(tw, "NAME\tPROVIDER\tSTATUS\tPRIORITY\tWEIGHT\tFAILURES\tCOOLDOWN\tREASON")
		for _, p := range report.CaptchaPool.Providers {
			cd := "-"
			if p.CooldownRemainingS > 0 {
				cd = fmt.Sprintf("%ds", p.CooldownRemainingS)
			}
			_, _ = fmt.Fprintf(
				tw,
				"%s\t%s\t%s\t%d\t%d\t%d\t%s\t%s\n",
				cleanTableCell(dashIfEmpty(firstNonEmptyAuth(p.Name, p.ID))),
				cleanTableCell(dashIfEmpty(p.Provider)),
				cleanTableCell(dashIfEmpty(p.Status)),
				p.Priority,
				p.Weight,
				p.ConsecutiveFailures,
				cd,
				cleanTableCell(dashIfEmpty(p.CooldownReason)),
			)
		}
		_ = tw.Flush()
	}

	_, _ = fmt.Fprintf(
		&buf,
		"\nRequest Logs: total=%d  inspected=%d  succeeded=%d  failed=%d\n",
		report.RequestLogs.Total,
		report.RequestLogs.InspectedCount,
		report.RequestLogs.SucceededCount,
		report.RequestLogs.FailedCount,
	)
	if report.RequestLogs.LatestFailure != nil {
		lf := report.RequestLogs.LatestFailure
		_, _ = fmt.Fprintf(
			&buf,
			"Latest Failure: provider=%s account=%s model=%s status=%s error=%s\n",
			cleanTableCell(dashIfEmpty(lf.Provider)),
			cleanTableCell(dashIfEmpty(lf.Account)),
			cleanTableCell(dashIfEmpty(lf.Model)),
			cleanTableCell(dashIfEmpty(lf.Status)),
			cleanTableCell(dashIfEmpty(lf.Error)),
		)
	}
	if report.Error != "" {
		_, _ = fmt.Fprintf(&buf, "Error: %s\n", cleanTableCell(report.Error))
	}
	return buf.String()
}

func printStatusUsage(w io.Writer) {
	_, _ = fmt.Fprintln(w, "Usage:")
	_, _ = fmt.Fprintln(w, "  difflo status [--addr url] [--config path] [--data-dir dir] [--json | --text | --format json|text]")
}
