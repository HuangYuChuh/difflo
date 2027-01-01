package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	defaultConsoleBatchMaxBytes int64 = 8 << 20
	minConsoleSecretScrubLen          = 6
)

var (
	ErrFlowAccountNotFound = errors.New("flow account not found")
	ErrInvalidFlowSession  = errors.New("invalid flow session")
	ErrFlowUpstream        = errors.New("flow validation upstream error")
)

type FlowAccountStatus string

const (
	FlowStatusActive   FlowAccountStatus = "active"
	FlowStatusDisabled FlowAccountStatus = "disabled"
	FlowStatusExpired  FlowAccountStatus = "expired"
	FlowStatusCooldown FlowAccountStatus = "cooldown"
)

type FlowAccountView struct {
	ID                  string            `json:"id"`
	Email               string            `json:"email"`
	Alias               string            `json:"alias"`
	Tier                string            `json:"tier"`
	Credits             *float64          `json:"credits"`
	CreditsKnown        bool              `json:"credits_known"`
	CreditsDisplay      string            `json:"credits_display"`
	Status              FlowAccountStatus `json:"status"`
	Enabled             bool              `json:"enabled"`
	DisabledReason      string            `json:"disabled_reason,omitempty"`
	StatusReason        string            `json:"status_reason,omitempty"`
	ConsecutiveFailures int               `json:"consecutive_failures,omitempty"`
	Proxy               string            `json:"proxy"`
	HasProxy            bool              `json:"has_proxy"`
	HasProxyPassword    bool              `json:"has_proxy_password"`
	Priority            int               `json:"priority"`
	ImageConcurrency    int               `json:"image_concurrency"`
	VideoConcurrency    int               `json:"video_concurrency"`
	MaxConcurrency      int               `json:"max_concurrency"`
	ActiveSlots         int               `json:"active_slots"`
	ActiveImageSlots    int               `json:"active_image_slots"`
	ActiveVideoSlots    int               `json:"active_video_slots"`
	HasSession          bool              `json:"has_session"`
	RotationStatus      string            `json:"rotation_status,omitempty"`
	LastRotatedAt       *time.Time        `json:"last_rotated_at,omitempty"`
	NextRotationAt      *time.Time        `json:"next_rotation_at,omitempty"`
	LastRotationError   string            `json:"last_rotation_error,omitempty"`
	UpdatedAt           time.Time         `json:"updated_at,omitempty"`
}

type FlowAccountImportInput struct {
	ID               string
	RawCookies       string
	Alias            string
	ProxyURL         string
	ImageConcurrency int
	VideoConcurrency int
	MaxConcurrency   int
	Priority         int
	Tier             string
	Credits          *float64
	Enabled          bool
	DisabledReason   string
}

type FlowAccountPatchInput struct {
	Alias            *string
	ProxyURL         *string
	ClearProxy       bool
	ImageConcurrency *int
	VideoConcurrency *int
	MaxConcurrency   *int
	Priority         *int
	Tier             *string
	Credits          *float64
	ClearCredits     bool
	Enabled          *bool
	DisabledReason   *string
	RawCookies       *string
}

type FlowBatchImportCandidate struct {
	Index    int
	IDHint   string
	Input    FlowAccountImportInput
	ParseErr string
}

type FlowBatchImportItemResult struct {
	Index   int              `json:"index"`
	Status  string           `json:"status"`
	ID      string           `json:"id,omitempty"`
	Email   string           `json:"email,omitempty"`
	Updated bool             `json:"updated,omitempty"`
	Account *FlowAccountView `json:"account,omitempty"`
	Error   string           `json:"error,omitempty"`
}

type FlowBatchImportReport struct {
	Total     int                         `json:"total"`
	Succeeded int                         `json:"succeeded"`
	Failed    int                         `json:"failed"`
	Created   int                         `json:"created"`
	Updated   int                         `json:"updated"`
	Results   []FlowBatchImportItemResult `json:"results"`
}

type FlowAccountExportEntry struct {
	ID               string          `json:"id"`
	Email            string          `json:"email,omitempty"`
	Alias            string          `json:"alias,omitempty"`
	Enabled          bool            `json:"enabled"`
	DisabledReason   string          `json:"disabled_reason,omitempty"`
	Tier             string          `json:"tier,omitempty"`
	Credits          *float64        `json:"credits,omitempty"`
	Priority         int             `json:"priority"`
	ImageConcurrency int             `json:"image_concurrency"`
	VideoConcurrency int             `json:"video_concurrency"`
	MaxConcurrency   int             `json:"max_concurrency,omitempty"`
	ProxyURL         string          `json:"proxy_url,omitempty"`
	Cookies          json.RawMessage `json:"cookies,omitempty"`
}

type FlowAccountsExportBundle struct {
	Version            int                      `json:"version"`
	Provider           string                   `json:"provider"`
	ExportedAt         time.Time                `json:"exported_at"`
	IncludeCredentials bool                     `json:"include_credentials"`
	Accounts           []FlowAccountExportEntry `json:"accounts"`
}

type FlowConsoleService interface {
	ListAccounts(ctx context.Context) ([]FlowAccountView, error)
	ImportAccount(ctx context.Context, input FlowAccountImportInput) (FlowAccountView, bool, error)
	UpdateAccount(ctx context.Context, accountID string, patch FlowAccountPatchInput) (FlowAccountView, error)
	SetAccountEnabled(ctx context.Context, accountID string, enabled bool, reason string) (FlowAccountView, error)
	DeleteAccount(ctx context.Context, accountID string) error
	BatchImportAccounts(ctx context.Context, items []FlowBatchImportCandidate) (FlowBatchImportReport, error)
	ExportAccounts(ctx context.Context, includeCredentials bool) (FlowAccountsExportBundle, error)
}

func NormalizeFlowTier(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "unknown") {
		return "unknown", nil
	}
	if tier, ok := domain.ParseFlowTier(trimmed); ok {
		return string(tier), nil
	}
	return "", fmt.Errorf("%w: unsupported Flow tier %q", ErrInvalidRequest, raw)
}

func ReplaceRedactedPlaceholder(raw, replacement string) string {
	out := raw
	for _, token := range []string{vault.RedactedPlaceholder, "%5BREDACTED%5D"} {
		upperToken := strings.ToUpper(token)
		var b strings.Builder
		rest := out
		for {
			idx := strings.Index(strings.ToUpper(rest), upperToken)
			if idx < 0 {
				b.WriteString(rest)
				break
			}
			b.WriteString(rest[:idx])
			b.WriteString(replacement)
			rest = rest[idx+len(token):]
		}
		out = b.String()
	}
	return out
}

func ValidateConsoleProxyURL(raw string) error {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	for _, r := range trimmed {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: invalid proxy_url", ErrInvalidRequest)
		}
	}
	parseCandidate := ReplaceRedactedPlaceholder(trimmed, "%5BREDACTED%5D")
	parsed, err := url.Parse(parseCandidate)
	if err != nil || parsed.Host == "" || parsed.Hostname() == "" {
		return fmt.Errorf("%w: invalid proxy_url", ErrInvalidRequest)
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https", "socks5", "socks5h":
		return nil
	default:
		return fmt.Errorf("%w: unsupported proxy_url scheme %q", ErrInvalidRequest, parsed.Scheme)
	}
}

func ProxyHasPassword(raw string) bool {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return false
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.User == nil {
		return false
	}
	pass, ok := parsed.User.Password()
	return ok && pass != ""
}

func ProxyContainsRedactedPlaceholder(raw string) bool {
	upper := strings.ToUpper(strings.TrimSpace(raw))
	return strings.Contains(upper, strings.ToUpper(vault.RedactedPlaceholder)) ||
		strings.Contains(upper, "%5BREDACTED%5D")
}

func RedactProxyURL(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	parsed, err := url.Parse(trimmed)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		if at := strings.LastIndex(trimmed, "@"); at >= 0 {
			if idx := strings.Index(trimmed, "://"); idx >= 0 && idx+3 <= at {
				return trimmed[:idx+3] + vault.RedactedPlaceholder + trimmed[at:]
			}
			return vault.RedactedPlaceholder + trimmed[at:]
		}
		return SanitizeMessage(trimmed)
	}

	var b strings.Builder
	b.WriteString(strings.ToLower(parsed.Scheme))
	b.WriteString("://")
	if parsed.User != nil {
		user := parsed.User.Username()
		_, hasPass := parsed.User.Password()
		if hasPass {
			if user != "" {
				b.WriteString(url.PathEscape(user))
			}
			b.WriteByte(':')
			b.WriteString(vault.RedactedPlaceholder)
			b.WriteByte('@')
		} else if user != "" {
			b.WriteString(url.PathEscape(user))
			b.WriteByte('@')
		}
	}
	b.WriteString(parsed.Host)
	if ep := parsed.EscapedPath(); ep != "" {
		b.WriteString(ep)
	}
	if parsed.RawQuery != "" {
		b.WriteByte('?')
		b.WriteString(SanitizeMessage(parsed.RawQuery))
	}
	return SanitizeMessage(b.String())
}

func sanitizeFlowAccountView(v FlowAccountView) FlowAccountView {
	out := v
	out.ID = strings.TrimSpace(out.ID)
	out.Email = strings.TrimSpace(out.Email)
	out.Alias = strings.TrimSpace(out.Alias)
	if tier, err := NormalizeFlowTier(out.Tier); err == nil {
		out.Tier = tier
	} else {
		out.Tier = "unknown"
	}
	if out.Credits != nil {
		val := *out.Credits
		if math.IsNaN(val) || math.IsInf(val, 0) {
			out.Credits = nil
			out.CreditsKnown = false
		} else {
			cp := val
			out.Credits = &cp
		}
	}
	if !out.CreditsKnown || out.Credits == nil {
		out.Credits = nil
		out.CreditsKnown = false
		out.CreditsDisplay = "unknown"
	} else if strings.TrimSpace(out.CreditsDisplay) == "" {
		out.CreditsDisplay = strconv.FormatFloat(*out.Credits, 'f', -1, 64)
	}
	if out.Status == "" {
		if out.Enabled {
			out.Status = FlowStatusActive
		} else {
			out.Status = FlowStatusDisabled
		}
	}
	out.DisabledReason = SanitizeMessage(strings.TrimSpace(out.DisabledReason))
	out.StatusReason = SanitizeMessage(strings.TrimSpace(out.StatusReason))
	out.RotationStatus = strings.TrimSpace(out.RotationStatus)
	out.LastRotationError = SanitizeMessage(strings.TrimSpace(out.LastRotationError))
	out.Proxy = RedactProxyURL(out.Proxy)
	out.HasProxy = out.Proxy != ""
	return out
}

func collectConsoleSecrets(rawCookies, rawProxy string) []string {
	var secrets []string
	add := func(v string) {
		trimmed := strings.TrimSpace(v)
		if len(trimmed) >= minConsoleSecretScrubLen {
			secrets = append(secrets, trimmed)
		}
	}
	add(rawCookies)
	if unquoted, err := strconv.Unquote(strings.TrimSpace(rawCookies)); err == nil {
		add(unquoted)
		collectHeaderCookieValues(unquoted, add)
	} else {
		collectHeaderCookieValues(rawCookies, add)
	}
	var cookieObjs []struct {
		Value string `json:"value"`
	}
	if json.Unmarshal([]byte(rawCookies), &cookieObjs) == nil {
		for _, c := range cookieObjs {
			add(c.Value)
		}
	}

	if trimmedProxy := strings.TrimSpace(rawProxy); trimmedProxy != "" {
		if parsed, err := url.Parse(trimmedProxy); err == nil && parsed.User != nil {
			if pass, ok := parsed.User.Password(); ok && pass != "" {
				secrets = append(secrets, pass)
			}
			if ui := parsed.User.String(); ui != "" {
				secrets = append(secrets, ui)
			}
		}
	}
	return secrets
}

func collectHeaderCookieValues(raw string, add func(string)) {
	for _, line := range strings.Split(strings.ReplaceAll(raw, "\r\n", "\n"), "\n") {
		for _, part := range strings.Split(line, ";") {
			if _, val, ok := strings.Cut(part, "="); ok {
				add(val)
			}
		}
	}
}

func scrubConsoleSecrets(msg string, secrets ...string) string {
	out := msg
	for _, sec := range secrets {
		if sec == "" || strings.EqualFold(sec, vault.RedactedPlaceholder) {
			continue
		}
		out = strings.ReplaceAll(out, sec, vault.RedactedPlaceholder)
		if esc := url.QueryEscape(sec); esc != "" && esc != sec {
			out = strings.ReplaceAll(out, esc, vault.RedactedPlaceholder)
		}
		if pathEsc := url.PathEscape(sec); pathEsc != "" && pathEsc != sec {
			out = strings.ReplaceAll(out, pathEsc, vault.RedactedPlaceholder)
		}
	}
	return SanitizeMessage(out)
}

func firstNonEmptyConsole(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
