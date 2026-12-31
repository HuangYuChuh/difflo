package flow

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

const rpcGetCredits = "nzlxg"

// FlowCreditsInfo 保存从 Flow 上游 nzlxg RPC 查询到的账号剩余积分、订阅等级与刷新时间。
type FlowCreditsInfo struct {
	Credits  float64
	Tier     domain.FlowTier
	Email    string
	ResetsAt *time.Time
}

// GetCredits 调用 Flow nzlxg batchexecute RPC 查询当前账号积分余额与订阅等级。
func (c *rpcClient) GetCredits(
	ctx context.Context,
	accountID string,
	baseURL *url.URL,
	vaultKey string,
	httpClient *http.Client,
	extraSecrets ...string,
) (FlowCreditsInfo, error) {
	payload, _, err := c.CallRPC(ctx, accountID, baseURL, vaultKey, httpClient, rpcGetCredits, []any{}, "/projects", "", extraSecrets...)
	if err != nil {
		return FlowCreditsInfo{}, err
	}
	info, err := parseFlowCreditsPayload(payload)
	if err != nil {
		return FlowCreditsInfo{}, &APIError{
			Kind:    ErrUpstreamTransient,
			Code:    "flow_upstream_transient",
			Message: redactSecrets(err.Error(), extraSecrets...),
			Sent:    true,
		}
	}
	if email := c.resolveAccountEmail(ctx, accountID, vaultKey); email != "" {
		info.Email = email
	}
	return info, nil
}

func (c *rpcClient) resolveAccountEmail(ctx context.Context, accountID, vaultKey string) string {
	if c.sessions != nil {
		if rec, err := c.sessions.SessionForAccount(ctx, accountID); err == nil && rec.Email != "" {
			return CanonicalEmail(rec.Email)
		}
	}
	if c.vault != nil {
		if rec, err := LoadSession(c.vault, accountID, vaultKey); err == nil && rec.Email != "" {
			return CanonicalEmail(rec.Email)
		}
	}
	if strings.Contains(accountID, "@") {
		return CanonicalEmail(accountID)
	}
	return ""
}

func parseFlowCreditsPayload(payload any) (FlowCreditsInfo, error) {
	switch val := payload.(type) {
	case []any:
		return parseFlowCreditsList(val)
	case map[string]any:
		return parseFlowCreditsMap(val)
	default:
		return FlowCreditsInfo{}, fmt.Errorf("unexpected credits payload type %T", payload)
	}
}

func parseFlowCreditsList(values []any) (FlowCreditsInfo, error) {
	if len(values) == 1 {
		if inner, ok := values[0].([]any); ok {
			values = inner
		} else if innerMap, ok := values[0].(map[string]any); ok {
			return parseFlowCreditsMap(innerMap)
		}
	}
	if len(values) == 0 {
		return FlowCreditsInfo{
			Credits: 0,
			Tier:    domain.FlowTierFree,
		}, nil
	}

	credits, ok := parseNonNegativeCredits(values[0])
	if !ok {
		return FlowCreditsInfo{}, fmt.Errorf("invalid credits balance field in nzlxg response")
	}

	var rawTier any
	hasTierField := len(values) > 1 && values[1] != nil
	if hasTierField {
		rawTier = values[1]
	}
	tier := extractFlowPaygateTier(rawTier, hasTierField, credits)

	var resetsAt *time.Time
	if len(values) > 6 && values[6] != nil {
		resetsAt = parseFlowRefreshTimestamp(values[6])
	}

	return FlowCreditsInfo{
		Credits:  credits,
		Tier:     tier,
		ResetsAt: resetsAt,
	}, nil
}

func parseFlowCreditsMap(m map[string]any) (FlowCreditsInfo, error) {
	var (
		credits    float64
		hasCredits bool
	)
	for _, key := range []string{"credits", "remainingCredits", "remaining_credits", "balance"} {
		if raw, exists := m[key]; exists && raw != nil {
			v, ok := parseNonNegativeCredits(raw)
			if !ok {
				return FlowCreditsInfo{}, fmt.Errorf("invalid %s value in credits response", key)
			}
			credits = v
			hasCredits = true
			break
		}
	}
	if !hasCredits {
		return FlowCreditsInfo{}, fmt.Errorf("credits field missing in response object")
	}

	var (
		rawTier      any
		hasTierField bool
	)
	for _, key := range []string{
		"userPaygateTier",
		"user_paygate_tier",
		"paygateTier",
		"paygate_tier",
		"subscriptionTier",
		"subscription_tier",
		"tier",
	} {
		if raw, exists := m[key]; exists && raw != nil {
			if s, isStr := raw.(string); isStr && strings.TrimSpace(s) == "" {
				continue
			}
			rawTier = raw
			hasTierField = true
			break
		}
	}
	tier := extractFlowPaygateTier(rawTier, hasTierField, credits)

	var resetsAt *time.Time
	for _, key := range []string{"nextRefreshAt", "next_refresh_at", "resetsAt", "resets_at"} {
		if raw, exists := m[key]; exists && raw != nil {
			if ts := parseFlowRefreshTimestamp(raw); ts != nil {
				resetsAt = ts
				break
			}
		}
	}

	var email string
	if rawEmail, ok := m["email"].(string); ok && strings.Contains(rawEmail, "@") {
		email = CanonicalEmail(rawEmail)
	}

	return FlowCreditsInfo{
		Credits:  credits,
		Tier:     tier,
		Email:    email,
		ResetsAt: resetsAt,
	}, nil
}

func extractFlowPaygateTier(raw any, hasTierField bool, credits float64) domain.FlowTier {
	if !hasTierField || raw == nil {
		if credits > 0 {
			return domain.FlowTierPlus
		}
		return domain.FlowTierFree
	}
	if n, ok := parseExactInt(raw); ok {
		if tier, known := domain.ParseFlowTierNumber(n); known {
			return tier
		}
		return domain.FlowTierFree
	}
	if s, ok := raw.(string); ok {
		if tier, known := domain.ParseFlowTier(s); known {
			return tier
		}
		return domain.FlowTierFree
	}
	return domain.FlowTierFree
}

func parseNonNegativeCredits(v any) (float64, bool) {
	switch val := v.(type) {
	case nil:
		return 0, true
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) || val < 0 {
			return 0, false
		}
		return val, true
	case int:
		if val < 0 {
			return 0, false
		}
		return float64(val), true
	case int64:
		if val < 0 {
			return 0, false
		}
		return float64(val), true
	case json.Number:
		f, err := val.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
			return 0, false
		}
		return f, true
	case string:
		trimmed := strings.TrimSpace(val)
		if trimmed == "" {
			return 0, false
		}
		f, err := strconv.ParseFloat(trimmed, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) || f < 0 {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func parseExactInt(v any) (int, bool) {
	switch val := v.(type) {
	case int:
		return val, true
	case int64:
		return int(val), true
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false
		}
		n := int(val)
		if float64(n) != val {
			return 0, false
		}
		return n, true
	case json.Number:
		n, err := val.Int64()
		if err != nil {
			return 0, false
		}
		return int(n), true
	case string:
		trimmed := strings.TrimSpace(val)
		if trimmed == "" || !isAllDigits(trimmed) {
			return 0, false
		}
		n, err := strconv.Atoi(trimmed)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

func parseFlowRefreshTimestamp(v any) *time.Time {
	if list, ok := v.([]any); ok {
		if len(list) == 0 {
			return nil
		}
		sec, ok := parseExactInt64(list[0])
		if !ok || sec <= 1_000_000_000 {
			return nil
		}
		var nsec int64
		if len(list) > 1 {
			if ns, ok := parseExactInt64(list[1]); ok && ns >= 0 && ns < 1_000_000_000 {
				nsec = ns
			}
		}
		ts := time.Unix(sec, nsec).UTC()
		return &ts
	}
	if sec, ok := parseExactInt64(v); ok && sec > 1_000_000_000 {
		ts := time.Unix(sec, 0).UTC()
		return &ts
	}
	if s, ok := v.(string); ok {
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(s)); err == nil {
			utc := parsed.UTC()
			return &utc
		}
	}
	return nil
}

func parseExactInt64(v any) (int64, bool) {
	switch val := v.(type) {
	case int:
		return int64(val), true
	case int64:
		return val, true
	case float64:
		if math.IsNaN(val) || math.IsInf(val, 0) {
			return 0, false
		}
		n := int64(val)
		if float64(n) != val {
			return 0, false
		}
		return n, true
	case json.Number:
		n, err := val.Int64()
		if err != nil {
			return 0, false
		}
		return n, true
	case string:
		trimmed := strings.TrimSpace(val)
		if trimmed == "" || !isAllDigits(trimmed) {
			return 0, false
		}
		n, err := strconv.ParseInt(trimmed, 10, 64)
		if err != nil {
			return 0, false
		}
		return n, true
	default:
		return 0, false
	}
}

// AccountTier 返回指定 Flow 账号当前已缓存/同步的订阅等级（未同步时为 domain.FlowTierUnknown）。
func (a *Adapter) AccountTier(accountID string) domain.FlowTier {
	if a == nil {
		return domain.FlowTierUnknown
	}
	cleanID := strings.TrimSpace(accountID)
	a.tierMu.RLock()
	tier := a.accountTiers[cleanID]
	a.tierMu.RUnlock()
	return tier.Canonical()
}

// SeedAccountTier 写入或更新适配器缓存中的账号 Flow 订阅等级。
func (a *Adapter) SeedAccountTier(accountID string, tier domain.FlowTier) {
	if a == nil {
		return
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return
	}
	canonical := tier.Canonical()
	a.tierMu.Lock()
	if a.accountTiers == nil {
		a.accountTiers = make(map[string]domain.FlowTier)
	}
	if canonical == domain.FlowTierUnknown {
		delete(a.accountTiers, cleanID)
	} else {
		a.accountTiers[cleanID] = canonical
	}
	a.tierMu.Unlock()
}

func (a *Adapter) checkAccountTierEligibility(accountID string, spec domain.JobSpec) error {
	reqTier, reason := domain.RequiredFlowTier(spec)
	if reqTier == domain.FlowTierUnknown {
		return nil
	}
	curTier := a.AccountTier(accountID)
	if curTier.Satisfies(reqTier) {
		return nil
	}
	return fmt.Errorf("%w: account %q has Flow tier %s; %s",
		adapter.ErrCandidateIneligible, strings.TrimSpace(accountID), curTier.Display(), reason)
}

// Quota 查询指定 Flow 账号的实时剩余积分与订阅等级（monthly_sub 精确余额），并更新本地等级缓存。
func (a *Adapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	cleanID := strings.TrimSpace(accountID)
	acc, err := a.account(cleanID)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}

	info, err := a.client.GetCredits(ctx, cleanID, acc.baseURL, acc.cfg.VaultKey, acc.httpClient, acc.secrets...)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}

	a.SeedAccountTier(cleanID, info.Tier)

	return adapter.QuotaSnapshot{
		AccountID: cleanID,
		Tier:      info.Tier,
		Email:     info.Email,
		Buckets: []domain.CreditBucket{
			{
				Kind:       domain.BucketMonthlySub,
				Remaining:  info.Credits,
				KnownExact: true,
				ResetsAt:   info.ResetsAt,
			},
		},
	}, nil
}
