package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	CaptchaStrategyBalanced = "balanced"
	CaptchaStrategyFailover = "failover"

	DefaultCaptchaShortCooldown = 60 * time.Second
	DefaultCaptchaLongCooldown  = 10 * time.Minute

	maxCooldownReasonBytes = 240
)

// CaptchaProviderState represents the runtime health state of one captcha pool entry.
type CaptchaProviderState string

const (
	CaptchaStateActive   CaptchaProviderState = "active"
	CaptchaStateCooldown CaptchaProviderState = "cooldown"
	CaptchaStateDisabled CaptchaProviderState = "disabled"
)

// CaptchaProviderStatus is a sanitized runtime snapshot of one configured captcha provider.
type CaptchaProviderStatus struct {
	ID                  string               `json:"id"`
	Name                string               `json:"name"`
	Provider            string               `json:"provider"`
	Enabled             bool                 `json:"enabled"`
	Priority            int                  `json:"priority"`
	Weight              int                  `json:"weight"`
	Status              CaptchaProviderState `json:"status"`
	CooldownUntil       *time.Time           `json:"cooldown_until,omitempty"`
	CooldownRemainingS  int64                `json:"cooldown_remaining_seconds"`
	CooldownReason      string               `json:"cooldown_reason,omitempty"`
	ConsecutiveFailures int                  `json:"consecutive_failures"`
}

// CaptchaPoolStatus is a sanitized runtime snapshot of the captcha pool.
type CaptchaPoolStatus struct {
	Strategy  string                  `json:"strategy"`
	Providers []CaptchaProviderStatus `json:"providers"`
}

// CaptchaPoolEntry configures one provider slot in a CaptchaPool.
type CaptchaPoolEntry struct {
	ID       string
	Name     string
	Provider string
	Config   CaptchaConfig
	Solver   CaptchaSolver
	Weight   int
	Priority *int
	Enabled  *bool
}

// CaptchaPoolConfig configures a thread-safe multi-provider CaptchaPool.
type CaptchaPoolConfig struct {
	Strategy             string
	Entries              []CaptchaPoolEntry
	Vault                vault.Vault
	HTTPClient           *http.Client
	Clock                func() time.Time
	ShortCooldown        time.Duration
	LongCooldown         time.Duration
	SkipCooldownBlocking bool
}

type captchaPoolSlot struct {
	index    int
	id       string
	name     string
	provider string
	enabled  bool
	priority int
	weight   int
	apiKey   string
	vaultKey string
	vault    vault.Vault
	solver   CaptchaSolver

	currentWeight       int
	cooldownUntil       *time.Time
	cooldownReason      string
	consecutiveFailures int
}

// CaptchaPool wraps one or more CaptchaSolvers with balanced or failover routing,
// per-provider timed cooldowns, secret-redacted health tracking, and automatic recovery.
type CaptchaPool struct {
	strategy             string
	shortCooldown        time.Duration
	longCooldown         time.Duration
	skipCooldownBlocking bool
	clock                func() time.Time

	mu    sync.Mutex
	slots []*captchaPoolSlot
}

// NormalizeCaptchaStrategy validates and normalizes a captcha pool strategy.
func NormalizeCaptchaStrategy(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", CaptchaStrategyBalanced:
		return CaptchaStrategyBalanced, nil
	case CaptchaStrategyFailover:
		return CaptchaStrategyFailover, nil
	default:
		return "", captchaProviderErrorf("unsupported captcha strategy %q", redactSecrets(strings.TrimSpace(raw)))
	}
}

// NewCaptchaPool constructs a thread-safe CaptchaPool from one or more provider entries.
func NewCaptchaPool(cfg CaptchaPoolConfig) (*CaptchaPool, error) {
	strategy, err := NormalizeCaptchaStrategy(cfg.Strategy)
	if err != nil {
		return nil, err
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	shortCD := cfg.ShortCooldown
	if shortCD <= 0 {
		shortCD = DefaultCaptchaShortCooldown
	}
	longCD := cfg.LongCooldown
	if longCD <= 0 {
		longCD = DefaultCaptchaLongCooldown
	}

	seenIDs := make(map[string]int, len(cfg.Entries))
	slots := make([]*captchaPoolSlot, 0, len(cfg.Entries))
	for i, entry := range cfg.Entries {
		rawProv := entry.Provider
		if strings.TrimSpace(rawProv) == "" {
			rawProv = entry.Config.Provider
		}
		provider, err := NormalizeCaptchaProvider(rawProv)
		if err != nil {
			return nil, err
		}
		if entry.Weight < 0 {
			return nil, captchaProviderErrorf("captcha_pool[%d] weight must be >= 0", i)
		}
		if entry.Priority != nil && *entry.Priority < 0 {
			return nil, captchaProviderErrorf("captcha_pool[%d] priority must be >= 0", i)
		}

		enabled := true
		if entry.Enabled != nil {
			enabled = *entry.Enabled
		}
		priority := i
		if entry.Priority != nil {
			priority = *entry.Priority
		}
		weight := entry.Weight
		if weight <= 0 {
			weight = 1
		}

		baseID := strings.TrimSpace(entry.ID)
		if baseID == "" {
			baseID = provider
		}
		id := uniquePoolSlotID(baseID, seenIDs)
		name := strings.TrimSpace(entry.Name)
		if name == "" {
			name = id
		}

		capCfg := entry.Config
		capCfg.Provider = provider
		if capCfg.Vault == nil {
			capCfg.Vault = cfg.Vault
		}
		if capCfg.HTTPClient == nil && cfg.HTTPClient != nil {
			capCfg.HTTPClient = cfg.HTTPClient
		}

		solver := entry.Solver
		if solver == nil && enabled {
			built, err := NewCaptchaSolver(capCfg)
			if err != nil {
				return nil, err
			}
			solver = built
		}

		slots = append(slots, &captchaPoolSlot{
			index:    i,
			id:       id,
			name:     name,
			provider: provider,
			enabled:  enabled,
			priority: priority,
			weight:   weight,
			apiKey:   strings.TrimSpace(capCfg.APIKey),
			vaultKey: strings.TrimSpace(capCfg.VaultKey),
			vault:    capCfg.Vault,
			solver:   solver,
		})
	}

	return &CaptchaPool{
		strategy:             strategy,
		shortCooldown:        shortCD,
		longCooldown:         longCD,
		skipCooldownBlocking: cfg.SkipCooldownBlocking,
		clock:                clock,
		slots:                slots,
	}, nil
}

func uniquePoolSlotID(base string, seen map[string]int) string {
	count := seen[base]
	seen[base] = count + 1
	if count == 0 {
		return base
	}
	return fmt.Sprintf("%s#%d", base, count+1)
}

// Strategy returns the normalized routing strategy ("balanced" or "failover").
func (p *CaptchaPool) Strategy() string {
	if p == nil || p.strategy == "" {
		return CaptchaStrategyBalanced
	}
	return p.strategy
}

// ValidateConfigured succeeds when at least one enabled provider entry is configured.
// Misconfigured entries are ignored as long as another enabled entry is usable.
func (p *CaptchaPool) ValidateConfigured() error {
	if p == nil {
		return captchaProviderErrorf("captcha solver is not configured")
	}
	p.mu.Lock()
	enabledSlots := make([]*captchaPoolSlot, 0, len(p.slots))
	for _, s := range p.slots {
		if s.enabled {
			enabledSlots = append(enabledSlots, s)
		}
	}
	p.mu.Unlock()

	if len(enabledSlots) == 0 {
		return captchaProviderErrorf("no enabled captcha providers configured")
	}
	var lastErr error
	for _, s := range enabledSlots {
		if s.solver == nil {
			lastErr = captchaProviderErrorf("%s: captcha solver is not configured", s.id)
			continue
		}
		if v, ok := s.solver.(CaptchaConfigValidator); ok {
			if err := v.ValidateConfigured(); err != nil {
				lastErr = err
				continue
			}
		}
		return nil
	}
	if lastErr != nil {
		return wrapCaptchaProviderError(lastErr)
	}
	return captchaProviderErrorf("no usable captcha providers configured")
}

// Solve solves a reCAPTCHA challenge using the configured strategy and performs
// transparent failover across healthy providers within the same call.
func (p *CaptchaPool) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	if p == nil {
		return CaptchaSolution{}, captchaProviderErrorf("captcha solver is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return CaptchaSolution{}, captchaProviderCtxError("pool", "solve", ctxErr)
	}

	candidates := p.selectCandidates(req.AvoidProviderID)
	if len(candidates) == 0 {
		return CaptchaSolution{}, captchaProviderErrorf("all captcha providers are unavailable or in cooldown")
	}

	var failures []string
	var sawDeadline bool
	for _, slot := range candidates {
		if ctxErr := ctx.Err(); ctxErr != nil {
			if errors.Is(ctxErr, context.Canceled) {
				return CaptchaSolution{}, ctxErr
			}
			return CaptchaSolution{}, captchaProviderCtxError("pool", "solve", ctxErr)
		}
		if slot.solver == nil {
			p.recordFailure(slot, captchaProviderErrorf("%s: solver is nil", slot.id), false)
			failures = append(failures, slot.id+": solver is nil")
			continue
		}

		sol, err := slot.solver.Solve(ctx, req)
		if err == nil {
			p.recordSuccess(slot)
			sol.ProviderID = slot.id
			return sol, nil
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return CaptchaSolution{}, ctx.Err()
		}
		if errors.Is(err, context.DeadlineExceeded) {
			sawDeadline = true
		}

		reason := p.recordFailure(slot, err, errors.Is(ctx.Err(), context.DeadlineExceeded))
		failures = append(failures, slot.id+": "+reason)
	}

	detail := "all captcha providers failed"
	if len(failures) > 0 {
		detail += ": " + strings.Join(failures, "; ")
	}
	if sawDeadline {
		return CaptchaSolution{}, &captchaProviderError{
			msg:    ErrCaptchaFailed.Error() + ": " + vault.Redact(detail),
			causes: []error{ErrCaptchaFailed, ErrCaptchaProviderFailed, context.DeadlineExceeded},
		}
	}
	return CaptchaSolution{}, captchaProviderErrorf("%s", vault.Redact(detail))
}

func (p *CaptchaPool) selectCandidates(avoidID string) []*captchaPoolSlot {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.clock().UTC()
	healthy := make([]*captchaPoolSlot, 0, len(p.slots))
	for _, s := range p.slots {
		if !s.enabled {
			continue
		}
		if s.cooldownUntil != nil {
			if !now.Before(*s.cooldownUntil) {
				s.cooldownUntil = nil
				s.cooldownReason = ""
			} else if !p.skipCooldownBlocking {
				continue
			}
		}
		healthy = append(healthy, s)
	}
	if len(healthy) == 0 {
		return nil
	}

	ordered := make([]*captchaPoolSlot, len(healthy))
	copy(ordered, healthy)

	if p.strategy == CaptchaStrategyFailover {
		slices.SortFunc(ordered, func(a, b *captchaPoolSlot) int {
			if a.priority != b.priority {
				return a.priority - b.priority
			}
			return a.index - b.index
		})
	} else {
		// Smooth weighted round-robin: advance weights, pick highest, subtract total weight.
		totalWeight := 0
		bestIdx := 0
		for i, s := range ordered {
			s.currentWeight += s.weight
			totalWeight += s.weight
			best := ordered[bestIdx]
			if s.currentWeight > best.currentWeight ||
				(s.currentWeight == best.currentWeight && (s.priority < best.priority || (s.priority == best.priority && s.index < best.index))) {
				bestIdx = i
			}
		}
		ordered[bestIdx].currentWeight -= totalWeight
		best := ordered[bestIdx]
		rest := make([]*captchaPoolSlot, 0, len(ordered)-1)
		for i, s := range ordered {
			if i != bestIdx {
				rest = append(rest, s)
			}
		}
		slices.SortFunc(rest, func(a, b *captchaPoolSlot) int {
			if a.currentWeight != b.currentWeight {
				return b.currentWeight - a.currentWeight
			}
			if a.priority != b.priority {
				return a.priority - b.priority
			}
			return a.index - b.index
		})
		ordered[0] = best
		copy(ordered[1:], rest)
	}

	avoidID = strings.TrimSpace(avoidID)
	if avoidID != "" && len(ordered) >= 2 {
		preferred := make([]*captchaPoolSlot, 0, len(ordered))
		avoided := make([]*captchaPoolSlot, 0, 1)
		for _, s := range ordered {
			if s.id == avoidID {
				avoided = append(avoided, s)
			} else {
				preferred = append(preferred, s)
			}
		}
		if len(preferred) > 0 && len(avoided) > 0 {
			ordered = append(preferred, avoided...)
		}
	}

	return ordered
}

func (p *CaptchaPool) recordSuccess(slot *captchaPoolSlot) {
	p.mu.Lock()
	defer p.mu.Unlock()
	slot.cooldownUntil = nil
	slot.cooldownReason = ""
	slot.consecutiveFailures = 0
}

func (p *CaptchaPool) recordFailure(slot *captchaPoolSlot, err error, ctxDeadline bool) string {
	secrets := collectSlotSecrets(slot)
	rawMsg := ""
	if err != nil {
		rawMsg = err.Error()
	}
	cleanReason := truncateUTF8(strings.TrimSpace(redactSecrets(rawMsg, secrets...)), maxCooldownReasonBytes)
	if cleanReason == "" {
		cleanReason = "captcha provider error"
	}

	duration := classifyCaptchaCooldown(err, ctxDeadline, p.shortCooldown, p.longCooldown)
	now := p.clock().UTC()
	until := now.Add(duration)

	p.mu.Lock()
	defer p.mu.Unlock()
	slot.consecutiveFailures++
	slot.cooldownUntil = &until
	slot.cooldownReason = cleanReason
	return cleanReason
}

func collectSlotSecrets(slot *captchaPoolSlot) []string {
	var secrets []string
	if slot.apiKey != "" {
		secrets = append(secrets, slot.apiKey)
	}
	if slot.vaultKey != "" && slot.vault != nil {
		if secret, err := slot.vault.Get(slot.vaultKey); err == nil {
			if val := strings.TrimSpace(secret.Expose()); val != "" {
				secrets = append(secrets, val)
			}
		}
	}
	return secrets
}

func classifyCaptchaCooldown(err error, ctxDeadline bool, shortCD, longCD time.Duration) time.Duration {
	if ctxDeadline || errors.Is(err, context.DeadlineExceeded) {
		return shortCD
	}
	if err == nil {
		return shortCD
	}
	upper := strings.ToUpper(err.Error())
	longSignals := []string{
		"ERROR_ZERO_BALANCE",
		"ZERO_BALANCE",
		"INSUFFICIENT_BALANCE",
		"INSUFFICIENT_FUNDS",
		"NO_BALANCE",
		"BALANCE_NOT_ENOUGH",
		"NOT_ENOUGH_BALANCE",
		"LOW_BALANCE",
		"ERROR_KEY_DOES_NOT_EXIST",
		"ERROR_WRONG_USER_KEY",
		"ERROR_BAD_KEY",
		"ERROR_INVALID_KEY",
		"INVALID_KEY",
		"INVALID_API_KEY",
		"WRONG_KEY",
		"WRONG_USER_KEY",
		"API_KEY_INVALID",
		"UNAUTHORIZED",
		"HTTP 401",
		"HTTP 403",
		"API_KEY IS NOT CONFIGURED",
		"CAPTCHA KEY IN VAULT IS EMPTY",
		"LOAD CAPTCHA KEY FROM VAULT",
		"VAULT IS REQUIRED",
	}
	for _, sig := range longSignals {
		if strings.Contains(upper, sig) {
			return longCD
		}
	}
	return shortCD
}

// Status returns a real-time, strictly redacted snapshot of all configured captcha providers.
func (p *CaptchaPool) Status() CaptchaPoolStatus {
	if p == nil {
		return CaptchaPoolStatus{
			Strategy:  CaptchaStrategyBalanced,
			Providers: []CaptchaProviderStatus{},
		}
	}
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.clock().UTC()
	out := make([]CaptchaProviderStatus, len(p.slots))
	for i, s := range p.slots {
		if s.cooldownUntil != nil && !now.Before(*s.cooldownUntil) {
			s.cooldownUntil = nil
			s.cooldownReason = ""
		}

		state := CaptchaStateActive
		var untilCopy *time.Time
		var remaining int64
		reason := ""

		switch {
		case !s.enabled:
			state = CaptchaStateDisabled
		case s.cooldownUntil != nil:
			state = CaptchaStateCooldown
			t := s.cooldownUntil.UTC()
			untilCopy = &t
			diff := t.Sub(now)
			if diff > 0 {
				remaining = int64((diff + time.Second - 1) / time.Second)
			}
			reason = vault.Redact(s.cooldownReason)
		}

		out[i] = CaptchaProviderStatus{
			ID:                  s.id,
			Name:                s.name,
			Provider:            s.provider,
			Enabled:             s.enabled,
			Priority:            s.priority,
			Weight:              s.weight,
			Status:              state,
			CooldownUntil:       untilCopy,
			CooldownRemainingS:  remaining,
			CooldownReason:      reason,
			ConsecutiveFailures: s.consecutiveFailures,
		}
	}
	return CaptchaPoolStatus{
		Strategy:  p.strategy,
		Providers: out,
	}
}

// collectSecrets returns configured API keys and vault-resolved secrets across all pool slots
// so Adapter-level error/quota redaction covers every captcha credential in the pool.
func (p *CaptchaPool) collectSecrets() []string {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	slots := make([]*captchaPoolSlot, len(p.slots))
	copy(slots, p.slots)
	p.mu.Unlock()
	var out []string
	for _, s := range slots {
		out = append(out, collectSlotSecrets(s)...)
	}
	return out
}
