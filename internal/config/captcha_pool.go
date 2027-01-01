package config

import (
	"fmt"
	"strings"
)

const (
	CaptchaStrategyBalanced = "balanced"
	CaptchaStrategyFailover = "failover"
	DefaultCaptchaStrategy  = CaptchaStrategyBalanced
)

// NormalizeCaptchaStrategy maps supported captcha pool routing strategies to canonical names.
func NormalizeCaptchaStrategy(raw string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", CaptchaStrategyBalanced:
		return CaptchaStrategyBalanced, true
	case CaptchaStrategyFailover:
		return CaptchaStrategyFailover, true
	default:
		return "", false
	}
}

// EffectiveCaptchaStrategy returns the normalized captcha pool strategy for this provider.
func (p ProviderConfig) EffectiveCaptchaStrategy() string {
	if s, ok := NormalizeCaptchaStrategy(p.CaptchaStrategy); ok {
		return s
	}
	return DefaultCaptchaStrategy
}

// EffectiveCaptchaPool returns the configured captcha pool entries.
// When captcha_pool is non-empty it is returned as a clone; otherwise a legacy
// single captcha configuration is returned as a single-entry slice.
func (p ProviderConfig) EffectiveCaptchaPool() []CaptchaConfig {
	if len(p.CaptchaPool) > 0 {
		out := make([]CaptchaConfig, len(p.CaptchaPool))
		copy(out, p.CaptchaPool)
		return out
	}
	if p.Captcha != nil {
		return []CaptchaConfig{*p.Captcha}
	}
	return nil
}

func normalizeCaptchaConfig(c CaptchaConfig) CaptchaConfig {
	normalized := c
	if canonical, ok := NormalizeCaptchaProvider(normalized.Provider); ok {
		normalized.Provider = canonical
	} else {
		normalized.Provider = strings.ToLower(strings.TrimSpace(normalized.Provider))
	}
	normalized.APIKey = strings.TrimSpace(normalized.APIKey)
	normalized.VaultKey = strings.TrimSpace(normalized.VaultKey)
	normalized.BaseURL = strings.TrimRight(strings.TrimSpace(normalized.BaseURL), "/")
	normalized.TaskType = strings.TrimSpace(normalized.TaskType)
	normalized.Name = strings.TrimSpace(normalized.Name)
	return normalized
}

func validateCaptchaConfigEntry(providerName, label string, entry CaptchaConfig) error {
	if _, ok := NormalizeCaptchaProvider(entry.Provider); !ok {
		return fmt.Errorf("%w: provider %q has unsupported %s provider %q", ErrInvalidConfig, providerName, label, strings.ToLower(strings.TrimSpace(entry.Provider)))
	}
	if baseURL := strings.TrimSpace(entry.BaseURL); baseURL != "" {
		if err := validateCaptchaBaseURL(baseURL); err != nil {
			return fmt.Errorf("%w: provider %q has invalid %s base_url", ErrInvalidConfig, providerName, label)
		}
	}
	if entry.Weight < 0 {
		return fmt.Errorf("%w: provider %q %s weight must be >= 0", ErrInvalidConfig, providerName, label)
	}
	if entry.Priority != nil && *entry.Priority < 0 {
		return fmt.Errorf("%w: provider %q %s priority must be >= 0", ErrInvalidConfig, providerName, label)
	}
	return nil
}

func validateCaptchaPoolConfig(providerName string, prov ProviderConfig) error {
	if prov.CaptchaStrategy != "" {
		if _, ok := NormalizeCaptchaStrategy(prov.CaptchaStrategy); !ok {
			return fmt.Errorf("%w: provider %q has unsupported captcha_strategy %q", ErrInvalidConfig, providerName, strings.ToLower(strings.TrimSpace(prov.CaptchaStrategy)))
		}
	}
	if prov.Captcha != nil {
		if err := validateCaptchaConfigEntry(providerName, "captcha", *prov.Captcha); err != nil {
			return err
		}
	}
	for i, entry := range prov.CaptchaPool {
		label := fmt.Sprintf("captcha_pool[%d]", i)
		if err := validateCaptchaConfigEntry(providerName, label, entry); err != nil {
			return err
		}
	}
	return nil
}
