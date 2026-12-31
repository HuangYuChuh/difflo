package app

import (
	"context"
	"errors"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type flowAdapterSlot struct {
	adapter *flow.Adapter
	refs    int
	retired bool
	closed  bool
}

type dynamicFlowAdapter struct {
	mu       sync.Mutex
	closed   bool
	current  *flowAdapterSlot
	draining []*flowAdapterSlot
	tiers    map[string]domain.FlowTier
}

func newDynamicFlowAdapter(initial *flow.Adapter) *dynamicFlowAdapter {
	d := &dynamicFlowAdapter{
		tiers: make(map[string]domain.FlowTier),
	}
	if initial != nil {
		d.current = &flowAdapterSlot{adapter: initial}
	}
	return d
}

func (d *dynamicFlowAdapter) acquire() (*flow.Adapter, func()) {
	if d == nil {
		return nil, func() {}
	}
	d.mu.Lock()
	if d.closed || d.current == nil || d.current.adapter == nil {
		d.mu.Unlock()
		return nil, func() {}
	}
	slot := d.current
	slot.refs++
	d.mu.Unlock()
	return slot.adapter, func() { d.release(slot) }
}

func (d *dynamicFlowAdapter) release(slot *flowAdapterSlot) {
	if d == nil || slot == nil {
		return
	}
	var toClose *flow.Adapter
	d.mu.Lock()
	slot.refs--
	if slot.retired && slot.refs <= 0 && !slot.closed {
		slot.closed = true
		toClose = slot.adapter
		d.draining = slices.DeleteFunc(d.draining, func(s *flowAdapterSlot) bool { return s == slot })
	}
	d.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (d *dynamicFlowAdapter) swap(next *flow.Adapter) {
	if d == nil {
		if next != nil {
			_ = next.Close()
		}
		return
	}
	var toClose *flow.Adapter
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		if next != nil {
			_ = next.Close()
		}
		return
	}
	prev := d.current
	if next != nil {
		for id, tier := range d.tiers {
			if tier != domain.FlowTierUnknown && next.AccountTier(id) == domain.FlowTierUnknown {
				next.SeedAccountTier(id, tier)
			}
		}
		d.current = &flowAdapterSlot{adapter: next}
	} else {
		d.current = nil
	}
	if prev != nil {
		prev.retired = true
		if prev.refs <= 0 && !prev.closed {
			prev.closed = true
			toClose = prev.adapter
		} else if !prev.closed {
			d.draining = append(d.draining, prev)
		}
	}
	d.mu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
	}
}

func (d *dynamicFlowAdapter) AccountTier(accountID string) domain.FlowTier {
	if d == nil {
		return domain.FlowTierUnknown
	}
	cleanID := strings.TrimSpace(accountID)
	adp, release := d.acquire()
	defer release()
	if adp != nil {
		if tier := adp.AccountTier(cleanID); tier != domain.FlowTierUnknown {
			return tier
		}
	}
	d.mu.Lock()
	tier := d.tiers[cleanID]
	d.mu.Unlock()
	return tier.Canonical()
}

func (d *dynamicFlowAdapter) SeedAccountTier(accountID string, tier domain.FlowTier) {
	if d == nil {
		return
	}
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" {
		return
	}
	canonical := tier.Canonical()
	d.mu.Lock()
	if d.tiers == nil {
		d.tiers = make(map[string]domain.FlowTier)
	}
	if canonical == domain.FlowTierUnknown {
		delete(d.tiers, cleanID)
	} else {
		d.tiers[cleanID] = canonical
	}
	if !d.closed && d.current != nil && d.current.adapter != nil {
		d.current.adapter.SeedAccountTier(cleanID, canonical)
	}
	d.mu.Unlock()
}

func (d *dynamicFlowAdapter) AccountEmail(accountID string) string {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return ""
	}
	return adp.AccountEmail(accountID)
}

func (d *dynamicFlowAdapter) RedactText(text string) string {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return text
	}
	return adp.RedactText(text)
}

func (d *dynamicFlowAdapter) CheckAccountSession(ctx context.Context, accountID string) (flow.AccountSessionCheck, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return flow.AccountSessionCheck{AccountID: strings.TrimSpace(accountID)}, gateway.ErrServiceUnavailable
	}
	return adp.CheckAccountSession(ctx, accountID)
}

var (
	_ flowTierAccessor  = (*dynamicFlowAdapter)(nil)
	_ flowEmailAccessor = (*dynamicFlowAdapter)(nil)
	_ flowInspector     = (*dynamicFlowAdapter)(nil)
)

func (d *dynamicFlowAdapter) Name() string                { return flow.ProviderName }
func (d *dynamicFlowAdapter) Channel() domain.ChannelKind { return domain.ChannelWebSession }

func (d *dynamicFlowAdapter) Capabilities() domain.CapabilitySet {
	adp, release := d.acquire()
	defer release()
	if adp != nil {
		return adp.Capabilities()
	}
	return defaultFlowCapabilities()
}

func (d *dynamicFlowAdapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return adapter.PreparedPayload{}, gateway.ErrServiceUnavailable
	}
	return adp.Prepare(ctx, accountID, spec)
}

func (d *dynamicFlowAdapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return adapter.UpstreamReceipt{}, gateway.ErrServiceUnavailable
	}
	return adp.Submit(ctx, prepared)
}

func (d *dynamicFlowAdapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return adapter.UpstreamStatus{}, gateway.ErrServiceUnavailable
	}
	return adp.Poll(ctx, receipt)
}

func (d *dynamicFlowAdapter) Reconcile(ctx context.Context, accountID, idempotencyKey string) (adapter.UpstreamStatus, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return adapter.UpstreamStatus{}, gateway.ErrServiceUnavailable
	}
	return adp.Reconcile(ctx, accountID, idempotencyKey)
}

func (d *dynamicFlowAdapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	adp, release := d.acquire()
	defer release()
	if adp == nil {
		return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
	}
	snap, err := adp.Quota(ctx, accountID)
	if err == nil && snap.Tier.Canonical() != domain.FlowTierUnknown {
		d.SeedAccountTier(accountID, snap.Tier)
	}
	return snap, err
}

func (d *dynamicFlowAdapter) Close() error {
	if d == nil {
		return nil
	}
	var toClose []*flow.Adapter
	d.mu.Lock()
	d.closed = true
	if d.current != nil && !d.current.closed {
		d.current.retired = true
		d.current.closed = true
		if d.current.adapter != nil {
			toClose = append(toClose, d.current.adapter)
		}
	}
	d.current = nil
	for _, slot := range d.draining {
		if slot != nil && !slot.closed {
			slot.closed = true
			if slot.adapter != nil {
				toClose = append(toClose, slot.adapter)
			}
		}
	}
	d.draining = nil
	d.mu.Unlock()
	var errs []error
	for _, adp := range toClose {
		if err := adp.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func defaultFlowCapabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:     []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		Models:         flow.SupportedModels(),
		AspectRatios:   flow.CapabilitiesAspectRatios(),
		Resolutions:    flow.CapabilitiesResolutions(),
		MaxDurationSec: flow.MaxVideoDurationSec,
		MaxReferences:  flow.MaxVideoReferences,
		SupportsRelax:  false,
	}
}

func cloneFlowRecord(rec flowConsoleRecord) flowConsoleRecord {
	out := rec
	out.Credits = cloneFloatPtr(rec.Credits)
	return out
}

func cloneFloatPtr(p *float64) *float64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func collectAppFlowSecrets(rawCookies, proxyURL, endpoint string) []string {
	var secrets []string
	add := func(v string) {
		trimmed := strings.TrimSpace(v)
		if len(trimmed) >= minAppSecretScrubLen {
			secrets = append(secrets, trimmed)
		}
	}
	add(rawCookies)
	if parsed, err := flow.ParseCookies(rawCookies); err == nil {
		for _, c := range parsed {
			add(c.Value)
		}
	}
	for _, rawURL := range []string{proxyURL, endpoint} {
		trimmed := strings.TrimSpace(rawURL)
		if trimmed == "" {
			continue
		}
		if u, err := url.Parse(trimmed); err == nil && u.User != nil {
			if pass, ok := u.User.Password(); ok && pass != "" {
				secrets = append(secrets, pass)
			}
			if ui := u.User.String(); ui != "" {
				secrets = append(secrets, ui)
			}
		}
	}
	return secrets
}

func scrubAppSecrets(msg string, secrets ...string) string {
	out := msg
	for _, s := range secrets {
		if s == "" || strings.EqualFold(s, vault.RedactedPlaceholder) {
			continue
		}
		out = strings.ReplaceAll(out, s, vault.RedactedPlaceholder)
		if esc := url.QueryEscape(s); esc != "" && esc != s {
			out = strings.ReplaceAll(out, esc, vault.RedactedPlaceholder)
		}
		if pathEsc := url.PathEscape(s); pathEsc != "" && pathEsc != s {
			out = strings.ReplaceAll(out, pathEsc, vault.RedactedPlaceholder)
		}
	}
	return gateway.SanitizeMessage(out)
}

func firstNonEmptyStr(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
