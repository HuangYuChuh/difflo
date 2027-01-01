package kling

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const ProviderName = "kling"

type AccountConfig struct {
	Region              Region
	PreferWatermarkFree *bool
}

type Config struct {
	Accounts           map[string]AccountConfig
	Vault              vault.Vault
	Assets             staging.AssetStore
	JournalPath        string
	BypassProxy        *bool
	ExtraMediaDomains  []string
	CapabilityCacheTTL time.Duration
	Clock              func() time.Time
	Transport          http.RoundTripper
	UploadTransport    http.RoundTripper
}

type accountClient struct {
	*Client
	watermarkFree bool
}

type Provider struct {
	mu                sync.RWMutex
	accounts          map[string]accountClient
	vault             vault.Vault
	assets            staging.AssetStore
	journal           *SubmitJournal
	bypassProxy       *bool
	extraMediaDomains []string
	cache             *capabilityCache
	transport         http.RoundTripper
	uploadTransport   http.RoundTripper
	loginClientFn     func(account string, region Region, allowGeneration bool) (*Client, error)
}

var _ adapter.ProviderAdapter = (*Provider)(nil)

func NewProvider(ctx context.Context, cfg Config) (*Provider, error) {
	p := &Provider{
		accounts:          make(map[string]accountClient),
		vault:             cfg.Vault,
		assets:            cfg.Assets,
		bypassProxy:       cfg.BypassProxy,
		extraMediaDomains: NormalizeMediaDomains(cfg.ExtraMediaDomains),
		cache:             newCapabilityCache(cfg.CapabilityCacheTTL, cfg.Clock),
		transport:         cfg.Transport,
		uploadTransport:   cfg.UploadTransport,
	}
	for account, a := range cfg.Accounts {
		if err := p.UpsertAccount(account, a); err != nil {
			return nil, err
		}
	}
	journal, err := OpenSubmitJournal(ctx, cfg.JournalPath)
	if err != nil {
		return nil, err
	}
	p.journal = journal
	return p, nil
}

func (p *Provider) newAccountClient(account string, a AccountConfig) (accountClient, error) {
	if err := a.Region.ValidateAccount(account); err != nil {
		return accountClient{}, err
	}
	scopes := ReadScopes
	if a.Region.GenerationReady() {
		scopes = GenerationScopes
	}
	client, err := newClientWithBaseTransport(a.Region, p.vault, p.bypassProxy, scopes, p.transport)
	if err != nil {
		return accountClient{}, err
	}
	if p.uploadTransport != nil {
		cp := *client.uploadHTTP
		cp.Transport = p.uploadTransport
		client.uploadHTTP = &cp
	}
	client.SetExtraMediaDomains(p.extraMediaDomains)
	client.SetCapabilityCache(p.cache)
	client.binding, err = client.accountBinding(account)
	if err != nil {
		return accountClient{}, err
	}
	return accountClient{
		Client:        client,
		watermarkFree: a.PreferWatermarkFree == nil || *a.PreferWatermarkFree,
	}, nil
}

// UpsertAccount adds or replaces a Kling account client at runtime without restarting.
// Re-configuring the same account preserves its rate limiter when region and binding match.
func (p *Provider) UpsertAccount(account string, a AccountConfig) error {
	next, err := p.newAccountClient(account, a)
	if err != nil {
		return err
	}
	p.mu.Lock()
	prev, had := p.accounts[account]
	if had && prev.region == next.region && prev.binding == next.binding {
		next.Client = &Client{
			scopes:            prev.scopes,
			region:            prev.region,
			origin:            prev.origin,
			prefix:            prev.prefix,
			binding:           next.binding,
			extraMediaDomains: p.extraMediaDomains,
			cache:             p.cache,
			store:             prev.store,
			auth:              prev.auth,
			mcp:               prev.mcp,
			legacy:            prev.legacy,
			uploadHTTP:        prev.uploadHTTP,
		}
	} else if had {
		p.cache.invalidateAccount(account)
	}
	p.accounts[account] = next
	p.mu.Unlock()
	return nil
}

// RemoveAccount removes a Kling account from the live provider and clears its capability cache.
func (p *Provider) RemoveAccount(account string) {
	p.mu.Lock()
	delete(p.accounts, account)
	p.cache.invalidateAccount(account)
	p.mu.Unlock()
}

// RefreshAccountBinding reloads the account's OAuth binding from the vault and invalidates its cache
// when the binding changes.
func (p *Provider) RefreshAccountBinding(account string) (string, error) {
	p.mu.RLock()
	c, ok := p.accounts[account]
	p.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	binding, err := c.accountBinding(account)
	if err != nil {
		return "", err
	}
	p.mu.Lock()
	cur, exists := p.accounts[account]
	if !exists {
		p.mu.Unlock()
		return "", fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	changed := cur.binding != binding
	updated := *cur.Client
	updated.binding = binding
	cur.Client = &updated
	p.accounts[account] = cur
	region := cur.region
	if changed {
		p.cache.invalidateAccount(account)
	}
	p.mu.Unlock()
	if binding == "" {
		return string(region) + ":unbound:" + account, nil
	}
	return string(region) + ":" + binding, nil
}

func (p *Provider) refreshBindingIfUnbound(account string, region Region, candidateBinding string) (string, error) {
	if candidateBinding == "" {
		return "", nil
	}
	p.mu.RLock()
	c, ok := p.accounts[account]
	p.mu.RUnlock()
	if !ok {
		return "", fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	bound, err := c.store.Get(BindingPrefix + string(region) + "/" + account)
	if err != nil && !errors.Is(err, vault.ErrSecretNotFound) {
		return "", err
	}
	if !bound.IsEmpty() && bound.Expose() != candidateBinding {
		return "", ErrJournalAffinity
	}
	p.mu.Lock()
	cur, exists := p.accounts[account]
	if !exists {
		p.mu.Unlock()
		return "", fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	if cur.region != region {
		p.mu.Unlock()
		return "", ErrJournalAffinity
	}
	if cur.binding != "" && cur.binding != candidateBinding {
		p.mu.Unlock()
		return "", ErrJournalAffinity
	}
	changed := cur.binding != candidateBinding
	updated := *cur.Client
	updated.binding = candidateBinding
	cur.Client = &updated
	p.accounts[account] = cur
	if changed {
		p.cache.invalidateAccount(account)
	}
	p.mu.Unlock()
	return candidateBinding, nil
}

// InvalidateCache clears cached who_am_i and tools/list entries for account (or all accounts when empty).
func (p *Provider) InvalidateCache(account string) {
	p.cache.invalidateAccount(account)
}

// SetClock replaces the capability cache clock for deterministic testing.
func (p *Provider) SetClock(now func() time.Time) {
	p.cache.setClock(now)
}

// SetCapabilityCacheTTL overrides the capability cache TTL.
func (p *Provider) SetCapabilityCacheTTL(ttl time.Duration) {
	p.cache.setTTL(ttl)
}

// AccountRegion returns the configured region for account, if present.
func (p *Provider) AccountRegion(account string) (Region, bool) {
	p.mu.RLock()
	c, ok := p.accounts[account]
	p.mu.RUnlock()
	if !ok {
		return "", false
	}
	return c.region, true
}

// AccountIDs returns a sorted snapshot of configured Kling account identifiers.
func (p *Provider) AccountIDs() []string {
	p.mu.RLock()
	ids := make([]string, 0, len(p.accounts))
	for id := range p.accounts {
		ids = append(ids, id)
	}
	p.mu.RUnlock()
	slices.Sort(ids)
	return ids
}

func (p *Provider) Name() string                { return ProviderName }
func (p *Provider) Channel() domain.ChannelKind { return domain.ChannelOfficialMCP }
func (p *Provider) Close() error                { return p.journal.Close() }

// Kling requires at least 15s between video submission and subsequent polls.
func (*Provider) MinPollInterval(kind domain.MediaKind) time.Duration {
	return minPollInterval(kind)
}

func minPollInterval(kind domain.MediaKind) time.Duration {
	if kind == domain.MediaVideo {
		return 15 * time.Second
	}
	return 5 * time.Second
}

// BindingID merges aliases representing the same user identity within a region.
// Unauthenticated accounts retain an isolated unbound key.
func (p *Provider) BindingID(account string) string {
	p.mu.RLock()
	c := p.accounts[account]
	p.mu.RUnlock()
	if c.Client == nil || c.binding == "" {
		return string(c.region) + ":unbound:" + account
	}
	return string(c.region) + ":" + c.binding
}

func (p *Provider) Capabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:    []domain.MediaKind{domain.MediaImage, domain.MediaVideo, domain.MediaAudio},
		MaxReferences: 15,
	}
}

func (p *Provider) account(id string) (accountClient, error) {
	p.mu.RLock()
	c, ok := p.accounts[id]
	p.mu.RUnlock()
	if !ok {
		return accountClient{}, fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	return c, nil
}

func (p *Provider) Quota(ctx context.Context, account string) (adapter.QuotaSnapshot, error) {
	c, err := p.account(account)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	b, err := c.accessFor(ctx, account, "account.credit.read")
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	balance, err := c.balance(ctx, account, b)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	return adapter.QuotaSnapshot{
		AccountID: account,
		Buckets: []domain.CreditBucket{{
			Kind: domain.BucketMonthlySub, Remaining: balance, KnownExact: true,
		}},
	}, nil
}

func (c accountClient) balance(ctx context.Context, account string, b authorization) (float64, error) {
	raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "query_membership_and_credits", nil)
	if err != nil {
		var h *mcpclient.HTTPError
		if errors.As(err, &h) && h.StatusCode == http.StatusForbidden {
			return 0, adapter.ErrQuotaUnsupported
		}
		return 0, err
	}
	var credit credits
	if err := json.Unmarshal(raw, &credit); err != nil || credit.Remaining == nil || *credit.Remaining < 0 ||
		credit.ID <= 0 || strconv.FormatInt(credit.ID, 10) != b.Subject.Expose() {
		return 0, errors.New("kling: invalid credit balance or changed account")
	}
	return *credit.Remaining, nil
}

// InspectAccount returns the non-secret status summary (region, auth state, membership, credits)
// for account without exposing upstream user IDs or tokens.
func (p *Provider) InspectAccount(ctx context.Context, account string) (Report, error) {
	c, err := p.account(account)
	if err != nil {
		return Report{}, err
	}
	return c.Check(ctx, account)
}

// SetLoginClientFactory overrides the client constructor used by NewLoginClient (intended for offline tests).
func (p *Provider) SetLoginClientFactory(fn func(account string, region Region, allowGeneration bool) (*Client, error)) {
	p.mu.Lock()
	p.loginClientFn = fn
	p.mu.Unlock()
}

// NewLoginClient creates a regional Kling OAuth client for interactive web or CLI login.
func (p *Provider) NewLoginClient(account string, allowGeneration bool) (*Client, error) {
	p.mu.RLock()
	c, ok := p.accounts[account]
	fn := p.loginClientFn
	p.mu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: kling account not configured", adapter.ErrCandidateIneligible)
	}
	if fn != nil {
		return fn(account, c.region, allowGeneration)
	}
	var (
		client *Client
		err    error
	)
	if allowGeneration {
		client, err = NewGenerationClient(c.region, p.vault, p.bypassProxy)
	} else {
		client, err = New(c.region, p.vault, p.bypassProxy)
	}
	if err != nil {
		return nil, err
	}
	client.SetExtraMediaDomains(p.extraMediaDomains)
	client.SetCapabilityCache(p.cache)
	return client, nil
}

// AccountScope returns "generation", "read_only", or "unbound" without calling upstream.
func (p *Provider) AccountScope(account string) string {
	p.mu.RLock()
	c, ok := p.accounts[account]
	p.mu.RUnlock()
	if !ok {
		return "unbound"
	}
	bundle, err := c.auth.LoadTokenBundle(account)
	if err != nil {
		return "unbound"
	}
	if c.canGenerate(bundle) {
		return "generation"
	}
	return "read_only"
}

// CanGenerate reports whether account currently holds a valid generation-scoped grant.
func (p *Provider) CanGenerate(account string) bool {
	return p.AccountScope(account) == "generation"
}

// AccountCapabilities returns the inspected Report, full ModelCatalog, and draft finalization support.
func (p *Provider) AccountCapabilities(ctx context.Context, account string) (Report, ModelCatalog, bool, error) {
	c, err := p.account(account)
	if err != nil {
		return Report{}, nil, false, err
	}
	b, err := c.accessFor(ctx, account, ReadScopes)
	if err != nil {
		return Report{}, nil, false, err
	}
	whoKey := whoAmICacheKey{
		account:    account,
		binding:    c.binding,
		region:     c.region,
		resource:   b.Resource,
		toolFilter: makeToolFilterKey(nil),
	}
	id, hit := p.cache.getWhoAmI(whoKey)
	if !hit {
		raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "who_am_i", map[string]any{})
		if err != nil {
			return Report{}, nil, false, err
		}
		if err := json.Unmarshal(raw, &id); err != nil || id.User.ID <= 0 || id.Models == nil {
			return Report{}, nil, false, errors.New("kling: invalid who_am_i response")
		}
		p.cache.setWhoAmI(whoKey, id)
	}
	if b.Subject.Expose() != strconv.FormatInt(id.User.ID, 10) {
		p.cache.invalidateAccount(account)
		return Report{}, nil, false, errors.New("kling: signed-in account changed")
	}
	toolsKey := capabilityCacheKey{
		account:  account,
		binding:  c.binding,
		region:   c.region,
		resource: b.Resource,
	}
	tools, toolsHit := p.cache.getToolsList(toolsKey)
	if !toolsHit {
		var err error
		tools, err = b.remote.ListTools(ctx, account, b.AccessToken)
		if err != nil {
			return Report{}, nil, false, err
		}
		p.cache.setToolsList(toolsKey, tools)
	}
	report := Report{
		Resource:        b.remote.Endpoint(),
		CanGenerate:     c.canGenerate(b.TokenBundle),
		Region:          c.region,
		Account:         account,
		GenerationTools: id.Models.generationTools(tools),
	}
	report.AvailableModels, report.ModelCount = id.catalog()
	return report, id.Models, id.Models.supportsFinal(), nil
}

// CheckDraftFinalizable checks whether a completed Kling 4.5 Preview draft job is eligible for paid finalization.
func (p *Provider) CheckDraftFinalizable(ctx context.Context, account, traceID string) (bool, error) {
	if traceID == "" {
		return false, nil
	}
	c, err := p.account(account)
	if err != nil {
		return false, err
	}
	b, err := c.accessFor(ctx, account, ReadScopes)
	if err != nil {
		return false, err
	}
	row := p.journal.db.QueryRowContext(ctx, journalSelect+" WHERE j.trace_id=?", traceID)
	record, err := readRecord(row, c.region, account)
	if err != nil {
		return false, err
	}
	if record.BindingID != c.binding || c.binding == "" || record.Model != PreviewModel ||
		(record.ToolName != "text_to_video" && record.ToolName != "image_to_video") {
		return false, nil
	}
	args, err := record.QueryArgs()
	if err != nil {
		return false, err
	}
	resp, err := b.queryTask(ctx, account, args)
	if err != nil {
		return false, err
	}
	_, err = resp.currentDraft()
	return err == nil, nil
}
