package app

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type klingConsoleGatewayAdapter struct {
	catalog  *klingCatalogService
	oauth    *klingOAuthManager
	updateMu sync.Mutex

	mu        sync.RWMutex
	summaries map[string]*gateway.KlingModelsSummary
}

func newKlingConsoleGatewayAdapter(catalog *klingCatalogService) *klingConsoleGatewayAdapter {
	if catalog == nil {
		return nil
	}
	adapter := &klingConsoleGatewayAdapter{
		catalog:   catalog,
		oauth:     newKlingOAuthManager(catalog),
		summaries: make(map[string]*gateway.KlingModelsSummary),
	}
	adapter.oauth.refreshFn = adapter.RefreshKlingAccount
	return adapter
}

func (a *klingConsoleGatewayAdapter) Close() error {
	if a == nil || a.oauth == nil {
		return nil
	}
	return a.oauth.Close()
}

func (a *klingConsoleGatewayAdapter) setSummary(accountID string, sum *gateway.KlingModelsSummary) {
	if sum == nil {
		return
	}
	a.mu.Lock()
	a.summaries[accountID] = sum
	a.mu.Unlock()
}

func (a *klingConsoleGatewayAdapter) getSummary(accountID string) *gateway.KlingModelsSummary {
	a.mu.RLock()
	sum := a.summaries[accountID]
	a.mu.RUnlock()
	if sum == nil {
		return nil
	}
	cp := *sum
	cp.GenerationTools = slices.Clone(sum.GenerationTools)
	return &cp
}

func toGatewayKlingAccount(acc KlingConsoleAccount, provider *kling.Provider) gateway.KlingConsoleAccount {
	scope := "unbound"
	canGen := false
	if provider != nil {
		scope = provider.AccountScope(acc.ID)
		canGen = scope == "generation"
	}
	return gateway.KlingConsoleAccount{
		ID:                  acc.ID,
		Alias:               acc.Alias,
		Region:              acc.Region,
		Enabled:             acc.Enabled,
		DisabledReason:      acc.DisabledReason,
		AuthStatus:          acc.AuthStatus,
		AuthScope:           scope,
		CanGenerate:         canGen,
		BindingID:           acc.BindingID,
		PreferWatermarkFree: acc.PreferWatermarkFree,
		Priority:            acc.Priority,
		MaxConcurrency:      acc.MaxConcurrency,
		ImageConcurrency:    acc.ImageConcurrency,
		VideoConcurrency:    acc.VideoConcurrency,
		AvailableCredits:    acc.AvailableCredits,
		MembershipType:      acc.MembershipType,
		ActiveSlots:         acc.ActiveSlots,
		HasPendingJobs:      acc.HasPendingJobs,
		Source:              acc.Source,
		QueryOnly:           acc.QueryOnly,
	}
}

func mapKlingCatalogError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, ErrKlingAccountNotFound):
		return gateway.ErrKlingAccountNotFound
	case errors.Is(err, ErrKlingAccountBusy):
		return gateway.ErrKlingAccountBusy
	case errors.Is(err, ErrKlingProviderDisabled):
		return gateway.ErrServiceUnavailable
	default:
		return err
	}
}

func (a *klingConsoleGatewayAdapter) ListKlingAccounts(ctx context.Context) ([]gateway.KlingConsoleAccount, error) {
	items, err := a.catalog.ListAccounts(ctx)
	if err != nil {
		return nil, mapKlingCatalogError(err)
	}
	out := make([]gateway.KlingConsoleAccount, len(items))
	for i, it := range items {
		v := toGatewayKlingAccount(it, a.catalog.provider)
		v.ModelsSummary = a.getSummary(it.ID)
		out[i] = v
	}
	return out, nil
}

func (a *klingConsoleGatewayAdapter) UpsertKlingAccount(ctx context.Context, in gateway.KlingAccountUpsertInput) (gateway.KlingConsoleAccount, error) {
	acc, err := a.catalog.UpsertAccount(ctx, KlingAccountInput{
		ID:                  in.ID,
		Alias:               in.Alias,
		Region:              in.Region,
		Enabled:             in.Enabled,
		PreferWatermarkFree: in.PreferWatermarkFree,
		Priority:            in.Priority,
		MaxConcurrency:      in.MaxConcurrency,
		ImageConcurrency:    in.ImageConcurrency,
		VideoConcurrency:    in.VideoConcurrency,
	})
	if err != nil {
		return gateway.KlingConsoleAccount{}, mapKlingCatalogError(err)
	}
	v := toGatewayKlingAccount(acc, a.catalog.provider)
	v.ModelsSummary = a.getSummary(acc.ID)
	return v, nil
}

func (a *klingConsoleGatewayAdapter) UpdateKlingAccount(ctx context.Context, id string, patch gateway.KlingAccountPatchInput) (gateway.KlingConsoleAccount, error) {
	a.updateMu.Lock()
	defer a.updateMu.Unlock()
	cleanID := strings.TrimSpace(id)
	a.catalog.mu.Lock()
	cur, ok := a.catalog.records[cleanID]
	a.catalog.mu.Unlock()
	if !ok {
		return gateway.KlingConsoleAccount{}, gateway.ErrKlingAccountNotFound
	}
	in := KlingAccountInput{
		ID:                  cleanID,
		Alias:               cur.Alias,
		Region:              cur.Region,
		Enabled:             &cur.Enabled,
		PreferWatermarkFree: cur.PreferWatermarkFree,
		Priority:            cur.Priority,
		MaxConcurrency:      cur.MaxConcurrency,
		ImageConcurrency:    cur.ImageConcurrency,
		VideoConcurrency:    cur.VideoConcurrency,
	}
	if patch.Alias != nil {
		in.Alias = strings.TrimSpace(*patch.Alias)
	}
	if patch.Region != nil {
		in.Region = strings.ToLower(strings.TrimSpace(*patch.Region))
	}
	if patch.Enabled != nil {
		in.Enabled = patch.Enabled
	}
	if patch.PreferWatermarkFree != nil {
		in.PreferWatermarkFree = patch.PreferWatermarkFree
	}
	if patch.Priority != nil {
		in.Priority = *patch.Priority
	}
	if patch.MaxConcurrency != nil {
		in.MaxConcurrency = *patch.MaxConcurrency
	}
	if patch.ImageConcurrency != nil {
		in.ImageConcurrency = *patch.ImageConcurrency
	}
	if patch.VideoConcurrency != nil {
		in.VideoConcurrency = *patch.VideoConcurrency
	}
	return a.UpsertKlingAccount(ctx, gateway.KlingAccountUpsertInput{
		ID:                  in.ID,
		Alias:               in.Alias,
		Region:              in.Region,
		Enabled:             in.Enabled,
		PreferWatermarkFree: in.PreferWatermarkFree,
		Priority:            in.Priority,
		MaxConcurrency:      in.MaxConcurrency,
		ImageConcurrency:    in.ImageConcurrency,
		VideoConcurrency:    in.VideoConcurrency,
	})
}

func (a *klingConsoleGatewayAdapter) SetKlingAccountEnabled(ctx context.Context, id string, enabled bool) (gateway.KlingConsoleAccount, error) {
	acc, err := a.catalog.SetAccountEnabled(ctx, id, enabled)
	if err != nil {
		return gateway.KlingConsoleAccount{}, mapKlingCatalogError(err)
	}
	v := toGatewayKlingAccount(acc, a.catalog.provider)
	v.ModelsSummary = a.getSummary(acc.ID)
	return v, nil
}

func (a *klingConsoleGatewayAdapter) DeleteKlingAccount(ctx context.Context, id string) error {
	a.updateMu.Lock()
	defer a.updateMu.Unlock()
	if err := a.catalog.DeleteAccount(ctx, id); err != nil {
		return mapKlingCatalogError(err)
	}
	if a.oauth != nil {
		_, _ = a.oauth.cancel(ctx, id)
	}
	a.mu.Lock()
	delete(a.summaries, strings.TrimSpace(id))
	a.mu.Unlock()
	return nil
}

func (a *klingConsoleGatewayAdapter) RefreshKlingAccount(ctx context.Context, id string) (gateway.KlingConsoleAccount, error) {
	acc, err := a.catalog.RefreshAccount(ctx, id)
	if err != nil {
		return gateway.KlingConsoleAccount{}, mapKlingCatalogError(err)
	}
	if a.catalog.provider != nil {
		if rep, _, supportsFinal, capErr := a.catalog.provider.AccountCapabilities(ctx, id); capErr == nil {
			a.setSummary(id, &gateway.KlingModelsSummary{
				ModelCount:           rep.ModelCount,
				GenerationToolsCount: len(rep.GenerationTools),
				GenerationTools:      slices.Clone(rep.GenerationTools),
				SupportsFinal:        supportsFinal,
			})
		}
	}
	v := toGatewayKlingAccount(acc, a.catalog.provider)
	v.ModelsSummary = a.getSummary(acc.ID)
	return v, nil
}

func (a *klingConsoleGatewayAdapter) StartKlingOAuth(ctx context.Context, id string, allowGeneration bool) (gateway.KlingOAuthStartResult, error) {
	return a.oauth.start(ctx, id, allowGeneration)
}

func (a *klingConsoleGatewayAdapter) GetKlingOAuthStatus(ctx context.Context, id string) (gateway.KlingOAuthStatusResult, error) {
	return a.oauth.status(ctx, id)
}

func (a *klingConsoleGatewayAdapter) SubmitKlingOAuthCallback(ctx context.Context, id string, callbackURL string) (gateway.KlingOAuthStatusResult, error) {
	return a.oauth.submitCallback(ctx, id, callbackURL)
}

func (a *klingConsoleGatewayAdapter) CancelKlingOAuth(ctx context.Context, id string) (gateway.KlingOAuthStatusResult, error) {
	return a.oauth.cancel(ctx, id)
}

var _ gateway.KlingConsoleService = (*klingConsoleGatewayAdapter)(nil)
