package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	klingCatalogFileName = "kling_accounts.enc"
	klingCatalogVaultKey = "kling/console/catalog_v1"
)

var (
	// ErrKlingAccountBusy is returned when attempting to delete or switch region/identity
	// on a Kling account that currently owns in-flight jobs.
	ErrKlingAccountBusy = errors.New("kling catalog: account has active in-flight jobs")
	// ErrKlingAccountNotFound is returned when a requested Kling account does not exist in the catalog.
	ErrKlingAccountNotFound = errors.New("kling catalog: account not found")
	// ErrKlingProviderDisabled is returned when dynamic operations are attempted while Kling is disabled.
	ErrKlingProviderDisabled = errors.New("kling catalog: kling provider is not enabled")
)

// KlingConsoleAccount describes a Kling account for Stage 3 console HTTP handlers.
// It never exposes tokens, refresh tokens, or upstream numeric user IDs.
type KlingConsoleAccount struct {
	ID                  string   `json:"id"`
	Alias               string   `json:"alias,omitempty"`
	Region              string   `json:"region"`
	Enabled             bool     `json:"enabled"`
	DisabledReason      string   `json:"disabled_reason,omitempty"`
	AuthStatus          string   `json:"auth_status"`
	BindingID           string   `json:"binding_id,omitempty"`
	PreferWatermarkFree bool     `json:"prefer_watermark_free"`
	Priority            int      `json:"priority,omitempty"`
	MaxConcurrency      int      `json:"max_concurrency,omitempty"`
	ImageConcurrency    int      `json:"image_concurrency,omitempty"`
	VideoConcurrency    int      `json:"video_concurrency,omitempty"`
	AvailableCredits    *float64 `json:"available_credits,omitempty"`
	MembershipType      string   `json:"membership_type,omitempty"`
	ActiveSlots         int      `json:"active_slots"`
	HasPendingJobs      bool     `json:"has_pending_jobs"`
	Source              string   `json:"source"`
	QueryOnly           bool     `json:"query_only"`
}

// KlingAccountInput defines the parameters for creating or updating a dynamic Kling account.
type KlingAccountInput struct {
	ID                  string                `json:"id"`
	Alias               string                `json:"alias,omitempty"`
	Region              string                `json:"region"`
	Enabled             *bool                 `json:"enabled,omitempty"`
	PreferWatermarkFree *bool                 `json:"prefer_watermark_free,omitempty"`
	Priority            int                   `json:"priority,omitempty"`
	MaxConcurrency      int                   `json:"max_concurrency,omitempty"`
	ImageConcurrency    int                   `json:"image_concurrency,omitempty"`
	VideoConcurrency    int                   `json:"video_concurrency,omitempty"`
	Buckets             []config.BucketConfig `json:"buckets,omitempty"`
}

// KlingConsoleService provides zero-restart dynamic Kling account management backed by kling_accounts.enc.
type KlingConsoleService interface {
	ListAccounts(ctx context.Context) ([]KlingConsoleAccount, error)
	UpsertAccount(ctx context.Context, in KlingAccountInput) (KlingConsoleAccount, error)
	SetAccountEnabled(ctx context.Context, id string, enabled bool) (KlingConsoleAccount, error)
	DeleteAccount(ctx context.Context, id string) error
	RefreshAccount(ctx context.Context, id string) (KlingConsoleAccount, error)
}

type klingCatalogRecord struct {
	ID                  string                `json:"id"`
	Alias               string                `json:"alias,omitempty"`
	Region              string                `json:"region"`
	Enabled             bool                  `json:"enabled"`
	DisabledReason      string                `json:"disabled_reason,omitempty"`
	PreferWatermarkFree *bool                 `json:"prefer_watermark_free,omitempty"`
	Priority            int                   `json:"priority,omitempty"`
	MaxConcurrency      int                   `json:"max_concurrency,omitempty"`
	ImageConcurrency    int                   `json:"image_concurrency,omitempty"`
	VideoConcurrency    int                   `json:"video_concurrency,omitempty"`
	MembershipType      string                `json:"membership_type,omitempty"`
	Credits             *float64              `json:"credits,omitempty"`
	SeedBuckets         []config.BucketConfig `json:"-"`
	Source              string                `json:"-"`
}

type persistedKlingCatalog struct {
	Version  int                  `json:"version"`
	Accounts []klingCatalogRecord `json:"accounts,omitempty"`
	Deleted  []string             `json:"deleted,omitempty"`
}

type klingCatalogService struct {
	mu           sync.Mutex
	dataDir      string
	catalogVault vault.Vault
	rt           *Runtime
	provider     *kling.Provider
	order        []string
	records      map[string]klingCatalogRecord
	configIDs    map[string]struct{}
	deleted      map[string]struct{}
}

var _ KlingConsoleService = (*klingCatalogService)(nil)

func initKlingCatalog(cfg config.Config, accounts []config.AccountConfig, dataDir string) (*klingCatalogService, []config.AccountConfig, error) {
	if !cfg.ProviderEnabled(kling.ProviderName) {
		return nil, accounts, nil
	}
	svc := &klingCatalogService{
		dataDir:   strings.TrimSpace(dataDir),
		records:   make(map[string]klingCatalogRecord),
		configIDs: make(map[string]struct{}),
		deleted:   make(map[string]struct{}),
	}
	catalog, err := svc.loadPersistedCatalogIfExists()
	if err != nil {
		return nil, nil, err
	}
	for _, id := range catalog.Deleted {
		if clean := strings.TrimSpace(id); clean != "" {
			svc.deleted[clean] = struct{}{}
		}
	}

	nonKling := make([]config.AccountConfig, 0, len(accounts))
	for _, acc := range accounts {
		if !strings.EqualFold(acc.Provider, kling.ProviderName) {
			nonKling = append(nonKling, acc)
			continue
		}
		svc.configIDs[acc.ID] = struct{}{}
		if _, isDeleted := svc.deleted[acc.ID]; isDeleted {
			continue
		}
		var initCredits *float64
		for _, b := range acc.Buckets {
			if b.Kind == domain.BucketMonthlySub && b.KnownExact {
				val := b.Remaining
				initCredits = &val
				break
			}
		}
		svc.upsertRecordLocked(klingCatalogRecord{
			ID:                  acc.ID,
			Alias:               firstNonEmptyStr(acc.Alias, acc.ID),
			Region:              strings.ToLower(strings.TrimSpace(acc.Region)),
			Enabled:             acc.Enabled,
			PreferWatermarkFree: acc.PreferWatermarkFree,
			Priority:            acc.Priority,
			MaxConcurrency:      acc.MaxConcurrency,
			ImageConcurrency:    acc.ImageConcurrency,
			VideoConcurrency:    acc.VideoConcurrency,
			Credits:             initCredits,
			SeedBuckets:         slices.Clone(acc.Buckets),
			Source:              "config",
		})
	}

	for _, persisted := range catalog.Accounts {
		id := strings.TrimSpace(persisted.ID)
		if id == "" {
			continue
		}
		if _, isDeleted := svc.deleted[id]; isDeleted {
			continue
		}
		persisted.ID = id
		persisted.Region = strings.ToLower(strings.TrimSpace(persisted.Region))
		persisted.Alias = firstNonEmptyStr(persisted.Alias, id)
		if prev, exists := svc.records[id]; exists {
			persisted.SeedBuckets = slices.Clone(prev.SeedBuckets)
			persisted.Source = prev.Source
			if persisted.Credits == nil {
				persisted.Credits = prev.Credits
			}
		} else {
			persisted.Source = "console"
		}
		svc.upsertRecordLocked(persisted)
	}

	merged := make([]config.AccountConfig, 0, len(nonKling)+len(svc.order))
	merged = append(merged, nonKling...)
	for _, id := range svc.order {
		merged = append(merged, svc.toAccountConfig(svc.records[id]))
	}
	return svc, merged, nil
}

func (s *klingCatalogService) attachRuntime(rt *Runtime, provider *kling.Provider) {
	s.mu.Lock()
	s.rt = rt
	s.provider = provider
	s.mu.Unlock()
}

func (s *klingCatalogService) ensureCatalogVaultLocked() (vault.Vault, error) {
	if s.catalogVault != nil {
		return s.catalogVault, nil
	}
	if s.dataDir == "" {
		mv, err := vault.NewMemoryVault(make([]byte, vault.AES256KeySize))
		if err != nil {
			return nil, err
		}
		s.catalogVault = mv
		return mv, nil
	}
	key, _, err := config.ResolveVaultKeyWithSource(s.dataDir)
	if err != nil {
		return nil, fmt.Errorf("resolve kling catalog key: %w", err)
	}
	fv, err := vault.NewFileVault(filepath.Join(s.dataDir, klingCatalogFileName), key)
	clear(key)
	if err != nil {
		return nil, fmt.Errorf("init kling catalog vault: %w", err)
	}
	s.catalogVault = fv
	return fv, nil
}

func (s *klingCatalogService) loadPersistedCatalogIfExists() (persistedKlingCatalog, error) {
	if s.dataDir == "" {
		mv, err := vault.NewMemoryVault(make([]byte, vault.AES256KeySize))
		if err != nil {
			return persistedKlingCatalog{}, err
		}
		s.catalogVault = mv
		return persistedKlingCatalog{Version: 1}, nil
	}
	catalogPath := filepath.Join(s.dataDir, klingCatalogFileName)
	if _, err := os.Stat(catalogPath); errors.Is(err, os.ErrNotExist) {
		return persistedKlingCatalog{Version: 1}, nil
	} else if err != nil {
		return persistedKlingCatalog{}, fmt.Errorf("inspect kling catalog: %w", err)
	}
	cv, err := s.ensureCatalogVaultLocked()
	if err != nil {
		return persistedKlingCatalog{}, err
	}
	sec, err := cv.Get(klingCatalogVaultKey)
	if errors.Is(err, vault.ErrSecretNotFound) {
		return persistedKlingCatalog{Version: 1}, nil
	}
	if err != nil {
		return persistedKlingCatalog{}, fmt.Errorf("read kling catalog: %w", err)
	}
	raw := []byte(sec.Expose())
	var out persistedKlingCatalog
	unmarshalErr := json.Unmarshal(raw, &out)
	clear(raw)
	if unmarshalErr != nil {
		return persistedKlingCatalog{}, fmt.Errorf("decode kling catalog: %w", unmarshalErr)
	}
	return out, nil
}

func (s *klingCatalogService) persistLocked() error {
	cv, err := s.ensureCatalogVaultLocked()
	if err != nil {
		return err
	}
	accounts := make([]klingCatalogRecord, 0, len(s.order))
	for _, id := range s.order {
		accounts = append(accounts, s.records[id])
	}
	deleted := make([]string, 0, len(s.deleted))
	for id := range s.deleted {
		deleted = append(deleted, id)
	}
	slices.Sort(deleted)
	payload, err := json.Marshal(persistedKlingCatalog{
		Version:  1,
		Accounts: accounts,
		Deleted:  deleted,
	})
	if err != nil {
		return fmt.Errorf("encode kling catalog: %w", err)
	}
	defer clear(payload)
	return cv.Set(klingCatalogVaultKey, vault.NewSecretString(string(payload)))
}

func (s *klingCatalogService) upsertRecordLocked(rec klingCatalogRecord) {
	if _, exists := s.records[rec.ID]; !exists {
		s.order = append(s.order, rec.ID)
	}
	s.records[rec.ID] = rec
}

func (s *klingCatalogService) toAccountConfig(rec klingCatalogRecord) config.AccountConfig {
	var buckets []config.BucketConfig
	if len(rec.SeedBuckets) > 0 {
		buckets = slices.Clone(rec.SeedBuckets)
	} else if rec.Credits != nil {
		buckets = []config.BucketConfig{{
			Kind:       domain.BucketMonthlySub,
			Remaining:  *rec.Credits,
			KnownExact: true,
		}}
	}
	return config.AccountConfig{
		ID:                  rec.ID,
		Provider:            kling.ProviderName,
		Alias:               rec.Alias,
		Region:              rec.Region,
		Channel:             domain.ChannelOfficialMCP,
		Enabled:             rec.Enabled,
		PreferWatermarkFree: rec.PreferWatermarkFree,
		Priority:            rec.Priority,
		MaxConcurrency:      rec.MaxConcurrency,
		ImageConcurrency:    rec.ImageConcurrency,
		VideoConcurrency:    rec.VideoConcurrency,
		Buckets:             buckets,
	}
}

func (s *klingCatalogService) snapshotStatesLocked() []domain.AccountState {
	states := make([]domain.AccountState, 0, len(s.order))
	for _, id := range s.order {
		rec := s.records[id]
		state := toAccountState(s.toAccountConfig(rec), s.provider)
		if s.provider != nil {
			state.BindingID = s.provider.BindingID(rec.ID)
		}
		state.Capabilities.QueryOnly = state.Capabilities.QueryOnly || !kling.Region(rec.Region).GenerationReady()
		state.DisabledReason = rec.DisabledReason
		states = append(states, state)
	}
	return states
}

func (s *klingCatalogService) syncLedgerLocked(ctx context.Context) error {
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
	}
	registrar, ok := s.rt.Ledger.(accountRegistrar)
	if !ok {
		return nil
	}
	existingAccounts, epochs, err := registrar.QuotaSnapshot(ctx)
	if err != nil {
		return fmt.Errorf("snapshot ledger accounts: %w", err)
	}
	existingByID := make(map[string]domain.AccountState, len(existingAccounts))
	for _, existing := range existingAccounts {
		if strings.EqualFold(existing.Provider, kling.ProviderName) {
			existingByID[existing.ID] = existing
		}
	}
	configured := s.snapshotStatesLocked()
	selected := selectOwners(configured, existingAccounts)
	for _, state := range selected {
		if existing, found := existingByID[state.ID]; found {
			delete(existingByID, state.ID)
			if sameAccount(state, existing) {
				state = mergePersistedAccountState(state, existing)
			} else if existing.ActiveSlots > 0 && existing.BindingID != "" {
				return fmt.Errorf("%w: account %q has pending tasks under another identity", ErrKlingAccountBusy, state.ID)
			}
		}
		if err := registerAccount(ctx, registrar, state, epochs[state.ID]); err != nil {
			return fmt.Errorf("register kling account %q: %w", state.ID, err)
		}
	}
	for _, old := range existingByID {
		if old.Enabled {
			old.Enabled = false
			if err := registerAccount(ctx, registrar, old, epochs[old.ID]); err != nil {
				return fmt.Errorf("disable removed kling account %q: %w", old.ID, err)
			}
		}
	}
	return nil
}

func (s *klingCatalogService) ledgerMapLocked(ctx context.Context) map[string]domain.AccountState {
	out := make(map[string]domain.AccountState)
	if s.rt == nil || s.rt.Ledger == nil {
		return out
	}
	registrar, ok := s.rt.Ledger.(accountRegistrar)
	if !ok {
		return out
	}
	accounts, _, err := registrar.QuotaSnapshot(ctx)
	if err != nil {
		return out
	}
	for _, a := range accounts {
		if strings.EqualFold(a.Provider, kling.ProviderName) {
			out[a.ID] = a
		}
	}
	return out
}

func (s *klingCatalogService) buildViewLocked(rec klingCatalogRecord, ledgerState domain.AccountState) KlingConsoleAccount {
	var bindingID string
	if s.provider != nil {
		bindingID = s.provider.BindingID(rec.ID)
	} else if ledgerState.BindingID != "" {
		bindingID = ledgerState.BindingID
	}
	authStatus := "unauthenticated"
	if bindingID != "" && !strings.Contains(bindingID, ":unbound:") {
		authStatus = "authorized"
	}
	credits := rec.Credits
	if credits == nil {
		for _, b := range ledgerState.Buckets {
			if b.Kind == domain.BucketMonthlySub && b.KnownExact {
				v := b.Remaining
				credits = &v
				break
			}
		}
	}
	preferWF := rec.PreferWatermarkFree == nil || *rec.PreferWatermarkFree
	src := rec.Source
	if src == "" {
		if _, fromCfg := s.configIDs[rec.ID]; fromCfg {
			src = "config"
		} else {
			src = "console"
		}
	}
	maxConc := rec.MaxConcurrency
	if maxConc <= 0 && rec.ImageConcurrency <= 0 && rec.VideoConcurrency <= 0 {
		maxConc = 1
	}
	return KlingConsoleAccount{
		ID:                  rec.ID,
		Alias:               rec.Alias,
		Region:              rec.Region,
		Enabled:             rec.Enabled,
		DisabledReason:      firstNonEmptyStr(rec.DisabledReason, ledgerState.DisabledReason),
		AuthStatus:          authStatus,
		BindingID:           bindingID,
		PreferWatermarkFree: preferWF,
		Priority:            rec.Priority,
		MaxConcurrency:      maxConc,
		ImageConcurrency:    rec.ImageConcurrency,
		VideoConcurrency:    rec.VideoConcurrency,
		AvailableCredits:    credits,
		MembershipType:      rec.MembershipType,
		ActiveSlots:         ledgerState.ActiveSlots,
		HasPendingJobs:      ledgerState.ActiveSlots > 0,
		Source:              src,
		QueryOnly:           !kling.Region(rec.Region).GenerationReady(),
	}
}

func (s *klingCatalogService) ListAccounts(ctx context.Context) ([]KlingConsoleAccount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ledgerMap := s.ledgerMapLocked(ctx)
	out := make([]KlingConsoleAccount, 0, len(s.order))
	for _, id := range s.order {
		rec := s.records[id]
		out = append(out, s.buildViewLocked(rec, ledgerMap[id]))
	}
	return out, nil
}

func (s *klingCatalogService) UpsertAccount(ctx context.Context, in KlingAccountInput) (KlingConsoleAccount, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	id := strings.TrimSpace(in.ID)
	region := kling.Region(strings.ToLower(strings.TrimSpace(in.Region)))
	if err := region.ValidateAccount(id); err != nil {
		return KlingConsoleAccount{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.provider == nil {
		return KlingConsoleAccount{}, ErrKlingProviderDisabled
	}
	ledgerMap := s.ledgerMapLocked(ctx)
	if prev, exists := s.records[id]; exists {
		if ledgerMap[id].ActiveSlots > 0 && prev.Region != string(region) {
			return KlingConsoleAccount{}, fmt.Errorf("%w: cannot change region while jobs are active", ErrKlingAccountBusy)
		}
	}
	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}
	prev, had := s.records[id]
	rec := klingCatalogRecord{
		ID:                  id,
		Alias:               firstNonEmptyStr(in.Alias, prev.Alias, id),
		Region:              string(region),
		Enabled:             enabled,
		PreferWatermarkFree: in.PreferWatermarkFree,
		Priority:            in.Priority,
		MaxConcurrency:      in.MaxConcurrency,
		ImageConcurrency:    in.ImageConcurrency,
		VideoConcurrency:    in.VideoConcurrency,
		MembershipType:      prev.MembershipType,
		Credits:             prev.Credits,
		SeedBuckets:         slices.Clone(in.Buckets),
		Source:              "console",
	}
	if rec.PreferWatermarkFree == nil && had {
		rec.PreferWatermarkFree = prev.PreferWatermarkFree
	}
	if len(rec.SeedBuckets) == 0 && had {
		rec.SeedBuckets = slices.Clone(prev.SeedBuckets)
	}
	if _, fromCfg := s.configIDs[id]; fromCfg {
		rec.Source = "config"
	}
	if err := s.provider.UpsertAccount(id, kling.AccountConfig{
		Region:              region,
		PreferWatermarkFree: rec.PreferWatermarkFree,
	}); err != nil {
		return KlingConsoleAccount{}, err
	}
	delete(s.deleted, id)
	s.upsertRecordLocked(rec)
	if err := s.syncLedgerLocked(ctx); err != nil {
		if had {
			s.records[id] = prev
			_ = s.provider.UpsertAccount(id, kling.AccountConfig{
				Region:              kling.Region(prev.Region),
				PreferWatermarkFree: prev.PreferWatermarkFree,
			})
		} else {
			delete(s.records, id)
			s.order = slices.DeleteFunc(s.order, func(x string) bool { return x == id })
			s.provider.RemoveAccount(id)
		}
		return KlingConsoleAccount{}, err
	}
	if err := s.persistLocked(); err != nil {
		return KlingConsoleAccount{}, err
	}
	ledgerMap = s.ledgerMapLocked(ctx)
	return s.buildViewLocked(rec, ledgerMap[id]), nil
}

func (s *klingCatalogService) SetAccountEnabled(ctx context.Context, id string, enabled bool) (KlingConsoleAccount, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[cleanID]
	if !ok {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	rec.Enabled = enabled
	if enabled {
		rec.DisabledReason = ""
	}
	s.records[cleanID] = rec
	if err := s.syncLedgerLocked(ctx); err != nil {
		return KlingConsoleAccount{}, err
	}
	if err := s.persistLocked(); err != nil {
		return KlingConsoleAccount{}, err
	}
	ledgerMap := s.ledgerMapLocked(ctx)
	return s.buildViewLocked(rec, ledgerMap[cleanID]), nil
}

func (s *klingCatalogService) DeleteAccount(ctx context.Context, id string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(id)
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.records[cleanID]; !ok {
		return ErrKlingAccountNotFound
	}
	ledgerMap := s.ledgerMapLocked(ctx)
	if ledgerMap[cleanID].ActiveSlots > 0 {
		return fmt.Errorf("%w: account %q has %d active job(s)", ErrKlingAccountBusy, cleanID, ledgerMap[cleanID].ActiveSlots)
	}
	delete(s.records, cleanID)
	s.order = slices.DeleteFunc(s.order, func(x string) bool { return x == cleanID })
	if _, fromCfg := s.configIDs[cleanID]; fromCfg {
		s.deleted[cleanID] = struct{}{}
	}
	if s.provider != nil {
		s.provider.RemoveAccount(cleanID)
	}
	if err := s.syncLedgerLocked(ctx); err != nil {
		return err
	}
	return s.persistLocked()
}

func (s *klingCatalogService) RefreshAccount(ctx context.Context, id string) (KlingConsoleAccount, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanID := strings.TrimSpace(id)
	s.mu.Lock()
	rec, ok := s.records[cleanID]
	provider := s.provider
	s.mu.Unlock()
	if !ok {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	if provider == nil {
		return KlingConsoleAccount{}, ErrKlingProviderDisabled
	}
	if _, err := provider.RefreshAccountBinding(cleanID); err != nil {
		return KlingConsoleAccount{}, err
	}
	provider.InvalidateCache(cleanID)

	// Perform upstream inspection without holding s.mu so concurrent catalog ops stay responsive.
	report, inspectErr := provider.InspectAccount(ctx, cleanID)

	s.mu.Lock()
	defer s.mu.Unlock()
	cur, exists := s.records[cleanID]
	if !exists {
		return KlingConsoleAccount{}, ErrKlingAccountNotFound
	}
	if cur.Region != rec.Region {
		return KlingConsoleAccount{}, ErrKlingAccountBusy
	}
	rec = cur
	if inspectErr == nil {
		val := report.AvailableCredits
		rec.Credits = &val
		rec.MembershipType = report.MembershipType
		rec.SeedBuckets = []config.BucketConfig{{
			Kind:       domain.BucketMonthlySub,
			Remaining:  val,
			KnownExact: true,
		}}
		s.records[cleanID] = rec
	}
	if err := s.syncLedgerLocked(ctx); err != nil {
		return KlingConsoleAccount{}, err
	}
	if err := s.persistLocked(); err != nil {
		return KlingConsoleAccount{}, err
	}
	ledgerMap := s.ledgerMapLocked(ctx)
	view := s.buildViewLocked(rec, ledgerMap[cleanID])
	if inspectErr != nil && !errors.Is(inspectErr, mcpclient.ErrTokenMissing) {
		return view, inspectErr
	}
	return view, nil
}
