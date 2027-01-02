package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	flowConsoleCatalogFileName         = "flow_accounts.enc"
	flowConsoleCatalogKey              = "flow/console/catalog_v1"
	minAppSecretScrubLen               = 6
	defaultUnsyncedFlowShadowAllowance = 1_000_000
)

type cooldownReasonReader interface {
	CooldownReason(ctx context.Context, accountID string) (string, error)
}

type accountHealthEnableDisabler interface {
	EnableAccount(ctx context.Context, accountID string) error
	DisableAccount(ctx context.Context, accountID string, reason string) error
}

type flowConsoleRecord struct {
	ID               string                `json:"id"`
	Email            string                `json:"email,omitempty"`
	Alias            string                `json:"alias,omitempty"`
	VaultKey         string                `json:"vault_key,omitempty"`
	BaseURL          string                `json:"base_url,omitempty"`
	ProxyURL         string                `json:"proxy_url,omitempty"`
	Enabled          bool                  `json:"enabled"`
	DisabledReason   string                `json:"disabled_reason,omitempty"`
	Tier             string                `json:"tier,omitempty"`
	Credits          *float64              `json:"credits,omitempty"`
	SeedBuckets      []config.BucketConfig `json:"-"`
	Priority         int                   `json:"priority,omitempty"`
	ImageConcurrency int                   `json:"image_concurrency,omitempty"`
	VideoConcurrency int                   `json:"video_concurrency,omitempty"`
	MaxConcurrency   int                   `json:"max_concurrency,omitempty"`
	UpdatedAt        time.Time             `json:"updated_at,omitempty"`
}

type persistedFlowCatalog struct {
	Version  int                 `json:"version"`
	Accounts []flowConsoleRecord `json:"accounts"`
	Deleted  map[string]bool     `json:"deleted,omitempty"`
}

type flowConsoleService struct {
	mu             sync.Mutex
	cfg            config.Config
	provCfg        config.ProviderConfig
	providerActive bool
	dataDir        string
	dbPath         string
	vault          vault.Vault
	assetStore     staging.AssetStore
	catalogVault   vault.Vault
	flowHTTPClient *http.Client
	logger         *slog.Logger
	dynAdapter     *dynamicFlowAdapter
	sessions       *flow.SessionManager
	rt             *Runtime

	records map[string]flowConsoleRecord
	order   []string
	deleted map[string]bool
}

func initFlowConsole(
	cfg config.Config,
	resolvedAccounts []config.AccountConfig,
	dataDir string,
	dbPath string,
	v vault.Vault,
	assetStore staging.AssetStore,
	flowHTTPClient *http.Client,
	logger *slog.Logger,
) (*flowConsoleService, []config.AccountConfig, error) {
	if assetStore == nil {
		assetStore = staging.NewMemoryAssetStore()
	}
	provCfg := cfg.Providers[flow.ProviderName]
	svc := &flowConsoleService{
		cfg:            cfg,
		provCfg:        provCfg,
		providerActive: cfg.ProviderEnabled(flow.ProviderName),
		dataDir:        strings.TrimSpace(dataDir),
		dbPath:         strings.TrimSpace(dbPath),
		vault:          v,
		assetStore:     assetStore,
		flowHTTPClient: flowHTTPClient,
		logger:         logger,
		records:        make(map[string]flowConsoleRecord),
		deleted:        make(map[string]bool),
	}

	catalog, err := svc.loadPersistedCatalogIfExists()
	if err != nil {
		return nil, nil, err
	}
	for k, flag := range catalog.Deleted {
		if flag {
			svc.deleted[k] = true
		}
	}

	nonFlow := make([]config.AccountConfig, 0, len(resolvedAccounts))
	for _, acc := range resolvedAccounts {
		if !strings.EqualFold(acc.Provider, flow.ProviderName) {
			nonFlow = append(nonFlow, acc)
			continue
		}
		var sessEmail, sessKey string
		if v != nil {
			if sess, loadErr := flow.LoadSession(v, acc.ID, acc.VaultKey); loadErr == nil {
				sessEmail = flow.CanonicalEmail(sess.Email)
				if vk, kErr := flow.SessionVaultKey(sessEmail); kErr == nil {
					sessKey = vk
				}
			}
		}
		if sessEmail == "" && strings.Contains(acc.ID, "@") {
			sessEmail = flow.CanonicalEmail(acc.ID)
		}
		if svc.isDeletedLocked(acc.ID, sessEmail) {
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
		svc.upsertRecordLocked(flowConsoleRecord{
			ID:               acc.ID,
			Email:            sessEmail,
			Alias:            firstNonEmptyStr(acc.Alias, sessEmail, acc.ID),
			VaultKey:         firstNonEmptyStr(acc.VaultKey, sessKey),
			BaseURL:          acc.BaseURL,
			ProxyURL:         acc.ProxyURL,
			Enabled:          acc.Enabled,
			Tier:             normalizeConsoleTier(acc.Tier),
			Credits:          initCredits,
			SeedBuckets:      slices.Clone(acc.Buckets),
			Priority:         acc.Priority,
			ImageConcurrency: acc.ImageConcurrency,
			VideoConcurrency: acc.VideoConcurrency,
			MaxConcurrency:   acc.MaxConcurrency,
		})
	}

	for _, persisted := range catalog.Accounts {
		if svc.isDeletedLocked(persisted.ID, persisted.Email) {
			continue
		}
		if targetID := svc.findMatchingIDLocked(persisted.ID, persisted.Email); targetID != "" {
			prev := svc.records[targetID]
			persisted.ID = targetID
			persisted.BaseURL = firstNonEmptyStr(persisted.BaseURL, prev.BaseURL)
			persisted.VaultKey = firstNonEmptyStr(persisted.VaultKey, prev.VaultKey)
			persisted.Email = firstNonEmptyStr(persisted.Email, prev.Email)
			persisted.SeedBuckets = slices.Clone(prev.SeedBuckets)
			if _, hasPersistedTier := domain.ParseFlowTier(persisted.Tier); !hasPersistedTier {
				if prevTier, hasPrevTier := domain.ParseFlowTier(prev.Tier); hasPrevTier {
					persisted.Tier = string(prevTier)
				}
			}
			if persisted.MaxConcurrency == 0 && persisted.ImageConcurrency == 0 && persisted.VideoConcurrency == 0 && prev.MaxConcurrency > 0 {
				persisted.MaxConcurrency = prev.MaxConcurrency
			}
		}
		if persisted.ID == "" {
			persisted.ID = flow.CanonicalEmail(persisted.Email)
		}
		if persisted.ID != "" {
			svc.upsertRecordLocked(persisted)
		}
	}

	merged := make([]config.AccountConfig, 0, len(nonFlow)+len(svc.order))
	merged = append(merged, nonFlow...)
	for _, id := range svc.order {
		merged = append(merged, svc.toAccountConfig(svc.records[id]))
	}
	return svc, merged, nil
}

func (s *flowConsoleService) attachRuntime(rt *Runtime, dyn *dynamicFlowAdapter) {
	s.mu.Lock()
	s.rt = rt
	s.dynAdapter = dyn
	if rt != nil && rt.FlowSessions != nil {
		s.sessions = rt.FlowSessions
	}
	s.mu.Unlock()
}

func (s *flowConsoleService) loadPersistedCatalogIfExists() (persistedFlowCatalog, error) {
	if s.dataDir == "" {
		mv, err := vault.NewMemoryVault(make([]byte, vault.AES256KeySize))
		if err != nil {
			return persistedFlowCatalog{}, err
		}
		s.catalogVault = mv
		return persistedFlowCatalog{Version: 1}, nil
	}

	catalogPath := filepath.Join(s.dataDir, flowConsoleCatalogFileName)
	if _, err := os.Stat(catalogPath); errors.Is(err, os.ErrNotExist) {
		return persistedFlowCatalog{Version: 1}, nil
	} else if err != nil {
		return persistedFlowCatalog{}, fmt.Errorf("inspect flow console catalog: %w", err)
	}

	cv, err := s.ensureCatalogVaultLocked()
	if err != nil {
		return persistedFlowCatalog{}, err
	}
	sec, err := cv.Get(flowConsoleCatalogKey)
	if errors.Is(err, vault.ErrSecretNotFound) {
		return persistedFlowCatalog{Version: 1}, nil
	}
	if err != nil {
		return persistedFlowCatalog{}, fmt.Errorf("read flow console catalog: %w", err)
	}
	raw := []byte(sec.Expose())
	var out persistedFlowCatalog
	unmarshalErr := json.Unmarshal(raw, &out)
	clear(raw)
	if unmarshalErr != nil {
		return persistedFlowCatalog{}, fmt.Errorf("decode flow console catalog: %w", unmarshalErr)
	}
	return out, nil
}

func (s *flowConsoleService) ensureCatalogVaultLocked() (vault.Vault, error) {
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
	key, err := config.ResolveVaultKey(s.dataDir)
	if err != nil {
		return nil, err
	}
	fv, err := vault.NewFileVault(filepath.Join(s.dataDir, flowConsoleCatalogFileName), key)
	clear(key)
	if err != nil {
		return nil, err
	}
	s.catalogVault = fv
	return fv, nil
}

func (s *flowConsoleService) persistCatalogLocked() error {
	cv, err := s.ensureCatalogVaultLocked()
	if err != nil {
		return err
	}
	cat := persistedFlowCatalog{
		Version:  1,
		Accounts: make([]flowConsoleRecord, 0, len(s.order)),
		Deleted:  make(map[string]bool, len(s.deleted)),
	}
	for _, id := range s.order {
		if rec, ok := s.records[id]; ok {
			cat.Accounts = append(cat.Accounts, cloneFlowRecord(rec))
		}
	}
	for k, v := range s.deleted {
		if v {
			cat.Deleted[k] = true
		}
	}
	encoded, err := json.Marshal(cat)
	if err != nil {
		return err
	}
	setErr := cv.Set(flowConsoleCatalogKey, vault.NewSecretString(string(encoded)))
	clear(encoded)
	return setErr
}

func (s *flowConsoleService) commitCatalogMutationLocked(mutate func(), syncAfter ...func() error) error {
	prevRecords := make(map[string]flowConsoleRecord, len(s.records))
	for id, rec := range s.records {
		prevRecords[id] = cloneFlowRecord(rec)
	}
	prevOrder := slices.Clone(s.order)
	prevDeleted := maps.Clone(s.deleted)
	rollback := func() {
		s.records = prevRecords
		s.order = prevOrder
		s.deleted = prevDeleted
	}

	mutate()
	if err := s.persistCatalogLocked(); err != nil {
		rollback()
		return err
	}
	for _, fn := range syncAfter {
		if fn == nil {
			continue
		}
		if err := fn(); err != nil {
			rollback()
			_ = s.persistCatalogLocked()
			return err
		}
	}
	return nil
}

func (s *flowConsoleService) isDeletedLocked(id, email string) bool {
	if cleanID := strings.TrimSpace(id); cleanID != "" && s.deleted[cleanID] {
		return true
	}
	if cleanEmail := flow.CanonicalEmail(email); cleanEmail != "" && s.deleted[cleanEmail] {
		return true
	}
	return false
}

func (s *flowConsoleService) findMatchingIDLocked(id, email string) string {
	cleanID := strings.TrimSpace(id)
	if cleanID != "" {
		if _, ok := s.records[cleanID]; ok {
			return cleanID
		}
	}
	cleanEmail := flow.CanonicalEmail(email)
	if cleanEmail == "" && strings.Contains(cleanID, "@") {
		cleanEmail = flow.CanonicalEmail(cleanID)
	}
	if cleanEmail != "" {
		if _, ok := s.records[cleanEmail]; ok {
			return cleanEmail
		}
		for _, existingID := range s.order {
			if flow.CanonicalEmail(s.records[existingID].Email) == cleanEmail {
				return existingID
			}
		}
	}
	return ""
}

func normalizeConsoleTier(raw string) string {
	if parsed, ok := domain.ParseFlowTier(raw); ok {
		return string(parsed)
	}
	if norm, err := gateway.NormalizeFlowTier(raw); err == nil && norm != "" {
		return norm
	}
	return "unknown"
}

func (s *flowConsoleService) upsertRecordLocked(rec flowConsoleRecord) {
	rec.ID = strings.TrimSpace(rec.ID)
	rec.Email = flow.CanonicalEmail(rec.Email)
	rec.Alias = firstNonEmptyStr(rec.Alias, rec.Email, rec.ID)
	rec.Tier = normalizeConsoleTier(rec.Tier)
	if _, exists := s.records[rec.ID]; !exists {
		s.order = append(s.order, rec.ID)
	}
	s.records[rec.ID] = cloneFlowRecord(rec)
}

func (s *flowConsoleService) syncStandaloneVaultSessionsLocked() {
	if s.vault == nil {
		return
	}
	sessions, err := flow.ListSessions(s.vault)
	if err != nil {
		return
	}
	for _, sess := range sessions {
		email := flow.CanonicalEmail(sess.Email)
		if email == "" || s.isDeletedLocked(sess.AccountID, email) {
			continue
		}
		if existingID := s.findMatchingIDLocked(sess.AccountID, email); existingID != "" {
			rec := s.records[existingID]
			if rec.Email == "" {
				rec.Email = email
			}
			if rec.VaultKey == "" {
				rec.VaultKey, _ = flow.SessionVaultKey(email)
			}
			s.records[existingID] = rec
			continue
		}
		vk, _ := flow.SessionVaultKey(email)
		s.upsertRecordLocked(flowConsoleRecord{
			ID:        firstNonEmptyStr(sess.AccountID, email),
			Email:     email,
			Alias:     email,
			VaultKey:  vk,
			Enabled:   s.providerActive,
			Tier:      "unknown",
			UpdatedAt: sess.UpdatedAt,
		})
	}
}

func defaultDisplayMaxConcurrency(rec flowConsoleRecord) int {
	if rec.MaxConcurrency > 0 {
		return rec.MaxConcurrency
	}
	if rec.ImageConcurrency > 0 || rec.VideoConcurrency > 0 {
		return 0
	}
	return 1
}

func (s *flowConsoleService) toAccountConfig(rec flowConsoleRecord) config.AccountConfig {
	var buckets []config.BucketConfig
	switch {
	case rec.Credits != nil:
		buckets = []config.BucketConfig{{
			Kind:       domain.BucketMonthlySub,
			Remaining:  *rec.Credits,
			KnownExact: true,
		}}
	case len(rec.SeedBuckets) > 0:
		buckets = slices.Clone(rec.SeedBuckets)
	default:
		buckets = []config.BucketConfig{{
			Kind:       domain.BucketMonthlySub,
			Remaining:  defaultUnsyncedFlowShadowAllowance,
			KnownExact: false,
		}}
	}
	var cfgTier string
	if parsedTier, ok := domain.ParseFlowTier(rec.Tier); ok {
		cfgTier = string(parsedTier)
	}
	return config.AccountConfig{
		ID:               rec.ID,
		Provider:         flow.ProviderName,
		Alias:            firstNonEmptyStr(rec.Alias, rec.Email, rec.ID),
		Tier:             cfgTier,
		Channel:          domain.ChannelWebSession,
		Enabled:          rec.Enabled && s.providerActive,
		Priority:         rec.Priority,
		MaxConcurrency:   max(0, rec.MaxConcurrency),
		ImageConcurrency: max(0, rec.ImageConcurrency),
		VideoConcurrency: max(0, rec.VideoConcurrency),
		ProxyURL:         rec.ProxyURL,
		BaseURL:          rec.BaseURL,
		VaultKey:         rec.VaultKey,
		Buckets:          buckets,
	}
}

type staticCapsAdapter struct {
	adapter.ProviderAdapter
	caps domain.CapabilitySet
}

func (n staticCapsAdapter) Capabilities() domain.CapabilitySet { return n.caps }

func (s *flowConsoleService) toLedgerState(rec flowConsoleRecord) domain.AccountState {
	caps := defaultFlowCapabilities()
	if s.provCfg.Capabilities != nil {
		caps = *s.provCfg.Capabilities
	} else if s.dynAdapter != nil {
		caps = s.dynAdapter.Capabilities()
	}
	st := toAccountState(s.toAccountConfig(rec), staticCapsAdapter{caps: caps})
	if st.Email == "" && rec.Email != "" {
		st.Email = rec.Email
	}
	if !st.Enabled && rec.DisabledReason != "" {
		st.DisabledReason = vault.Redact(rec.DisabledReason)
	}
	return st
}

func (s *flowConsoleService) lookupLedgerAccountLocked(ctx context.Context, accountID string) (domain.AccountState, bool) {
	if s.rt == nil || s.rt.Ledger == nil {
		return domain.AccountState{}, false
	}
	snap, err := s.rt.Ledger.Snapshot(ctx)
	if err != nil {
		return domain.AccountState{}, false
	}
	for _, st := range snap {
		if st.ID == accountID {
			return st, true
		}
	}
	return domain.AccountState{}, false
}

func (s *flowConsoleService) syncSessionDisabledLocked(accountID string, disabled bool) {
	if s.rt != nil && s.rt.FlowSessions != nil {
		s.rt.FlowSessions.SetAccountDisabled(accountID, disabled)
	}
	if s.sessions != nil && (s.rt == nil || s.sessions != s.rt.FlowSessions) {
		s.sessions.SetAccountDisabled(accountID, disabled)
	}
}

func (s *flowConsoleService) OnAccountDisabled(accountID string) {
	s.mu.Lock()
	s.syncSessionDisabledLocked(accountID, true)
	s.mu.Unlock()
}

func (s *flowConsoleService) setLedgerAccountEnabledLocked(ctx context.Context, accountID string, enabled bool, reason string) error {
	s.syncSessionDisabledLocked(accountID, !enabled)
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
	}
	if !enabled && strings.TrimSpace(reason) == "" && !s.providerActive {
		reason = "flow provider disabled in config"
	}
	if mgr, ok := s.rt.Ledger.(accountHealthEnableDisabler); ok {
		if enabled {
			return mgr.EnableAccount(ctx, accountID)
		}
		return mgr.DisableAccount(ctx, accountID, reason)
	}
	cleanReason := vault.Redact(strings.TrimSpace(reason))
	if !enabled && cleanReason == "" {
		cleanReason = "manually disabled"
	}
	if registrar, ok := s.rt.Ledger.(accountRegistrar); ok {
		for attempt := 0; attempt < 4; attempt++ {
			existing, epochs, err := registrar.QuotaSnapshot(ctx)
			if err != nil {
				return err
			}
			for _, prev := range existing {
				if prev.ID == accountID {
					prev.Enabled = enabled
					if enabled {
						prev.DisabledReason = ""
						prev.ConsecutiveFailures = 0
						prev.Health.CooldownUntil = nil
						prev.Health.RequiresProbe = false
					} else {
						prev.DisabledReason = cleanReason
					}
					applied, cErr := registrar.ConfigureAccount(ctx, prev, epochs[accountID])
					if cErr != nil || applied {
						return cErr
					}
					break
				}
			}
		}
	}
	if upserter, ok := s.rt.Ledger.(accountUpserter); ok {
		if prev, found := s.lookupLedgerAccountLocked(ctx, accountID); found {
			prev.Enabled = enabled
			if enabled {
				prev.DisabledReason = ""
				prev.ConsecutiveFailures = 0
				prev.Health.CooldownUntil = nil
				prev.Health.RequiresProbe = false
			} else {
				prev.DisabledReason = cleanReason
			}
			return upserter.UpsertAccount(ctx, prev)
		}
	}
	return nil
}

func (s *flowConsoleService) syncAccountToLedgerLocked(ctx context.Context, rec flowConsoleRecord, overwriteCredits bool, clearTier bool) error {
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
	}
	baseState := s.toLedgerState(rec)
	if !overwriteCredits {
		if registrar, ok := s.rt.Ledger.(accountRegistrar); ok {
			for attempt := 0; attempt < 4; attempt++ {
				existing, epochs, err := registrar.QuotaSnapshot(ctx)
				if err != nil {
					return err
				}
				state := baseState
				for _, prev := range existing {
					if prev.ID == state.ID {
						state = mergePersistedAccountState(state, prev)
						if clearTier {
							state.Tier = domain.FlowTierUnknown
						}
						break
					}
				}
				applied, err := registrar.ConfigureAccount(ctx, state, epochs[state.ID])
				if err != nil {
					return err
				}
				if applied {
					if s.dynAdapter != nil {
						if clearTier {
							s.dynAdapter.SeedAccountTier(state.ID, domain.FlowTierUnknown)
						} else if state.Tier != domain.FlowTierUnknown {
							s.dynAdapter.SeedAccountTier(state.ID, state.Tier)
						}
					}
					return nil
				}
			}
		}
	}
	state := baseState
	if prev, ok := s.lookupLedgerAccountLocked(ctx, state.ID); ok {
		state = mergePersistedAccountState(state, prev)
		if clearTier {
			state.Tier = domain.FlowTierUnknown
		}
	}
	if upserter, ok := s.rt.Ledger.(accountUpserter); ok {
		if err := upserter.UpsertAccount(ctx, state); err != nil {
			return err
		}
	}
	if s.dynAdapter != nil {
		if clearTier {
			s.dynAdapter.SeedAccountTier(state.ID, domain.FlowTierUnknown)
		} else if state.Tier != domain.FlowTierUnknown {
			s.dynAdapter.SeedAccountTier(state.ID, state.Tier)
		}
	}
	return nil
}

func (s *flowConsoleService) disableInLedgerLocked(ctx context.Context, accountID string, reason string) error {
	s.syncSessionDisabledLocked(accountID, true)
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
	}
	if mgr, ok := s.rt.Ledger.(accountHealthEnableDisabler); ok {
		err := mgr.DisableAccount(ctx, accountID, reason)
		if errors.Is(err, ledger.ErrAccountNotFound) {
			return nil
		}
		return err
	}
	registrar, ok := s.rt.Ledger.(accountRegistrar)
	if !ok {
		return nil
	}
	for attempt := 0; attempt < 4; attempt++ {
		existing, epochs, err := registrar.QuotaSnapshot(ctx)
		if err != nil {
			return err
		}
		var found *domain.AccountState
		for i := range existing {
			if existing[i].ID == accountID {
				cp := existing[i]
				found = &cp
				break
			}
		}
		if found == nil || !found.Enabled {
			return nil
		}
		found.Enabled = false
		applied, err := registrar.ConfigureAccount(ctx, *found, epochs[accountID])
		if err != nil {
			return err
		}
		if applied {
			return nil
		}
	}
	return nil
}

func (s *flowConsoleService) refreshDynamicAdapterLocked(ctx context.Context) error {
	if !s.providerActive {
		return nil
	}
	ledgerByID := make(map[string]domain.AccountState)
	if s.rt != nil && s.rt.Ledger != nil {
		if snap, err := s.rt.Ledger.Snapshot(ctx); err == nil {
			for _, st := range snap {
				ledgerByID[st.ID] = st
			}
		}
	}
	accounts := make([]config.AccountConfig, 0, len(s.order))
	for _, id := range s.order {
		acc := s.toAccountConfig(s.records[id])
		if st, ok := ledgerByID[id]; ok {
			if !st.Enabled {
				acc.Enabled = false
			}
			if acc.Tier == "" && st.Tier.Canonical() != domain.FlowTierUnknown {
				acc.Tier = string(st.Tier.Canonical())
			}
		}
		accounts = append(accounts, acc)
	}
	var sessions *flow.SessionManager
	switch {
	case s.rt != nil && s.rt.FlowSessions != nil:
		sessions = s.rt.FlowSessions
	case s.sessions != nil:
		sessions = s.sessions
	}
	if sessions != nil {
		if err := sessions.UpdateTargets(buildFlowAccountTargets(accounts, s.provCfg.ShouldBypassProxy(flow.ProviderName))); err != nil {
			return err
		}
	} else {
		var err error
		sessions, _, err = configuredFlowSessions(s.cfg, accounts, s.vault, s.flowHTTPClient, s.logger)
		if err != nil {
			return err
		}
	}
	if s.dynAdapter == nil {
		s.sessions = sessions
		return nil
	}
	nextAdp, err := configuredFlow(ctx, s.cfg, accounts, s.vault, s.assetStore, s.dbPath, sessions, s.flowHTTPClient)
	if err != nil {
		return err
	}
	s.sessions = sessions
	s.dynAdapter.swap(nextAdp)
	return nil
}
