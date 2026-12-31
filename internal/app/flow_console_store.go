package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
}

func newDynamicFlowAdapter(initial *flow.Adapter) *dynamicFlowAdapter {
	d := &dynamicFlowAdapter{}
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
	return adp.Quota(ctx, accountID)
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
			Tier:             "unknown",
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

func (s *flowConsoleService) commitCatalogMutationLocked(mutate func()) error {
	prevRecords := make(map[string]flowConsoleRecord, len(s.records))
	for id, rec := range s.records {
		prevRecords[id] = cloneFlowRecord(rec)
	}
	prevOrder := slices.Clone(s.order)
	prevDeleted := maps.Clone(s.deleted)

	mutate()
	if err := s.persistCatalogLocked(); err != nil {
		s.records = prevRecords
		s.order = prevOrder
		s.deleted = prevDeleted
		return err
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

func (s *flowConsoleService) upsertRecordLocked(rec flowConsoleRecord) {
	rec.ID = strings.TrimSpace(rec.ID)
	rec.Email = flow.CanonicalEmail(rec.Email)
	rec.Alias = firstNonEmptyStr(rec.Alias, rec.Email, rec.ID)
	if tier, err := gateway.NormalizeFlowTier(rec.Tier); err == nil {
		rec.Tier = tier
	} else {
		rec.Tier = "unknown"
	}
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

func (s *flowConsoleService) effectiveMaxConcurrency(rec flowConsoleRecord) int {
	if rec.ImageConcurrency > 0 || rec.VideoConcurrency > 0 {
		return max(1, rec.ImageConcurrency+rec.VideoConcurrency)
	}
	if rec.MaxConcurrency > 0 {
		return rec.MaxConcurrency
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
	return config.AccountConfig{
		ID:               rec.ID,
		Provider:         flow.ProviderName,
		Alias:            firstNonEmptyStr(rec.Alias, rec.Email, rec.ID),
		Channel:          domain.ChannelWebSession,
		Enabled:          rec.Enabled && s.providerActive,
		Priority:         rec.Priority,
		MaxConcurrency:   s.effectiveMaxConcurrency(rec),
		ImageConcurrency: rec.ImageConcurrency,
		VideoConcurrency: rec.VideoConcurrency,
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
	return toAccountState(s.toAccountConfig(rec), staticCapsAdapter{caps: caps})
}

func (s *flowConsoleService) syncAccountToLedgerLocked(ctx context.Context, rec flowConsoleRecord, overwriteCredits bool) error {
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
	}
	state := s.toLedgerState(rec)
	if !overwriteCredits {
		if registrar, ok := s.rt.Ledger.(accountRegistrar); ok {
			for attempt := 0; attempt < 4; attempt++ {
				existing, epochs, err := registrar.QuotaSnapshot(ctx)
				if err != nil {
					return err
				}
				for _, prev := range existing {
					if prev.ID == state.ID {
						state.Health = prev.Health
						break
					}
				}
				applied, err := registrar.ConfigureAccount(ctx, state, epochs[state.ID])
				if err != nil {
					return err
				}
				if applied {
					return nil
				}
			}
		}
	}
	if upserter, ok := s.rt.Ledger.(accountUpserter); ok {
		return upserter.UpsertAccount(ctx, state)
	}
	return nil
}

func (s *flowConsoleService) disableInLedgerLocked(ctx context.Context, accountID string) error {
	if s.rt == nil || s.rt.Ledger == nil {
		return nil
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
	accounts := make([]config.AccountConfig, 0, len(s.order))
	for _, id := range s.order {
		accounts = append(accounts, s.toAccountConfig(s.records[id]))
	}
	sessions, _, err := configuredFlowSessions(s.cfg, accounts, s.vault, s.flowHTTPClient)
	if err != nil {
		return err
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
