package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// QuotaSyncResult 记录单个账号执行上游实时余额与等级同步的结果。
type QuotaSyncResult struct {
	AccountID        string          `json:"account_id"`
	Provider         string          `json:"provider"`
	Email            string          `json:"email,omitempty"`
	Tier             domain.FlowTier `json:"tier,omitempty"`
	RemainingCredits *float64        `json:"remaining_credits,omitempty"`
	Status           string          `json:"status"`
	Error            string          `json:"error,omitempty"`
}

// QuotaReport 是 difflo quota 命令输出的脱敏账本与余额同步报告。
type QuotaReport struct {
	Version       string                `json:"version"`
	LedgerBackend string                `json:"ledger_backend"`
	FlowAccounts  []FlowAccountQuota    `json:"flow_accounts,omitempty"`
	SyncResults   []QuotaSyncResult     `json:"sync_results,omitempty"`
	Accounts      []domain.AccountState `json:"accounts"`
}

type accountUpserter interface {
	UpsertAccount(ctx context.Context, state domain.AccountState) error
}

type conditionalAccountUpserter interface {
	QuotaSnapshot(ctx context.Context) ([]domain.AccountState, map[string]uint64, error)
	UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error)
}

type accountRegistrar interface {
	conditionalAccountUpserter
	ConfigureAccount(ctx context.Context, state domain.AccountState, epoch uint64) (bool, error)
}

type flowTierAccessor interface {
	AccountTier(accountID string) domain.FlowTier
	SeedAccountTier(accountID string, tier domain.FlowTier)
}

type flowEmailAccessor interface {
	AccountEmail(accountID string) string
}

func sameAccount(a, b domain.AccountState) bool {
	return a.Provider == b.Provider && a.BindingID == b.BindingID
}

func configuredStates(accounts []config.AccountConfig, adapters map[string]adapter.ProviderAdapter) []domain.AccountState {
	states := make([]domain.AccountState, 0, len(accounts))
	for _, acc := range accounts {
		adp := adapters[acc.Provider]
		state := toAccountState(acc, adp)
		if p, ok := adp.(*kling.Provider); ok {
			state.BindingID = p.BindingID(acc.ID)
			state.Capabilities.QueryOnly = state.Capabilities.QueryOnly || !kling.Region(acc.Region).GenerationReady()
		}
		states = append(states, state)
	}
	return states
}

// 已有在途任务的身份保持原账号。配置顺序变化不能让另一个别名获得第二份额度。
func selectOwners(configured, existing []domain.AccountState) []domain.AccountState {
	out := slices.Clone(configured)
	preferred := make(map[string]string)
	selected := make(map[string]string)
	for _, prev := range existing {
		if prev.BindingID == "" {
			continue
		}
		if prev.ActiveSlots > 0 {
			selected[prev.BindingID] = prev.ID
		} else if prev.Enabled {
			preferred[prev.BindingID] = prev.ID
		}
	}
	for _, a := range out {
		if a.Enabled && a.BindingID != "" && selected[a.BindingID] == "" && preferred[a.BindingID] == a.ID {
			selected[a.BindingID] = a.ID
		}
	}
	for i, a := range out {
		if !a.Enabled || a.BindingID == "" {
			continue
		}
		if owner := selected[a.BindingID]; owner == "" {
			selected[a.BindingID] = a.ID
		} else if owner != a.ID {
			out[i].Enabled = false
		}
	}
	return out
}

func toAccountState(acc config.AccountConfig, adp adapter.ProviderAdapter) domain.AccountState {
	caps := domain.CapabilitySet{}
	if acc.Capabilities != nil {
		caps = *acc.Capabilities
	} else if adp != nil {
		caps = adp.Capabilities()
	}

	buckets := make([]domain.CreditBucket, 0, len(acc.Buckets))
	for _, b := range acc.Buckets {
		buckets = append(buckets, domain.CreditBucket{
			Kind:           b.Kind,
			Remaining:      b.Remaining,
			KnownExact:     b.KnownExact,
			DailySoftLimit: b.DailySoftLimit,
			DailyUsed:      b.DailyUsed,
			ResetsAt:       b.ResetsAt,
		})
	}

	imgConc := max(0, acc.ImageConcurrency)
	vidConc := max(0, acc.VideoConcurrency)
	maxConc := acc.MaxConcurrency
	if maxConc <= 0 && imgConc <= 0 && vidConc <= 0 {
		maxConc = 1
	} else if maxConc < 0 {
		maxConc = 0
	}

	var email string
	tier, _ := domain.ParseFlowTier(acc.Tier)
	if tier == domain.FlowTierUnknown {
		if tierAcc, ok := adp.(flowTierAccessor); ok && tierAcc != nil {
			tier = tierAcc.AccountTier(acc.ID)
		}
	}
	if emailAcc, ok := adp.(flowEmailAccessor); ok && emailAcc != nil {
		email = emailAcc.AccountEmail(acc.ID)
	}

	return domain.AccountState{
		ID:               acc.ID,
		Provider:         acc.Provider,
		Alias:            acc.Alias,
		Email:            email,
		Tier:             tier,
		ProxyURL:         vault.RedactURL(acc.ProxyURL),
		Channel:          acc.Channel,
		Enabled:          acc.Enabled,
		Priority:         acc.Priority,
		MaxConcurrency:   maxConc,
		ImageConcurrency: imgConc,
		VideoConcurrency: vidConc,
		Capabilities:     caps,
		Buckets:          buckets,
	}
}

func mergePersistedAccountState(configured, existing domain.AccountState) domain.AccountState {
	configured.Health = existing.Health
	if configured.Tier == domain.FlowTierUnknown && existing.Tier != domain.FlowTierUnknown {
		configured.Tier = existing.Tier
	}
	if configured.Email == "" && existing.Email != "" {
		configured.Email = existing.Email
	}
	configured.ConsecutiveFailures = existing.ConsecutiveFailures
	if !existing.Enabled && existing.DisabledReason != "" {
		configured.Enabled = false
		configured.DisabledReason = existing.DisabledReason
	} else if !configured.Enabled && existing.DisabledReason != "" {
		configured.DisabledReason = existing.DisabledReason
	}
	return configured
}

func (r *Runtime) syncFlowAccountRuntimeState(states []domain.AccountState) {
	if r == nil {
		return
	}
	tierAcc, _ := r.adaptersByName[flow.ProviderName].(flowTierAccessor)
	for _, state := range states {
		if !strings.EqualFold(state.Provider, flow.ProviderName) {
			continue
		}
		if tierAcc != nil && state.Tier != domain.FlowTierUnknown {
			tierAcc.SeedAccountTier(state.ID, state.Tier)
		}
		if r.FlowSessions != nil {
			r.FlowSessions.SetAccountDisabled(state.ID, !state.Enabled)
		}
	}
}

func registerAccount(ctx context.Context, registrar accountRegistrar, state domain.AccountState, epoch uint64) error {
	ok, err := registrar.ConfigureAccount(ctx, state, epoch)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("account %q changed during registration", state.ID)
	}
	return nil
}

// 查询命令只在视图中补全新账号，不能通过重新注册账号重算其他进程的预约。
func (r *Runtime) reportAccounts(persisted []domain.AccountState) []domain.AccountState {
	if r.inspection == nil {
		return persisted
	}
	byID := make(map[string]domain.AccountState, len(persisted))
	for _, state := range persisted {
		byID[state.ID] = state
	}
	accounts := make([]domain.AccountState, 0, len(r.inspection))
	for _, state := range selectOwners(r.inspection, persisted) {
		if prev, ok := byID[state.ID]; ok && sameAccount(state, prev) {
			if prev.Enabled || prev.DisabledReason == "" {
				prev.Enabled = state.Enabled
			} else if !state.Enabled {
				prev.Enabled = false
			}
			if prev.Email == "" && state.Email != "" {
				prev.Email = state.Email
			}
			if prev.Tier == domain.FlowTierUnknown && state.Tier != domain.FlowTierUnknown {
				prev.Tier = state.Tier
			}
			if prev.ProxyURL == "" && state.ProxyURL != "" {
				prev.ProxyURL = state.ProxyURL
			}
			prev.MaxConcurrency = state.MaxConcurrency
			prev.ImageConcurrency = state.ImageConcurrency
			prev.VideoConcurrency = state.VideoConcurrency
			state = prev
		}
		accounts = append(accounts, state)
	}
	return accounts
}

// EnableAccount 手动恢复已停用的账号（清除停用原因、连续失败计数与残留冷却，并同步恢复会话轮换）。
func (r *Runtime) EnableAccount(ctx context.Context, accountID string) error {
	if r == nil || r.Ledger == nil {
		return gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mgr, ok := r.Ledger.(ledger.AccountStatusManager)
	if !ok {
		return gateway.ErrServiceUnavailable
	}
	if err := mgr.EnableAccount(ctx, accountID); err != nil {
		return err
	}
	if r.FlowSessions != nil {
		r.FlowSessions.SetAccountDisabled(accountID, false)
	}
	return nil
}

// DisableAccount 手动停用指定账号并记录脱敏停用原因（同时暂停后台会话轮换）。
func (r *Runtime) DisableAccount(ctx context.Context, accountID string, reason string) error {
	if r == nil || r.Ledger == nil {
		return gateway.ErrServiceUnavailable
	}
	if ctx == nil {
		ctx = context.Background()
	}
	mgr, ok := r.Ledger.(ledger.AccountStatusManager)
	if !ok {
		return gateway.ErrServiceUnavailable
	}
	if err := mgr.DisableAccount(ctx, accountID, reason); err != nil {
		return err
	}
	if r.FlowSessions != nil {
		r.FlowSessions.SetAccountDisabled(accountID, true)
	}
	return nil
}

// SyncQuotas 对所有已启用且支持实时查余额的账号同步积分与订阅等级并写回账本（带在途防双扣与 TOCTOU 变更序号保护）。
func (r *Runtime) SyncQuotas(ctx context.Context) []QuotaSyncResult {
	if r == nil || r.Ledger == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		accounts []domain.AccountState
		epochs   map[string]uint64
		err      error
	)
	condUpserter, canCondUpsert := r.Ledger.(conditionalAccountUpserter)
	if canCondUpsert {
		accounts, epochs, err = condUpserter.QuotaSnapshot(ctx)
	} else {
		accounts, err = r.Ledger.Snapshot(ctx)
	}
	if err != nil {
		return []QuotaSyncResult{{
			Status: "error",
			Error:  r.sanitizeInspectText(err.Error()),
		}}
	}

	upserter, canUpsert := r.Ledger.(accountUpserter)

	results := make([]QuotaSyncResult, 0, len(accounts))
	for _, acc := range r.reportAccounts(accounts) {
		if !acc.Enabled {
			continue
		}
		adp := r.adaptersByName[acc.Provider]
		if adp == nil {
			continue
		}
		if acc.Email == "" {
			if emailAcc, ok := adp.(flowEmailAccessor); ok && emailAcc != nil {
				acc.Email = emailAcc.AccountEmail(acc.ID)
			}
		}
		snap, qErr := adp.Quota(ctx, acc.ID)
		if errors.Is(qErr, adapter.ErrQuotaUnsupported) {
			results = append(results, QuotaSyncResult{
				AccountID: acc.ID,
				Provider:  acc.Provider,
				Status:    "unsupported",
			})
			continue
		}
		if qErr != nil {
			results = append(results, QuotaSyncResult{
				AccountID: acc.ID,
				Provider:  acc.Provider,
				Email:     acc.Email,
				Tier:      acc.Tier,
				Status:    "error",
				Error:     r.sanitizeInspectText(qErr.Error()),
			})
			continue
		}

		syncedTier := snap.Tier.Canonical()
		if syncedTier != domain.FlowTierUnknown {
			acc.Tier = syncedTier
			if tierAcc, ok := adp.(flowTierAccessor); ok && tierAcc != nil {
				tierAcc.SeedAccountTier(acc.ID, syncedTier)
			}
		}
		if email := strings.TrimSpace(snap.Email); email != "" {
			acc.Email = email
		}
		syncedRem, _, _ := extractExactRemainingCredits(snap.Buckets)

		hasUpdates := len(snap.Buckets) > 0 || syncedTier != domain.FlowTierUnknown || strings.TrimSpace(snap.Email) != ""
		if (canUpsert || canCondUpsert) && hasUpdates {
			if canCondUpsert {
				if len(snap.Buckets) > 0 {
					acc.Buckets = snap.Buckets
				}
				applied, uErr := condUpserter.UpsertAccountIfEpoch(ctx, acc, epochs[acc.ID])
				if uErr != nil {
					results = append(results, QuotaSyncResult{
						AccountID: acc.ID,
						Provider:  acc.Provider,
						Email:     acc.Email,
						Tier:      acc.Tier,
						Status:    "error",
						Error:     r.sanitizeInspectText(uErr.Error()),
					})
					continue
				}
				if !applied {
					results = append(results, QuotaSyncResult{
						AccountID:        acc.ID,
						Provider:         acc.Provider,
						Email:            acc.Email,
						Tier:             acc.Tier,
						RemainingCredits: syncedRem,
						Status:           "skipped_stale",
					})
					continue
				}
			} else if canUpsert {
				if len(snap.Buckets) > 0 {
					acc.Buckets = ledger.MergeQuotaBuckets(acc.Buckets, snap.Buckets, time.Now().UTC())
				}
				if uErr := upserter.UpsertAccount(ctx, acc); uErr != nil {
					results = append(results, QuotaSyncResult{
						AccountID: acc.ID,
						Provider:  acc.Provider,
						Email:     acc.Email,
						Tier:      acc.Tier,
						Status:    "error",
						Error:     r.sanitizeInspectText(uErr.Error()),
					})
					continue
				}
			}
		}
		results = append(results, QuotaSyncResult{
			AccountID:        acc.ID,
			Provider:         acc.Provider,
			Email:            acc.Email,
			Tier:             acc.Tier,
			RemainingCredits: syncedRem,
			Status:           "synced",
		})
	}
	return results
}

// Quota 生成当前账本账号与积分桶快照（可选先执行实时余额同步）。
func (r *Runtime) Quota(ctx context.Context, syncLive bool) (QuotaReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if r == nil || r.Ledger == nil {
		return QuotaReport{}, gateway.ErrServiceUnavailable
	}
	var syncResults []QuotaSyncResult
	if syncLive {
		syncResults = r.SyncQuotas(ctx)
	}
	accounts, err := r.Ledger.Snapshot(ctx)
	if err != nil {
		return QuotaReport{}, err
	}
	if accounts == nil {
		accounts = []domain.AccountState{}
	}
	reported := r.enrichAndSanitizeAccounts(r.reportAccounts(accounts), syncResults)
	return QuotaReport{
		Version:       r.Version,
		LedgerBackend: r.LedgerBackend,
		FlowAccounts:  r.buildFlowAccountQuotas(reported, syncResults),
		SyncResults:   syncResults,
		Accounts:      reported,
	}, nil
}

var _ ledger.Ledger = (*ledger.MemoryLedger)(nil)
