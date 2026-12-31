package app

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const flowDoctorCheckConcurrency = 4

type FlowAccountQuota struct {
	AccountID        string          `json:"account_id"`
	Email            string          `json:"email,omitempty"`
	Tier             domain.FlowTier `json:"tier,omitempty"`
	RemainingCredits *float64        `json:"remaining_credits,omitempty"`
	KnownExact       bool            `json:"known_exact"`
	Enabled          bool            `json:"enabled"`
	Status           string          `json:"status"`
	ResetsAt         *time.Time      `json:"resets_at,omitempty"`
	ProxyURL         string          `json:"proxy_url,omitempty"`
	DisabledReason   string          `json:"disabled_reason,omitempty"`
	Error            string          `json:"error,omitempty"`
}

type FlowDoctorCheck struct {
	AccountID      string `json:"account_id"`
	Email          string `json:"email,omitempty"`
	Enabled        bool   `json:"enabled"`
	Valid          bool   `json:"valid"`
	Status         string `json:"status"`
	ProxyURL       string `json:"proxy_url,omitempty"`
	DisabledReason string `json:"disabled_reason,omitempty"`
	Error          string `json:"error,omitempty"`
}

type flowInspector interface {
	flowEmailAccessor
	RedactText(text string) string
	CheckAccountSession(ctx context.Context, accountID string) (flow.AccountSessionCheck, error)
}

func (r *Runtime) flowAdapter() flowInspector {
	if r == nil {
		return nil
	}
	adp, _ := r.adaptersByName[flow.ProviderName].(flowInspector)
	return adp
}

func (r *Runtime) sanitizeInspectText(text string) string {
	if text == "" {
		return ""
	}
	if flowAdp := r.flowAdapter(); flowAdp != nil {
		return gateway.SanitizeMessage(flowAdp.RedactText(text))
	}
	return gateway.SanitizeMessage(text)
}

func extractExactRemainingCredits(buckets []domain.CreditBucket) (*float64, *time.Time, bool) {
	for _, b := range buckets {
		if b.Kind == domain.BucketMonthlySub && b.KnownExact {
			val := b.Remaining
			return &val, b.ResetsAt, true
		}
	}
	for _, b := range buckets {
		if b.KnownExact {
			val := b.Remaining
			return &val, b.ResetsAt, true
		}
	}
	return nil, nil, false
}

func (r *Runtime) enrichAndSanitizeAccounts(accounts []domain.AccountState, syncResults []QuotaSyncResult) []domain.AccountState {
	if len(accounts) == 0 {
		return []domain.AccountState{}
	}
	syncByID := make(map[string]QuotaSyncResult, len(syncResults))
	for _, sr := range syncResults {
		if sr.AccountID != "" {
			syncByID[sr.AccountID] = sr
		}
	}
	flowAdp := r.flowAdapter()
	out := make([]domain.AccountState, len(accounts))
	for i, acc := range accounts {
		if strings.EqualFold(acc.Provider, flow.ProviderName) && acc.Email == "" && flowAdp != nil {
			acc.Email = flowAdp.AccountEmail(acc.ID)
		}
		if sr, ok := syncByID[acc.ID]; ok {
			if acc.Email == "" && sr.Email != "" {
				acc.Email = sr.Email
			}
			if acc.Tier == domain.FlowTierUnknown && sr.Tier != domain.FlowTierUnknown {
				acc.Tier = sr.Tier.Canonical()
			}
		}
		acc.ProxyURL = vault.RedactURL(acc.ProxyURL)
		acc.DisabledReason = r.sanitizeInspectText(acc.DisabledReason)
		out[i] = acc
	}
	return out
}

func (r *Runtime) buildFlowAccountQuotas(accounts []domain.AccountState, syncResults []QuotaSyncResult) []FlowAccountQuota {
	syncByID := make(map[string]QuotaSyncResult, len(syncResults))
	for _, sr := range syncResults {
		if sr.AccountID != "" {
			syncByID[sr.AccountID] = sr
		}
	}

	var out []FlowAccountQuota
	for _, acc := range accounts {
		if !strings.EqualFold(acc.Provider, flow.ProviderName) {
			continue
		}
		remPtr, resetsAt, knownExact := extractExactRemainingCredits(acc.Buckets)
		sr, hasSync := syncByID[acc.ID]
		if !knownExact && hasSync && sr.RemainingCredits != nil {
			val := *sr.RemainingCredits
			remPtr = &val
			knownExact = true
		}

		status := "unsynced"
		var errMsg string
		switch {
		case !acc.Enabled:
			status = "disabled"
		case hasSync:
			status = sr.Status
			errMsg = sr.Error
		case knownExact:
			status = "cached"
		}

		out = append(out, FlowAccountQuota{
			AccountID:        acc.ID,
			Email:            acc.Email,
			Tier:             acc.Tier.Canonical(),
			RemainingCredits: remPtr,
			KnownExact:       knownExact,
			Enabled:          acc.Enabled,
			Status:           status,
			ResetsAt:         resetsAt,
			ProxyURL:         vault.RedactURL(acc.ProxyURL),
			DisabledReason:   r.sanitizeInspectText(acc.DisabledReason),
			Error:            r.sanitizeInspectText(errMsg),
		})
	}
	return out
}

func (r *Runtime) checkFlowAccountsDoctor(ctx context.Context, accounts []domain.AccountState) ([]FlowDoctorCheck, error) {
	var flowStates []domain.AccountState
	for _, acc := range accounts {
		if strings.EqualFold(acc.Provider, flow.ProviderName) {
			flowStates = append(flowStates, acc)
		}
	}
	if len(flowStates) == 0 {
		return nil, nil
	}

	flowAdp := r.flowAdapter()
	checks := make([]FlowDoctorCheck, len(flowStates))
	failed := make([]bool, len(flowStates))

	sem := make(chan struct{}, flowDoctorCheckConcurrency)
	var wg sync.WaitGroup
	for i, acc := range flowStates {
		wg.Add(1)
		go func(idx int, state domain.AccountState) {
			defer wg.Done()
			if !state.Enabled {
				checks[idx], failed[idx] = r.checkSingleFlowAccountDoctor(ctx, flowAdp, state)
				return
			}
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				checks[idx] = FlowDoctorCheck{
					AccountID:      state.ID,
					Email:          state.Email,
					Enabled:        state.Enabled,
					Valid:          false,
					Status:         string(flow.SessionCheckNetworkError),
					ProxyURL:       vault.RedactURL(state.ProxyURL),
					DisabledReason: r.sanitizeInspectText(state.DisabledReason),
					Error:          r.sanitizeInspectText(ctx.Err().Error()),
				}
				failed[idx] = true
				return
			}

			checks[idx], failed[idx] = r.checkSingleFlowAccountDoctor(ctx, flowAdp, state)
		}(i, acc)
	}
	wg.Wait()

	var failures []string
	for i, isFail := range failed {
		if !isFail {
			continue
		}
		chk := checks[i]
		if chk.Error != "" {
			failures = append(failures, fmt.Sprintf("%s (%s): %s", chk.AccountID, chk.Status, chk.Error))
		} else {
			failures = append(failures, fmt.Sprintf("%s (%s)", chk.AccountID, chk.Status))
		}
	}
	if len(failures) > 0 {
		return checks, fmt.Errorf("flow online cookie check failed for %d account(s): %s", len(failures), strings.Join(failures, "; "))
	}
	return checks, nil
}

func (r *Runtime) checkSingleFlowAccountDoctor(ctx context.Context, flowAdp flowInspector, state domain.AccountState) (FlowDoctorCheck, bool) {
	redactedProxy := vault.RedactURL(state.ProxyURL)
	disabledReason := r.sanitizeInspectText(state.DisabledReason)
	email := state.Email
	if email == "" && flowAdp != nil {
		email = flowAdp.AccountEmail(state.ID)
	}

	if !state.Enabled {
		return FlowDoctorCheck{
			AccountID:      state.ID,
			Email:          email,
			Enabled:        false,
			Valid:          false,
			Status:         "disabled",
			ProxyURL:       redactedProxy,
			DisabledReason: disabledReason,
		}, false
	}

	if flowAdp == nil {
		return FlowDoctorCheck{
			AccountID:      state.ID,
			Email:          email,
			Enabled:        true,
			Valid:          false,
			Status:         "adapter_unavailable",
			ProxyURL:       redactedProxy,
			DisabledReason: disabledReason,
			Error:          "flow: adapter is not initialized",
		}, true
	}

	res, err := flowAdp.CheckAccountSession(ctx, state.ID)
	if res.Email != "" {
		email = res.Email
	}
	if res.ProxyURL != "" {
		redactedProxy = vault.RedactURL(res.ProxyURL)
	}
	if err != nil {
		return FlowDoctorCheck{
			AccountID:      state.ID,
			Email:          email,
			Enabled:        state.Enabled,
			Valid:          false,
			Status:         string(flow.SessionCheckNetworkError),
			ProxyURL:       redactedProxy,
			DisabledReason: disabledReason,
			Error:          r.sanitizeInspectText(err.Error()),
		}, true
	}

	cleanErr := r.sanitizeInspectText(res.Error)
	return FlowDoctorCheck{
		AccountID:      state.ID,
		Email:          email,
		Enabled:        state.Enabled,
		Valid:          res.Valid,
		Status:         string(res.Status),
		ProxyURL:       redactedProxy,
		DisabledReason: disabledReason,
		Error:          cleanErr,
	}, !res.Valid
}
