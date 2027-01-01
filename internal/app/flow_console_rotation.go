package app

import (
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

type rotationIndex struct {
	byVaultKey  map[string]flow.AccountRotationState
	byAccountID map[string]flow.AccountRotationState
	byEmail     map[string]flow.AccountRotationState
}

func buildRotationIndex(rt *Runtime, sessions *flow.SessionManager) rotationIndex {
	idx := rotationIndex{
		byVaultKey:  make(map[string]flow.AccountRotationState),
		byAccountID: make(map[string]flow.AccountRotationState),
		byEmail:     make(map[string]flow.AccountRotationState),
	}
	merge := func(mgr *flow.SessionManager) {
		if mgr == nil {
			return
		}
		for _, rs := range mgr.States() {
			if rs.VaultKey != "" {
				mergeRotationState(idx.byVaultKey, rs.VaultKey, rs)
			}
			if aid := strings.TrimSpace(rs.AccountID); aid != "" {
				mergeRotationState(idx.byAccountID, aid, rs)
			}
			if em := flow.CanonicalEmail(rs.Email); em != "" {
				mergeRotationState(idx.byEmail, em, rs)
			}
		}
	}
	if rt != nil {
		merge(rt.FlowSessions)
	}
	if sessions != nil && (rt == nil || sessions != rt.FlowSessions) {
		merge(sessions)
	}
	return idx
}

func mergeRotationState(dst map[string]flow.AccountRotationState, key string, candidate flow.AccountRotationState) {
	prev, exists := dst[key]
	if !exists || candidate.LastAttemptAt.After(prev.LastAttemptAt) {
		dst[key] = candidate
		return
	}
	if candidate.LastAttemptAt.Equal(prev.LastAttemptAt) && prev.LastSuccessAt.IsZero() && !candidate.LastSuccessAt.IsZero() {
		dst[key] = candidate
	}
}

func (idx rotationIndex) lookup(vaultKey, accountID, email string) (flow.AccountRotationState, bool) {
	if vk := strings.TrimSpace(vaultKey); vk != "" {
		if rs, ok := idx.byVaultKey[vk]; ok {
			return rs, true
		}
	}
	if aid := strings.TrimSpace(accountID); aid != "" {
		if rs, ok := idx.byAccountID[aid]; ok {
			return rs, true
		}
	}
	if em := flow.CanonicalEmail(email); em != "" {
		if rs, ok := idx.byEmail[em]; ok {
			return rs, true
		}
	}
	return flow.AccountRotationState{}, false
}

type flowRotationViewFields struct {
	rotationStatus    string
	lastRotatedAt     *time.Time
	nextRotationAt    *time.Time
	lastRotationError string
	backoffReason     string
}

func applyRotationView(
	rot flow.AccountRotationState,
	hasRot bool,
	sessUpdatedUTC time.Time,
	hasSession *bool,
	sessErrMsg *string,
) flowRotationViewFields {
	if !hasRot {
		return flowRotationViewFields{}
	}
	var out flowRotationViewFields
	if !rot.LastSuccessAt.IsZero() {
		t := rot.LastSuccessAt.UTC()
		out.lastRotatedAt = &t
	}
	switch rot.Status {
	case flow.RotationStatusExpired:
		if !rot.ExpiredRevision.IsZero() && !sessUpdatedUTC.IsZero() && sessUpdatedUTC.After(rot.ExpiredRevision.UTC()) {
			return flowRotationViewFields{lastRotatedAt: out.lastRotatedAt}
		}
		if hasSession != nil {
			*hasSession = false
		}
		cleanErr := firstNonEmptyStr(gateway.SanitizeMessage(rot.LastError), "session cookie expired")
		if sessErrMsg != nil {
			*sessErrMsg = cleanErr
		}
		out.rotationStatus = string(flow.RotationStatusExpired)
		out.lastRotationError = cleanErr
	case flow.RotationStatusBackingOff:
		if !rot.LastAttemptAt.IsZero() && !sessUpdatedUTC.IsZero() && sessUpdatedUTC.After(rot.LastAttemptAt.UTC()) {
			return flowRotationViewFields{lastRotatedAt: out.lastRotatedAt}
		}
		cleanErr := firstNonEmptyStr(gateway.SanitizeMessage(rot.LastError), "cookie rotation backing off")
		out.rotationStatus = string(flow.RotationStatusBackingOff)
		out.lastRotationError = cleanErr
		out.backoffReason = cleanErr
		if !rot.NextAttemptAt.IsZero() {
			t := rot.NextAttemptAt.UTC()
			out.nextRotationAt = &t
		}
	case flow.RotationStatusHealthy:
		if !rot.NextAttemptAt.IsZero() {
			out.rotationStatus = string(flow.RotationStatusHealthy)
			t := rot.NextAttemptAt.UTC()
			out.nextRotationAt = &t
		}
	}
	return out
}

func buildFlowAccountTargets(accounts []config.AccountConfig, bypassProxy bool) []flow.AccountTarget {
	targets := make([]flow.AccountTarget, 0, len(accounts))
	for _, acc := range accounts {
		if !strings.EqualFold(acc.Provider, flow.ProviderName) {
			continue
		}
		targets = append(targets, flow.AccountTarget{
			AccountID:   acc.ID,
			VaultKey:    acc.VaultKey,
			BaseURL:     acc.BaseURL,
			ProxyURL:    acc.ProxyURL,
			BypassProxy: bypassProxy,
			Disabled:    !acc.Enabled,
		})
	}
	return targets
}

func clearExpiredInSessions(rt *Runtime, sessions *flow.SessionManager, vaultKey string, updatedAt time.Time) {
	if rt != nil && rt.FlowSessions != nil {
		rt.FlowSessions.ClearExpiredIfNewer(vaultKey, updatedAt)
	}
	if sessions != nil && (rt == nil || sessions != rt.FlowSessions) {
		sessions.ClearExpiredIfNewer(vaultKey, updatedAt)
	}
}
