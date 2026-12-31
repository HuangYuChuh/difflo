package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func (s *flowConsoleService) validateFlowCookies(ctx context.Context, rawCookies, proxyURL, baseURLOverride string) (flow.ValidatedSession, error) {
	bypassProxy := s.provCfg.ShouldBypassProxy(flow.ProviderName)
	proxyClient, err := flow.NewHTTPClient(flow.DefaultValidationTimeout, proxyURL, bypassProxy)
	if err != nil {
		return flow.ValidatedSession{}, fmt.Errorf("%w: invalid proxy_url", gateway.ErrInvalidRequest)
	}
	httpClient := proxyClient
	if s.flowHTTPClient != nil {
		httpClient = s.flowHTTPClient
	}
	endpoint := firstNonEmptyStr(baseURLOverride, s.provCfg.Endpoint)
	secrets := collectAppFlowSecrets(rawCookies, proxyURL, endpoint)

	validator := &flow.Validator{
		BaseURL:    endpoint,
		HTTPClient: httpClient,
	}
	validated, valErr := validator.ValidateSession(ctx, rawCookies)
	if valErr != nil {
		cleanMsg := scrubAppSecrets(valErr.Error(), secrets...)
		switch {
		case errors.Is(valErr, flow.ErrInvalidProxy), errors.Is(valErr, flow.ErrInvalidEndpoint):
			return flow.ValidatedSession{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, cleanMsg)
		case errors.Is(valErr, flow.ErrEmptyCookies),
			errors.Is(valErr, flow.ErrInvalidCookieFormat),
			errors.Is(valErr, flow.ErrMissingRequiredCookies),
			errors.Is(valErr, flow.ErrSessionExpired):
			return flow.ValidatedSession{}, fmt.Errorf("%w: %s", gateway.ErrInvalidFlowSession, cleanMsg)
		case errors.Is(valErr, flow.ErrTransient) && !errors.Is(valErr, flow.ErrSessionInvalid):
			return flow.ValidatedSession{}, fmt.Errorf("%w: %s", gateway.ErrFlowUpstream, cleanMsg)
		default:
			return flow.ValidatedSession{}, fmt.Errorf("%w: %s", gateway.ErrInvalidFlowSession, cleanMsg)
		}
	}
	return validated, nil
}

func (s *flowConsoleService) ListAccounts(ctx context.Context) ([]gateway.FlowAccountView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.listViewsLocked(ctx)
}

func (s *flowConsoleService) listViewsLocked(ctx context.Context) ([]gateway.FlowAccountView, error) {
	s.syncStandaloneVaultSessionsLocked()

	ledgerByID := make(map[string]domain.AccountState)
	if s.rt != nil && s.rt.Ledger != nil {
		snap, err := s.rt.Ledger.Snapshot(ctx)
		if err != nil {
			return nil, err
		}
		for _, st := range snap {
			ledgerByID[st.ID] = st
		}
	}

	rotByKey := make(map[string]flow.AccountRotationState)
	mergeStates := func(mgr *flow.SessionManager) {
		if mgr == nil {
			return
		}
		for _, rs := range mgr.States() {
			if prev, exists := rotByKey[rs.VaultKey]; !exists || rs.LastAttemptAt.After(prev.LastAttemptAt) {
				rotByKey[rs.VaultKey] = rs
			}
		}
	}
	if s.rt != nil {
		mergeStates(s.rt.FlowSessions)
	}
	if s.sessions != nil && (s.rt == nil || s.sessions != s.rt.FlowSessions) {
		mergeStates(s.sessions)
	}

	now := time.Now().UTC()
	out := make([]gateway.FlowAccountView, 0, len(s.order))
	for _, id := range s.order {
		out = append(out, s.buildViewLocked(ctx, s.records[id], ledgerByID, rotByKey, now))
	}
	return out, nil
}

func (s *flowConsoleService) buildViewLocked(
	ctx context.Context,
	rec flowConsoleRecord,
	ledgerByID map[string]domain.AccountState,
	rotByKey map[string]flow.AccountRotationState,
	now time.Time,
) gateway.FlowAccountView {
	var (
		hasSession     bool
		sessErrMsg     string
		sessUpdatedUTC time.Time
		email          = rec.Email
		vaultKey       = rec.VaultKey
	)
	if s.vault != nil {
		sess, err := flow.LoadSession(s.vault, rec.ID, rec.VaultKey)
		if err == nil {
			hasSession = true
			sessUpdatedUTC = sess.UpdatedAt.UTC()
			if email == "" {
				email = flow.CanonicalEmail(sess.Email)
			}
			if vaultKey == "" && email != "" {
				vaultKey, _ = flow.SessionVaultKey(email)
			}
			if valErr := flow.ValidateRequiredCookies(sess.Cookies, now); valErr != nil {
				hasSession = false
				sessErrMsg = gateway.SanitizeMessage(valErr.Error())
			}
		} else {
			sessErrMsg = "session cookies not imported"
		}
	}
	if rot, ok := rotByKey[vaultKey]; ok && rot.Status == flow.RotationStatusExpired {
		if rot.ExpiredRevision.IsZero() || sessUpdatedUTC.IsZero() || !sessUpdatedUTC.After(rot.ExpiredRevision.UTC()) {
			hasSession = false
			sessErrMsg = firstNonEmptyStr(gateway.SanitizeMessage(rot.LastError), "session cookie expired")
		}
	}

	var (
		credits             *float64
		creditsKnown        bool
		creditsDisplay      = "unknown"
		tier                = normalizeConsoleTier(rec.Tier)
		imgConc             = max(0, rec.ImageConcurrency)
		vidConc             = max(0, rec.VideoConcurrency)
		maxConc             = defaultDisplayMaxConcurrency(rec)
		activeSlots         int
		activeImageSlots    int
		activeVideoSlots    int
		consecutiveFailures int
		inCooldown          bool
		cooldownReason      string
		effectiveEnabled    = rec.Enabled && s.providerActive
		disabledReason      = vault.Redact(rec.DisabledReason)
	)
	if st, hasLedger := ledgerByID[rec.ID]; hasLedger {
		if stEmail := flow.CanonicalEmail(st.Email); stEmail != "" {
			email = stEmail
		}
		if stTier := st.Tier.Canonical(); stTier != domain.FlowTierUnknown {
			tier = string(stTier)
		}
		activeSlots = st.ActiveSlots
		activeImageSlots = st.ActiveImageSlots
		activeVideoSlots = st.ActiveVideoSlots
		consecutiveFailures = st.ConsecutiveFailures
		maxConc = st.MaxConcurrency
		imgConc = st.ImageConcurrency
		vidConc = st.VideoConcurrency
		if !st.Enabled {
			effectiveEnabled = false
			disabledReason = firstNonEmptyStr(vault.Redact(st.DisabledReason), disabledReason)
		} else if !effectiveEnabled && disabledReason == "" && st.DisabledReason != "" {
			disabledReason = vault.Redact(st.DisabledReason)
		}
		for _, b := range st.Buckets {
			if b.Kind == domain.BucketMonthlySub && b.KnownExact {
				val := b.Remaining
				credits = &val
				creditsKnown = true
				creditsDisplay = strconv.FormatFloat(val, 'f', -1, 64)
				break
			}
		}
		if st.Health.CooldownUntil != nil && st.Health.CooldownUntil.After(now) {
			inCooldown = true
			if cr, ok := s.rt.Ledger.(cooldownReasonReader); ok {
				if r, err := cr.CooldownReason(ctx, rec.ID); err == nil && strings.TrimSpace(r) != "" {
					cooldownReason = gateway.SanitizeMessage(r)
				}
			}
			if cooldownReason == "" {
				cooldownReason = "cooldown until " + st.Health.CooldownUntil.UTC().Format(time.RFC3339)
			}
		}
	}
	if !creditsKnown && rec.Credits != nil {
		val := *rec.Credits
		credits = &val
		creditsKnown = true
		creditsDisplay = strconv.FormatFloat(val, 'f', -1, 64)
	}

	var (
		status       gateway.FlowAccountStatus
		statusReason string
	)
	switch {
	case !effectiveEnabled:
		status = gateway.FlowStatusDisabled
		if !s.providerActive && disabledReason == "" {
			disabledReason = "flow provider disabled in config"
		}
		statusReason = disabledReason
	case !hasSession:
		status = gateway.FlowStatusExpired
		statusReason = firstNonEmptyStr(sessErrMsg, "session cookie missing or expired")
	case inCooldown:
		status = gateway.FlowStatusCooldown
		statusReason = cooldownReason
	default:
		status = gateway.FlowStatusActive
	}

	redactedProxy := gateway.RedactProxyURL(rec.ProxyURL)
	return gateway.FlowAccountView{
		ID:                  rec.ID,
		Email:               email,
		Alias:               firstNonEmptyStr(rec.Alias, email, rec.ID),
		Tier:                tier,
		Credits:             credits,
		CreditsKnown:        creditsKnown,
		CreditsDisplay:      creditsDisplay,
		Status:              status,
		Enabled:             effectiveEnabled,
		DisabledReason:      gateway.SanitizeMessage(disabledReason),
		StatusReason:        gateway.SanitizeMessage(statusReason),
		ConsecutiveFailures: consecutiveFailures,
		Proxy:               redactedProxy,
		HasProxy:            redactedProxy != "",
		HasProxyPassword:    gateway.ProxyHasPassword(rec.ProxyURL),
		Priority:            rec.Priority,
		ImageConcurrency:    imgConc,
		VideoConcurrency:    vidConc,
		MaxConcurrency:      maxConc,
		ActiveSlots:         activeSlots,
		ActiveImageSlots:    activeImageSlots,
		ActiveVideoSlots:    activeVideoSlots,
		HasSession:          hasSession,
		UpdatedAt:           rec.UpdatedAt,
	}
}

func (s *flowConsoleService) ImportAccount(ctx context.Context, input gateway.FlowAccountImportInput) (gateway.FlowAccountView, bool, error) {
	validated, err := s.validateFlowCookies(ctx, input.RawCookies, input.ProxyURL, "")
	if err != nil {
		return gateway.FlowAccountView{}, false, err
	}
	email := flow.CanonicalEmail(validated.Email)

	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncStandaloneVaultSessionsLocked()

	now := time.Now().UTC()
	existingID := s.findMatchingIDLocked(input.ID, email)
	updated := existingID != ""
	accountID := firstNonEmptyStr(existingID, input.ID, email)

	vaultKey, _, err := flow.SaveSession(s.vault, flow.SessionRecord{
		Email:     email,
		AccountID: accountID,
		Cookies:   validated.Cookies,
	}, now)
	if err != nil {
		return gateway.FlowAccountView{}, false, fmt.Errorf("save flow session: %s", gateway.SanitizeMessage(err.Error()))
	}

	var prev flowConsoleRecord
	if updated {
		prev = s.records[accountID]
	}

	tier, _ := gateway.NormalizeFlowTier(input.Tier)
	if updated && (input.Tier == "" || strings.EqualFold(input.Tier, "unknown")) && prev.Tier != "" && prev.Tier != "unknown" {
		tier = prev.Tier
	}
	credits := cloneFloatPtr(input.Credits)
	if updated && credits == nil {
		credits = cloneFloatPtr(prev.Credits)
	}
	disabledReason := vault.Redact(gateway.SanitizeMessage(input.DisabledReason))
	if !input.Enabled && disabledReason == "" {
		disabledReason = "disabled on import"
	}
	if input.Enabled {
		disabledReason = ""
	}

	maxConc := input.MaxConcurrency
	if updated && maxConc == 0 && input.ImageConcurrency == 0 && input.VideoConcurrency == 0 && prev.MaxConcurrency > 0 {
		maxConc = prev.MaxConcurrency
	}
	rec := flowConsoleRecord{
		ID:               accountID,
		Email:            email,
		Alias:            firstNonEmptyStr(input.Alias, prev.Alias, email),
		VaultKey:         vaultKey,
		BaseURL:          prev.BaseURL,
		ProxyURL:         input.ProxyURL,
		Enabled:          input.Enabled,
		DisabledReason:   disabledReason,
		Tier:             tier,
		Credits:          credits,
		Priority:         input.Priority,
		ImageConcurrency: input.ImageConcurrency,
		VideoConcurrency: input.VideoConcurrency,
		MaxConcurrency:   maxConc,
		UpdatedAt:        now,
	}
	if err := s.commitCatalogMutationLocked(func() {
		delete(s.deleted, accountID)
		delete(s.deleted, email)
		s.upsertRecordLocked(rec)
	}, func() error {
		if err := s.syncAccountToLedgerLocked(ctx, s.records[accountID], input.Credits != nil || !updated, false); err != nil {
			return err
		}
		if err := s.setLedgerAccountEnabledLocked(ctx, accountID, input.Enabled && s.providerActive, s.records[accountID].DisabledReason); err != nil {
			return err
		}
		return s.refreshDynamicAdapterLocked(ctx)
	}); err != nil {
		return gateway.FlowAccountView{}, false, err
	}

	view, err := s.singleViewLocked(ctx, accountID)
	return view, updated, err
}

func (s *flowConsoleService) UpdateAccount(ctx context.Context, accountID string, patch gateway.FlowAccountPatchInput) (gateway.FlowAccountView, error) {
	s.mu.Lock()
	s.syncStandaloneVaultSessionsLocked()
	targetID := s.findMatchingIDLocked(accountID, "")
	if targetID == "" {
		s.mu.Unlock()
		return gateway.FlowAccountView{}, fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(accountID))
	}
	existing := cloneFlowRecord(s.records[targetID])
	s.mu.Unlock()

	nextProxy, err := resolveUpdatedProxyURL(existing.ProxyURL, patch.ProxyURL, patch.ClearProxy)
	if err != nil {
		return gateway.FlowAccountView{}, err
	}
	if nextProxy != "" {
		bypassProxy := s.provCfg.ShouldBypassProxy(flow.ProviderName)
		if _, pErr := flow.NewHTTPClient(flow.DefaultValidationTimeout, nextProxy, bypassProxy); pErr != nil {
			return gateway.FlowAccountView{}, fmt.Errorf("%w: invalid proxy_url", gateway.ErrInvalidRequest)
		}
	}

	var validated *flow.ValidatedSession
	if patch.RawCookies != nil {
		v, valErr := s.validateFlowCookies(ctx, *patch.RawCookies, nextProxy, existing.BaseURL)
		if valErr != nil {
			return gateway.FlowAccountView{}, valErr
		}
		if existing.Email != "" && flow.CanonicalEmail(v.Email) != flow.CanonicalEmail(existing.Email) {
			return gateway.FlowAccountView{}, fmt.Errorf("%w: cookie account email %s does not match %s",
				gateway.ErrInvalidFlowSession, flow.CanonicalEmail(v.Email), flow.CanonicalEmail(existing.Email))
		}
		validated = &v
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.records[targetID]
	if !ok {
		return gateway.FlowAccountView{}, fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(accountID))
	}

	if patch.ClearProxy || patch.ProxyURL != nil {
		resolvedProxy, pErr := resolveUpdatedProxyURL(rec.ProxyURL, patch.ProxyURL, patch.ClearProxy)
		if pErr != nil {
			return gateway.FlowAccountView{}, pErr
		}
		rec.ProxyURL = resolvedProxy
	}

	now := time.Now().UTC()
	if validated != nil {
		email := flow.CanonicalEmail(validated.Email)
		vk, _, saveErr := flow.SaveSession(s.vault, flow.SessionRecord{
			Email:     email,
			AccountID: rec.ID,
			Cookies:   validated.Cookies,
		}, now)
		if saveErr != nil {
			return gateway.FlowAccountView{}, fmt.Errorf("save updated flow session: %s", gateway.SanitizeMessage(saveErr.Error()))
		}
		rec.Email = email
		rec.VaultKey = vk
	}

	prevLedger, hasPrevLedger := s.lookupLedgerAccountLocked(ctx, rec.ID)
	if patch.Alias != nil {
		rec.Alias = firstNonEmptyStr(*patch.Alias, rec.Email, rec.ID)
	}
	if patch.ImageConcurrency != nil {
		rec.ImageConcurrency = *patch.ImageConcurrency
	}
	if patch.VideoConcurrency != nil {
		rec.VideoConcurrency = *patch.VideoConcurrency
	}
	if patch.MaxConcurrency != nil {
		rec.MaxConcurrency = *patch.MaxConcurrency
	}
	if patch.Priority != nil {
		rec.Priority = *patch.Priority
	}
	var clearTier bool
	if patch.Tier != nil {
		rec.Tier = *patch.Tier
		_, validTier := domain.ParseFlowTier(*patch.Tier)
		clearTier = !validTier
	}
	overwriteCredits := false
	if patch.ClearCredits {
		rec.Credits = nil
		overwriteCredits = true
	} else if patch.Credits != nil {
		rec.Credits = cloneFloatPtr(patch.Credits)
		overwriteCredits = true
	}
	var shouldSyncEnable, targetEnable bool
	if patch.Enabled != nil {
		rec.Enabled = *patch.Enabled
		shouldSyncEnable = true
		targetEnable = rec.Enabled && s.providerActive
		if rec.Enabled {
			rec.DisabledReason = ""
		} else if patch.DisabledReason == nil && hasPrevLedger && !prevLedger.Enabled && strings.TrimSpace(prevLedger.DisabledReason) != "" {
			rec.DisabledReason = vault.Redact(prevLedger.DisabledReason)
		} else if rec.DisabledReason == "" {
			rec.DisabledReason = "disabled via web console"
		}
	}
	if patch.DisabledReason != nil {
		cleanPatchReason := vault.Redact(gateway.SanitizeMessage(*patch.DisabledReason))
		if rec.Enabled && !(hasPrevLedger && !prevLedger.Enabled) {
			rec.DisabledReason = ""
		} else {
			rec.Enabled = false
			rec.DisabledReason = firstNonEmptyStr(cleanPatchReason, vault.Redact(prevLedger.DisabledReason), "disabled via web console")
			shouldSyncEnable = true
			targetEnable = false
		}
	}
	rec.UpdatedAt = now

	if err := s.commitCatalogMutationLocked(func() {
		s.upsertRecordLocked(rec)
	}, func() error {
		if err := s.syncAccountToLedgerLocked(ctx, s.records[rec.ID], overwriteCredits, clearTier); err != nil {
			return err
		}
		if shouldSyncEnable {
			if err := s.setLedgerAccountEnabledLocked(ctx, rec.ID, targetEnable, s.records[rec.ID].DisabledReason); err != nil {
				return err
			}
		}
		return s.refreshDynamicAdapterLocked(ctx)
	}); err != nil {
		return gateway.FlowAccountView{}, err
	}
	return s.singleViewLocked(ctx, rec.ID)
}

func resolveUpdatedProxyURL(current string, incoming *string, clearProxy bool) (string, error) {
	if clearProxy {
		return "", nil
	}
	if incoming == nil {
		return current, nil
	}
	next := strings.TrimSpace(*incoming)
	if next == "" {
		return "", nil
	}
	if next == gateway.RedactProxyURL(current) {
		return current, nil
	}
	if gateway.ProxyContainsRedactedPlaceholder(next) {
		if current == "" || !gateway.ProxyHasPassword(current) {
			return "", fmt.Errorf("%w: proxy_url contains redacted placeholder without an existing stored password", gateway.ErrInvalidRequest)
		}
		curParsed, err1 := url.Parse(current)
		safeNext := gateway.ReplaceRedactedPlaceholder(next, "%5BREDACTED%5D")
		nextParsed, err2 := url.Parse(safeNext)
		if err1 != nil || err2 != nil || curParsed.User == nil || nextParsed.User == nil {
			return "", fmt.Errorf("%w: invalid proxy_url", gateway.ErrInvalidRequest)
		}
		oldPass, hasPass := curParsed.User.Password()
		if !hasPass || oldPass == "" {
			return "", fmt.Errorf("%w: proxy_url contains redacted placeholder without an existing stored password", gateway.ErrInvalidRequest)
		}
		if !strings.EqualFold(curParsed.Scheme, nextParsed.Scheme) ||
			!strings.EqualFold(curParsed.Hostname(), nextParsed.Hostname()) ||
			nextParsed.User.Username() != curParsed.User.Username() {
			return "", fmt.Errorf("%w: proxy password is required when changing proxy scheme, host, or username", gateway.ErrInvalidRequest)
		}
		nextParsed.User = url.UserPassword(curParsed.User.Username(), oldPass)
		rebuilt := nextParsed.String()
		if err := gateway.ValidateConsoleProxyURL(rebuilt); err != nil {
			return "", err
		}
		return rebuilt, nil
	}
	if err := gateway.ValidateConsoleProxyURL(next); err != nil {
		return "", err
	}
	return next, nil
}

func (s *flowConsoleService) SetAccountEnabled(ctx context.Context, accountID string, enabled bool, reason string) (gateway.FlowAccountView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncStandaloneVaultSessionsLocked()

	targetID := s.findMatchingIDLocked(accountID, "")
	if targetID == "" {
		return gateway.FlowAccountView{}, fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(accountID))
	}
	rec := s.records[targetID]
	rec.Enabled = enabled
	if enabled {
		rec.DisabledReason = ""
	} else {
		rec.DisabledReason = firstNonEmptyStr(vault.Redact(gateway.SanitizeMessage(reason)), "disabled via web console")
	}
	rec.UpdatedAt = time.Now().UTC()
	if err := s.commitCatalogMutationLocked(func() {
		s.upsertRecordLocked(rec)
	}, func() error {
		if err := s.syncAccountToLedgerLocked(ctx, s.records[rec.ID], false, false); err != nil {
			return err
		}
		if err := s.setLedgerAccountEnabledLocked(ctx, rec.ID, enabled && s.providerActive, s.records[rec.ID].DisabledReason); err != nil {
			return err
		}
		return s.refreshDynamicAdapterLocked(ctx)
	}); err != nil {
		return gateway.FlowAccountView{}, err
	}
	return s.singleViewLocked(ctx, rec.ID)
}

func (s *flowConsoleService) DeleteAccount(ctx context.Context, accountID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncStandaloneVaultSessionsLocked()

	targetID := s.findMatchingIDLocked(accountID, "")
	if targetID == "" {
		return fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(accountID))
	}
	rec := s.records[targetID]

	if s.vault != nil {
		if err := flow.DeleteSession(s.vault, rec.ID, rec.Email, rec.VaultKey); err != nil {
			return fmt.Errorf("delete flow session from vault: %s", gateway.SanitizeMessage(err.Error()))
		}
	}

	if err := s.commitCatalogMutationLocked(func() {
		delete(s.records, targetID)
		s.order = slices.DeleteFunc(s.order, func(id string) bool { return id == targetID })
		s.deleted[targetID] = true
		if rec.Email != "" {
			s.deleted[rec.Email] = true
		}
	}); err != nil {
		return err
	}
	if err := s.disableInLedgerLocked(ctx, targetID, "deleted via web console"); err != nil {
		return err
	}
	return s.refreshDynamicAdapterLocked(ctx)
}

func (s *flowConsoleService) BatchImportAccounts(ctx context.Context, items []gateway.FlowBatchImportCandidate) (gateway.FlowBatchImportReport, error) {
	report := gateway.FlowBatchImportReport{
		Total:   len(items),
		Results: make([]gateway.FlowBatchImportItemResult, 0, len(items)),
	}
	for _, cand := range items {
		if cand.ParseErr != "" {
			report.Failed++
			report.Results = append(report.Results, gateway.FlowBatchImportItemResult{
				Index:  cand.Index,
				Status: "failed",
				ID:     cand.IDHint,
				Error:  gateway.SanitizeMessage(cand.ParseErr),
			})
			continue
		}
		secrets := collectAppFlowSecrets(cand.Input.RawCookies, cand.Input.ProxyURL, "")
		view, updated, err := s.ImportAccount(ctx, cand.Input)
		if err != nil {
			report.Failed++
			report.Results = append(report.Results, gateway.FlowBatchImportItemResult{
				Index:  cand.Index,
				Status: "failed",
				ID:     cand.IDHint,
				Error:  scrubAppSecrets(err.Error(), secrets...),
			})
			continue
		}
		report.Succeeded++
		status := "imported"
		if updated {
			report.Updated++
			status = "updated"
		} else {
			report.Created++
		}
		v := view
		report.Results = append(report.Results, gateway.FlowBatchImportItemResult{
			Index:   cand.Index,
			Status:  status,
			ID:      view.ID,
			Email:   view.Email,
			Updated: updated,
			Account: &v,
		})
	}
	return report, nil
}

func (s *flowConsoleService) ExportAccounts(ctx context.Context, includeCredentials bool) (gateway.FlowAccountsExportBundle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	views, err := s.listViewsLocked(ctx)
	if err != nil {
		return gateway.FlowAccountsExportBundle{}, err
	}
	viewByID := make(map[string]gateway.FlowAccountView, len(views))
	for _, v := range views {
		viewByID[v.ID] = v
	}

	entries := make([]gateway.FlowAccountExportEntry, 0, len(s.order))
	for _, id := range s.order {
		rec := s.records[id]
		view := viewByID[id]

		var credits *float64
		if view.CreditsKnown && view.Credits != nil {
			credits = cloneFloatPtr(view.Credits)
		} else if rec.Credits != nil {
			credits = cloneFloatPtr(rec.Credits)
		}

		exportEnabled := rec.Enabled
		if s.providerActive {
			exportEnabled = view.Enabled
		}
		entry := gateway.FlowAccountExportEntry{
			ID:               rec.ID,
			Email:            firstNonEmptyStr(view.Email, rec.Email),
			Alias:            rec.Alias,
			Enabled:          exportEnabled,
			DisabledReason:   firstNonEmptyStr(view.DisabledReason, rec.DisabledReason),
			Tier:             firstNonEmptyStr(view.Tier, rec.Tier),
			Credits:          credits,
			Priority:         rec.Priority,
			ImageConcurrency: rec.ImageConcurrency,
			VideoConcurrency: rec.VideoConcurrency,
			MaxConcurrency:   rec.MaxConcurrency,
		}
		if includeCredentials {
			entry.ProxyURL = rec.ProxyURL
			if s.vault != nil {
				if sess, loadErr := flow.LoadSession(s.vault, rec.ID, rec.VaultKey); loadErr == nil && len(sess.Cookies) > 0 {
					if rawCookies, mErr := json.Marshal(sess.Cookies); mErr == nil {
						entry.Cookies = rawCookies
					}
				}
			}
		} else {
			entry.ProxyURL = gateway.RedactProxyURL(rec.ProxyURL)
		}
		entries = append(entries, entry)
	}

	return gateway.FlowAccountsExportBundle{
		Version:            1,
		Provider:           flow.ProviderName,
		ExportedAt:         time.Now().UTC(),
		IncludeCredentials: includeCredentials,
		Accounts:           entries,
	}, nil
}

func (s *flowConsoleService) singleViewLocked(ctx context.Context, accountID string) (gateway.FlowAccountView, error) {
	views, err := s.listViewsLocked(ctx)
	if err != nil {
		return gateway.FlowAccountView{}, err
	}
	for _, v := range views {
		if v.ID == accountID {
			return v, nil
		}
	}
	return gateway.FlowAccountView{}, fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(accountID))
}

var _ gateway.FlowConsoleService = (*flowConsoleService)(nil)
