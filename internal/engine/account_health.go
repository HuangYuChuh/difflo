package engine

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type rateLimitedError interface {
	error
	IsRateLimited() bool
}

type transientThrottledError interface {
	error
	IsTransientThrottle() bool
}

type unusualActivityError interface {
	error
	IsUnusualActivity() bool
}

type codedError interface {
	error
	ErrorCode() string
}

type accountFailureDisposition uint8

const (
	dispositionAccountFault accountFailureDisposition = iota
	dispositionCooldownOnly
	dispositionNoPenalty
)

const (
	transientThrottleMarker   = "public_error_user_requests_throttled"
	unusualActivityMarker     = "public_error_unusual_activity"
	captchaProviderFailedCode = "flow_captcha_provider_failed"
)

func (e *Engine) acquireAccountSlot(
	ctx context.Context,
	accountID string,
	mediaKind domain.MediaKind,
	bucket domain.BucketKind,
	estimatedCost float64,
) (ledger.Reservation, error) {
	if msAcq, ok := e.ledger.(ledger.MediaSlotAcquirer); ok {
		return msAcq.AcquireMediaSlot(ctx, accountID, mediaKind, bucket, estimatedCost, e.cfg.LeaseTTL)
	}
	return e.ledger.AcquireSlot(ctx, accountID, bucket, estimatedCost, e.cfg.LeaseTTL)
}

func isAccountUnavailableSlotError(err error) bool {
	return err != nil && (errors.Is(err, ledger.ErrAccountProbeBusy) ||
		errors.Is(err, ledger.ErrAccountInCooldown) ||
		errors.Is(err, ledger.ErrAccountDisabled))
}

func (e *Engine) diagnoseNoEligibleAccount(spec domain.JobSpec, accounts []domain.AccountState) (code, msg string) {
	if len(spec.ReferenceIDs) > 0 {
		matchingAccounts := 0
		exceededAccounts := 0
		maxSupported := 0
		for _, acc := range accounts {
			if !acc.Enabled || acc.Capabilities.QueryOnly {
				continue
			}
			if len(acc.Capabilities.MediaKinds) > 0 && !slices.Contains(acc.Capabilities.MediaKinds, spec.Kind) {
				continue
			}
			if spec.Model != "" && !strings.EqualFold(spec.Model, "auto") &&
				len(acc.Capabilities.Models) > 0 && !slices.Contains(acc.Capabilities.Models, spec.Model) {
				continue
			}
			matchingAccounts++
			maxRefs := acc.Capabilities.MaxReferencesForKind(spec.Kind)
			if maxRefs > 0 && len(spec.ReferenceIDs) > maxRefs {
				exceededAccounts++
				if maxRefs > maxSupported {
					maxSupported = maxRefs
				}
			}
		}
		if matchingAccounts > 0 && matchingAccounts == exceededAccounts {
			return "invalid_parameter", fmt.Sprintf(
				"reference_ids count %d exceeds maximum supported references (%d) for %s model %q",
				len(spec.ReferenceIDs), maxSupported, spec.Kind, spec.Model,
			)
		}
	}

	reqTier, tierReason := domain.RequiredFlowTier(spec)
	if reqTier != domain.FlowTierUnknown {
		flowTotal := 0
		enabledSatisfying := 0
		highestEnabledTier := domain.FlowTierUnknown
		for _, acc := range accounts {
			if !strings.EqualFold(acc.Provider, "flow") {
				continue
			}
			flowTotal++
			if !acc.Enabled {
				continue
			}
			if acc.Tier.Rank() > highestEnabledTier.Rank() {
				highestEnabledTier = acc.Tier.Canonical()
			}
			if acc.Tier.Satisfies(reqTier) {
				enabledSatisfying++
			}
		}
		_, hasFlowAdapter := e.adapters["flow"]
		if (flowTotal > 0 || hasFlowAdapter) && enabledSatisfying == 0 {
			return "insufficient_tier", fmt.Sprintf(
				"no eligible Flow account satisfies required tier %s: %s (highest enabled account tier: %s)",
				reqTier,
				tierReason,
				highestEnabledTier.Display(),
			)
		}
	}
	return "no_eligible_account", "no eligible provider account matched job requirements"
}

func isExternalInfraError(err error) bool {
	return err != nil && errors.Is(err, adapter.ErrExternalInfraFailed)
}

func isExternalInfraStatus(status adapter.UpstreamStatus) bool {
	switch strings.ToLower(strings.TrimSpace(status.ErrorCode)) {
	case captchaProviderFailedCode, "external_infra_failed":
		return true
	default:
		return false
	}
}

func isRateLimitError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, adapter.ErrCandidateIneligible) || isExternalInfraError(err) {
		return false
	}
	var rl rateLimitedError
	if errors.As(err, &rl) && rl.IsRateLimited() {
		return true
	}
	return containsRateLimitIndicator("", err.Error())
}

func isRateLimitStatus(status adapter.UpstreamStatus) bool {
	if isExternalInfraStatus(status) {
		return false
	}
	return containsRateLimitIndicator(status.ErrorCode, status.ErrorText)
}

func isTransientThrottleError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, adapter.ErrCandidateIneligible) || isExternalInfraError(err) {
		return false
	}
	var tt transientThrottledError
	if errors.As(err, &tt) && tt.IsTransientThrottle() {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), transientThrottleMarker)
}

func isTransientThrottleStatus(status adapter.UpstreamStatus) bool {
	if isExternalInfraStatus(status) {
		return false
	}
	return strings.Contains(strings.ToLower(status.ErrorCode), transientThrottleMarker) ||
		strings.Contains(strings.ToLower(status.ErrorText), transientThrottleMarker)
}

func isUnusualActivityError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, adapter.ErrCandidateIneligible) || isExternalInfraError(err) {
		return false
	}
	var ua unusualActivityError
	if errors.As(err, &ua) && ua.IsUnusualActivity() {
		return true
	}
	return strings.Contains(strings.ToLower(err.Error()), unusualActivityMarker)
}

func isUnusualActivityStatus(status adapter.UpstreamStatus) bool {
	if isExternalInfraStatus(status) {
		return false
	}
	return strings.Contains(strings.ToLower(status.ErrorCode), unusualActivityMarker) ||
		strings.Contains(strings.ToLower(status.ErrorText), unusualActivityMarker)
}

func classifyErrorDisposition(err error) (accountFailureDisposition, bool) {
	if err == nil ||
		errors.Is(err, context.Canceled) ||
		errors.Is(err, adapter.ErrCandidateIneligible) ||
		errors.Is(err, adapter.ErrInvalidSpec) ||
		isExternalInfraError(err) {
		return dispositionNoPenalty, false
	}
	if isTransientThrottleError(err) || isUnusualActivityError(err) {
		return dispositionCooldownOnly, false
	}
	return dispositionAccountFault, isRateLimitError(err)
}

func classifyStatusDisposition(status adapter.UpstreamStatus) (accountFailureDisposition, bool) {
	if isExternalInfraStatus(status) {
		return dispositionNoPenalty, false
	}
	if isTransientThrottleStatus(status) || isUnusualActivityStatus(status) {
		return dispositionCooldownOnly, false
	}
	return dispositionAccountFault, isRateLimitStatus(status)
}

func classifyReconcileErrorDisposition(triggerErr, recErr error) (accountFailureDisposition, bool) {
	trigDisp, trigImm := classifyErrorDisposition(triggerErr)
	recDisp, recImm := classifyErrorDisposition(recErr)

	if (trigDisp == dispositionAccountFault && trigImm) || (recDisp == dispositionAccountFault && recImm) {
		return dispositionAccountFault, true
	}
	if trigDisp == dispositionCooldownOnly || recDisp == dispositionCooldownOnly {
		return dispositionCooldownOnly, false
	}
	if trigDisp == dispositionNoPenalty && recDisp == dispositionNoPenalty {
		return dispositionNoPenalty, false
	}
	return dispositionAccountFault, false
}

func errorCodeFrom(err error, fallback string) string {
	var ce codedError
	if errors.As(err, &ce) && ce != nil {
		if code := strings.TrimSpace(ce.ErrorCode()); code != "" {
			return code
		}
	}
	return fallback
}

func (e *Engine) applyAccountFailure(
	ctx context.Context,
	jobID string,
	accountID string,
	startedAt time.Time,
	finishTime time.Time,
	disp accountFailureDisposition,
	immediateDisable bool,
	applyPrepareCooldown bool,
	reason string,
) {
	switch disp {
	case dispositionNoPenalty:
		return
	case dispositionCooldownOnly:
		e.recordHealthOutcome(jobID, accountID, false, finishTime.Sub(startedAt))
		e.markThrottleCooldown(ctx, jobID, accountID, reason)
	default:
		e.recordHealthOutcome(jobID, accountID, false, finishTime.Sub(startedAt))
		e.recordAccountFailure(jobID, accountID, immediateDisable, reason)
		if applyPrepareCooldown && e.cfg.PrepareCooldown > 0 {
			_ = e.ledger.MarkCooldown(ctx, accountID, e.cfg.PrepareCooldown, reason)
		}
	}
}

func (e *Engine) markThrottleCooldown(ctx context.Context, jobID, accountID, reason string) {
	cleanID := strings.TrimSpace(accountID)
	if cleanID == "" || e.cfg.ThrottleCooldown <= 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := e.cfg.SettleTimeout
	if timeout <= 0 {
		timeout = defaultSettleTimeout
	}
	cdCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	cleanReason := sanitizeErrorText(reason)
	if err := e.ledger.MarkCooldown(cdCtx, cleanID, e.cfg.ThrottleCooldown, cleanReason); err != nil {
		log.Printf(
			"difflo engine: throttle cooldown writeback failed (job=%s account=%s): %s",
			jobID,
			cleanID,
			sanitizeErrorText(err.Error()),
		)
	}
}

func containsRateLimitIndicator(code, text string) bool {
	lowerCode := strings.ToLower(strings.TrimSpace(code))
	switch lowerCode {
	case "rate_limited", "flow_rate_limited", "http_429", "429", "resource_exhausted", "too_many_requests":
		return true
	}
	if strings.Contains(lowerCode, "rate_limit") {
		return true
	}
	lowerText := strings.ToLower(text)
	for _, token := range []string{
		"flow_rate_limited",
		"rate limited",
		"rate_limited",
		"http 429",
		"status=429",
		"status 429",
		"429 too many requests",
		"too many requests",
		"resource_exhausted",
	} {
		if strings.Contains(lowerText, token) {
			return true
		}
	}
	return false
}

func (e *Engine) recordAccountFailure(jobID, accountID string, immediateDisable bool, reason string) {
	mgr, ok := e.ledger.(ledger.AccountStatusManager)
	cleanID := strings.TrimSpace(accountID)
	if !ok || cleanID == "" {
		return
	}
	timeout := e.cfg.SettleTimeout
	if timeout <= 0 {
		timeout = defaultSettleTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	cleanReason := sanitizeErrorText(reason)
	_, disabled, err := mgr.RecordAccountFailure(ctx, cleanID, immediateDisable, cleanReason)
	if err != nil {
		log.Printf(
			"difflo engine: account failure writeback failed (job=%s account=%s): %s",
			jobID,
			cleanID,
			sanitizeErrorText(err.Error()),
		)
		return
	}
	if disabled && e.cfg.OnAccountDisabled != nil {
		func() {
			defer func() {
				if r := recover(); r != nil {
					log.Printf(
						"difflo engine: OnAccountDisabled callback panicked (job=%s account=%s): %s",
						jobID,
						cleanID,
						sanitizeErrorText(fmt.Sprint(r)),
					)
				}
			}()
			e.cfg.OnAccountDisabled(cleanID, cleanReason)
		}()
	}
}

func (e *Engine) resetAccountFailures(jobID, accountID string) {
	mgr, ok := e.ledger.(ledger.AccountStatusManager)
	cleanID := strings.TrimSpace(accountID)
	if !ok || cleanID == "" {
		return
	}
	timeout := e.cfg.SettleTimeout
	if timeout <= 0 {
		timeout = defaultSettleTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := mgr.ResetAccountFailures(ctx, cleanID); err != nil {
		log.Printf(
			"difflo engine: account failure counter reset failed (job=%s account=%s): %s",
			jobID,
			cleanID,
			sanitizeErrorText(err.Error()),
		)
	}
}
