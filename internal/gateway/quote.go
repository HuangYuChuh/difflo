package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/router"
)

// QuoteService reads point-in-time account snapshots for dry-run route planning.
// A ledger.Ledger can be adapted directly via QuoteServiceFunc(l.Snapshot).
type QuoteService interface {
	SnapshotAccounts(ctx context.Context) ([]domain.AccountState, error)
}

// QuoteServiceFunc adapts a snapshot function (such as ledger.Ledger.Snapshot) to QuoteService.
type QuoteServiceFunc func(ctx context.Context) ([]domain.AccountState, error)

func (f QuoteServiceFunc) SnapshotAccounts(ctx context.Context) ([]domain.AccountState, error) {
	if f == nil {
		return nil, ErrServiceUnavailable
	}
	return f(ctx)
}

func WithQuoteService(svc QuoteService) Option {
	return func(s *Server) {
		s.quotes = svc
	}
}

func WithClock(nowFn func() time.Time) Option {
	return func(s *Server) {
		if nowFn != nil {
			s.nowFn = nowFn
		}
	}
}

// QuoteCandidate describes one ranked execution candidate produced by router.Plan.
type QuoteCandidate struct {
	Provider   string            `json:"provider"`
	AccountID  string            `json:"account_id"`
	BucketKind domain.BucketKind `json:"bucket_kind"`
	UseRelax   bool              `json:"use_relax"`
	Score      float64           `json:"score"`
	Reason     string            `json:"reason"`
}

// QuoteResponse is returned with 200 OK by POST /v1/media/quote when at least one candidate qualifies.
type QuoteResponse struct {
	Kind       domain.MediaKind `json:"kind"`
	Model      string           `json:"model"`
	RouteMode  domain.RouteMode `json:"route_mode"`
	AllowRelax bool             `json:"allow_relax"`
	Candidates []QuoteCandidate `json:"candidates"`
}

// QuoteRejection explains why an account was excluded during dry-run planning.
type QuoteRejection struct {
	AccountID string `json:"account_id,omitempty"`
	Provider  string `json:"provider,omitempty"`
	Reason    string `json:"reason"`
	Detail    string `json:"detail,omitempty"`
}

// QuoteUnprocessableResponse is returned with 422 Unprocessable Entity when no account matches the spec.
type QuoteUnprocessableResponse struct {
	Error      string           `json:"error"`
	Message    string           `json:"message"`
	Kind       domain.MediaKind `json:"kind"`
	Model      string           `json:"model"`
	RouteMode  domain.RouteMode `json:"route_mode"`
	Rejections []QuoteRejection `json:"rejections"`
}

var errPayloadTooLarge = errors.New("request body exceeds maximum allowed size")

func decodeJSONBody(w http.ResponseWriter, r *http.Request, maxBytes int64, dst any, disallowUnknown bool) error {
	if r.Body == nil {
		return fmt.Errorf("%w: empty request body", ErrInvalidRequest)
	}
	limited := http.MaxBytesReader(w, r.Body, maxBytes)
	defer func() { _ = limited.Close() }()

	dec := json.NewDecoder(limited)
	if disallowUnknown {
		dec.DisallowUnknownFields()
	}
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return errPayloadTooLarge
		}
		return fmt.Errorf("%w: %v", ErrInvalidRequest, err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return errPayloadTooLarge
		}
		return fmt.Errorf("%w: unexpected trailing JSON data", ErrInvalidRequest)
	}
	return nil
}

func writeDecodeError(w http.ResponseWriter, err error) {
	if errors.Is(err, errPayloadTooLarge) {
		writeAPIError(w, http.StatusRequestEntityTooLarge, "request_too_large", err.Error())
		return
	}
	writeAPIError(w, http.StatusBadRequest, "invalid_json", err.Error())
}

func parseAndValidateJobSpec(w http.ResponseWriter, r *http.Request, maxBodyBytes int64) (domain.JobSpec, bool) {
	var req createJobRequest
	if err := decodeJSONBody(w, r, maxBodyBytes, &req, true); err != nil {
		writeDecodeError(w, err)
		return domain.JobSpec{}, false
	}
	if !IsValidMediaKind(req.Kind) {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "kind must be 'image', 'video' or 'audio'")
		return domain.JobSpec{}, false
	}
	if strings.TrimSpace(req.Prompt) == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "prompt is required")
		return domain.JobSpec{}, false
	}
	model := strings.TrimSpace(req.Model)
	if _, direct := req.Extra["source_work"]; direct || req.Extra["kling_tool"] == "draft_to_final_video" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "confirm a local draft via /v1/media/jobs/{job_id}/finalize")
		return domain.JobSpec{}, false
	}
	if model == "" {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "model is required")
		return domain.JobSpec{}, false
	}
	if req.DurationSec < 0 {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "duration_sec cannot be negative")
		return domain.JobSpec{}, false
	}
	var count int
	if req.N != nil {
		if *req.N < 1 {
			writeAPIError(w, http.StatusBadRequest, "invalid_request", "n must be at least 1")
			return domain.JobSpec{}, false
		}
		count = *req.N
	}

	routeMode := req.RouteMode
	if routeMode == "" {
		routeMode = domain.RouteSmartBurn
	} else if !IsValidRouteMode(routeMode) {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", "route_mode must be one of smart_burn, smart_value, smart_fast, order")
		return domain.JobSpec{}, false
	}

	idempKey := strings.TrimSpace(req.IdempotencyKey)
	if idempKey == "" {
		idempKey = strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	}

	spec := domain.JobSpec{
		IdempotencyKey: idempKey,
		Kind:           req.Kind,
		Model:          model,
		Prompt:         req.Prompt,
		N:              count,
		AspectRatio:    strings.TrimSpace(req.AspectRatio),
		Resolution:     strings.TrimSpace(req.Resolution),
		DurationSec:    req.DurationSec,
		ReferenceIDs:   req.ReferenceIDs,
		RouteMode:      routeMode,
		AllowRelax:     req.AllowRelax,
		Extra:          req.Extra,
	}
	if err := spec.ValidateAudio(); err != nil {
		writeAPIError(w, http.StatusBadRequest, "invalid_request", err.Error())
		return domain.JobSpec{}, false
	}
	return spec, true
}

func (s *Server) handleQuoteMedia(w http.ResponseWriter, r *http.Request) {
	if s.quotes == nil {
		writeAPIError(w, http.StatusServiceUnavailable, "service_unavailable", "quote service is not configured")
		return
	}

	spec, ok := parseAndValidateJobSpec(w, r, s.maxBodyBytes)
	if !ok {
		return
	}

	accounts, err := s.quotes.SnapshotAccounts(r.Context())
	if err != nil {
		writeServiceError(w, err)
		return
	}

	now := s.nowUTC()
	decisions := router.Plan(now, spec, accounts, nil)
	if len(decisions) == 0 {
		rejections := diagnoseQuoteRejections(now, spec, accounts)
		msg := fmt.Sprintf("no eligible account for %s model %q under route_mode %q", spec.Kind, spec.Model, spec.RouteMode)
		if reqTier, tierReason := domain.RequiredFlowTier(spec); reqTier != domain.FlowTierUnknown {
			for _, rej := range rejections {
				if rej.Reason == "insufficient_tier" {
					msg = fmt.Sprintf("%s (requires Flow tier %s: %s)", msg, reqTier, tierReason)
					break
				}
			}
		}
		writeJSON(w, http.StatusUnprocessableEntity, QuoteUnprocessableResponse{
			Error:      "no_eligible_account",
			Message:    SanitizeMessage(msg),
			Kind:       spec.Kind,
			Model:      spec.Model,
			RouteMode:  spec.RouteMode,
			Rejections: rejections,
		})
		return
	}

	candidates := make([]QuoteCandidate, 0, len(decisions))
	for _, d := range decisions {
		candidates = append(candidates, QuoteCandidate{
			Provider:   d.Provider,
			AccountID:  d.AccountID,
			BucketKind: d.BucketKind,
			UseRelax:   d.UseRelax,
			Score:      d.Score,
			Reason:     d.Reason,
		})
	}

	writeJSON(w, http.StatusOK, QuoteResponse{
		Kind:       spec.Kind,
		Model:      spec.Model,
		RouteMode:  spec.RouteMode,
		AllowRelax: spec.AllowRelax,
		Candidates: candidates,
	})
}

func diagnoseQuoteRejections(now time.Time, spec domain.JobSpec, accounts []domain.AccountState) []QuoteRejection {
	if len(accounts) == 0 {
		return []QuoteRejection{{
			Reason: "no_accounts_configured",
			Detail: "no provider accounts are available in snapshot",
		}}
	}
	rejections := make([]QuoteRejection, 0, len(accounts))
	for _, acc := range accounts {
		reason, detail := explainAccountExclusion(now, spec, acc)
		rejections = append(rejections, QuoteRejection{
			AccountID: SanitizeMessage(acc.ID),
			Provider:  SanitizeMessage(acc.Provider),
			Reason:    reason,
			Detail:    SanitizeMessage(detail),
		})
	}
	return rejections
}

func explainAccountExclusion(now time.Time, spec domain.JobSpec, acc domain.AccountState) (string, string) {
	if !acc.Enabled {
		if strings.TrimSpace(acc.DisabledReason) != "" {
			return "account_disabled", fmt.Sprintf("account is disabled: %s", acc.DisabledReason)
		}
		return "account_disabled", "account is disabled"
	}
	if acc.Capabilities.QueryOnly || !router.MatchesTarget(spec, acc) {
		return "unsupported_operation", "this account cannot submit the requested operation"
	}
	if acc.MaxConcurrency > 0 && acc.ActiveSlots >= acc.MaxConcurrency {
		return "concurrency_exhausted", fmt.Sprintf("active_slots %d reached max_concurrency %d", acc.ActiveSlots, acc.MaxConcurrency)
	}
	if spec.Kind == domain.MediaImage && acc.ImageConcurrency > 0 && acc.ActiveImageSlots >= acc.ImageConcurrency {
		return "concurrency_exhausted", fmt.Sprintf("active_image_slots %d reached image_concurrency %d", acc.ActiveImageSlots, acc.ImageConcurrency)
	}
	if spec.Kind == domain.MediaVideo && acc.VideoConcurrency > 0 && acc.ActiveVideoSlots >= acc.VideoConcurrency {
		return "concurrency_exhausted", fmt.Sprintf("active_video_slots %d reached video_concurrency %d", acc.ActiveVideoSlots, acc.VideoConcurrency)
	}
	if acc.Health.CooldownUntil != nil && acc.Health.CooldownUntil.After(now) {
		return "account_in_cooldown", fmt.Sprintf("account is in cooldown until %s", acc.Health.CooldownUntil.UTC().Format(time.RFC3339))
	}
	if acc.Health.RequiresProbe {
		return "probe_required", "account requires health probe before normal traffic"
	}
	if strings.EqualFold(strings.TrimSpace(acc.Provider), "flow") {
		if reqTier, tierReason := domain.RequiredFlowTier(spec); reqTier != domain.FlowTierUnknown && !acc.Tier.Satisfies(reqTier) {
			return "insufficient_tier", fmt.Sprintf("account Flow tier %s does not meet required tier %s (%s)", acc.Tier.Display(), reqTier, tierReason)
		}
	}
	capSet := acc.Capabilities
	if len(capSet.MediaKinds) > 0 && !slices.Contains(capSet.MediaKinds, spec.Kind) {
		return "unsupported_media_kind", fmt.Sprintf("account does not support media kind %q", spec.Kind)
	}
	if spec.Model != "" && len(capSet.Models) > 0 && !slices.Contains(capSet.Models, spec.Model) {
		return "unsupported_model", fmt.Sprintf("account does not support model %q", spec.Model)
	}
	if spec.AspectRatio != "" && len(capSet.AspectRatios) > 0 && !slices.Contains(capSet.AspectRatios, spec.AspectRatio) {
		return "unsupported_aspect_ratio", fmt.Sprintf("account does not support aspect_ratio %q", spec.AspectRatio)
	}
	if spec.Resolution != "" && len(capSet.Resolutions) > 0 && !slices.Contains(capSet.Resolutions, spec.Resolution) {
		return "unsupported_resolution", fmt.Sprintf("account does not support resolution %q", spec.Resolution)
	}
	if capSet.MaxDurationSec > 0 && spec.DurationSec > capSet.MaxDurationSec {
		return "duration_exceeds_limit", fmt.Sprintf("duration_sec %d exceeds max_duration_sec %d", spec.DurationSec, capSet.MaxDurationSec)
	}
	if maxRefs := capSet.MaxReferencesForKind(spec.Kind); maxRefs > 0 && len(spec.ReferenceIDs) > maxRefs {
		return "too_many_references", fmt.Sprintf("reference_ids count %d exceeds max_references %d", len(spec.ReferenceIDs), maxRefs)
	}
	if acc.Capabilities.SupportsRelax && (!spec.AllowRelax || spec.RouteMode == domain.RouteSmartFast) {
		for _, b := range acc.Buckets {
			if b.Kind == domain.BucketRelaxFree {
				return "relax_not_allowed", "fast quota exhausted and relax queue is disabled for this request"
			}
		}
	}
	return "insufficient_quota", "no eligible credit bucket with remaining allowance"
}
