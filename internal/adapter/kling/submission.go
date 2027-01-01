package kling

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	insufficientCredits  = "TASK.PointNotEnough"
	jsonRPCInvalidParams = -32602
)

type preCommitRateLimitError struct {
	detail string
}

func (e *preCommitRateLimitError) Error() string {
	if e == nil || strings.TrimSpace(e.detail) == "" {
		return "kling pre-commit rate limited"
	}
	return "kling pre-commit rate limited: " + vault.Redact(strings.TrimSpace(e.detail))
}

func (*preCommitRateLimitError) IsTransientThrottle() bool { return true }
func (*preCommitRateLimitError) ErrorCode() string         { return "rate_limited" }

func (p *Provider) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	var empty adapter.UpstreamReceipt
	task, ok := prepared.Params["task"].(preparedTask)
	if !ok || prepared.Provider != ProviderName || prepared.AccountID != task.account || task.payload == nil {
		return empty, errors.New("kling: invalid prepared task or account")
	}
	c, err := p.account(task.account)
	if err != nil {
		return empty, err
	}
	b, err := c.access(ctx, task.account)
	if err != nil {
		return empty, err
	}
	if task.resource != b.Resource || task.binding == "" || task.binding != c.binding || task.binding != c.store.BindingID(c.prefix, b.Subject) {
		return empty, ErrJournalAffinity
	}
	s, err := p.journal.claimWithBalance(ctx, c.region, task.account, task.key, task.tool, task.model, task.trace, task.binding, task.before)
	if err != nil {
		return empty, err
	}
	s.onInvalidate = func() { c.invalidateCache(task.account) }
	raw, text, callErr := b.remote.CallSubmission(ctx, task.account, b.AccessToken, task.tool, task.payload)
	return s.finishWithText(ctx, raw, text, callErr)
}

// Finish 持久化回执后才向引擎确认成功。查询和写入都只能使用原账号。
func (s *Submission) Finish(ctx context.Context, raw []byte, callErr error) (adapter.UpstreamReceipt, error) {
	return s.finishWithText(ctx, raw, nil, callErr)
}

func (s *Submission) finishWithText(ctx context.Context, raw, text []byte, callErr error) (adapter.UpstreamReceipt, error) {
	outcome := classifySubmission(raw, text, callErr)
	switch outcome.kind {
	case outcomeCommitted:
		receipt := adapter.UpstreamReceipt{
			MediaKind:     outputKind(s.tool),
			SubmittedAt:   time.Now().UTC().Truncate(time.Millisecond),
			Provider:      ProviderName,
			AccountID:     s.account,
			TaskTraceID:   s.trace.String(),
			UpstreamJobID: string(s.region) + ":" + outcome.generationID,
			BindingID:     s.binding,
		}
		if outcome.cost != nil {
			receipt.CreditCost = *outcome.cost
			receipt.CreditCostKnown = true
		}
		return receipt, s.markSubmitted(ctx, outcome.generationID, outcome.cost, outcome.costConflict, receipt.SubmittedAt)

	case outcomePreCommitRejected:
		if err := s.ReleaseRejected(ctx, adapter.ErrSubmitRejectedBeforeCommit); err != nil {
			return adapter.UpstreamReceipt{}, err
		}
		detail := vault.Redact(strings.TrimSpace(outcome.detail))
		switch outcome.reject {
		case rejectInsufficientCredits:
			if detail == "" {
				detail = insufficientCredits
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %s", adapter.ErrSubmitRejectedBeforeCommit, adapter.ErrCandidateIneligible, detail)
		case rejectUnauthorized:
			if s.onInvalidate != nil {
				s.onInvalidate()
			}
			if detail == "" {
				detail = "kling unauthorized before task creation"
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %s", adapter.ErrSubmitRejectedBeforeCommit, adapter.ErrCandidateIneligible, detail)
		case rejectEntitlement:
			if s.onInvalidate != nil {
				s.onInvalidate()
			}
			if detail == "" {
				detail = "kling account entitlement rejected before task creation"
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %s", adapter.ErrSubmitRejectedBeforeCommit, adapter.ErrCandidateIneligible, detail)
		case rejectRateLimited:
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitRejectedBeforeCommit, &preCommitRateLimitError{detail: detail})
		case rejectInvalidParams:
			if detail == "" {
				detail = "kling invalid parameters rejected before task creation"
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %s", adapter.ErrSubmitRejectedBeforeCommit, adapter.ErrInvalidSpec, detail)
		default:
			return adapter.UpstreamReceipt{}, errors.Join(ErrSubmitUncertain, s.MarkUncertain(ctx))
		}

	default:
		return adapter.UpstreamReceipt{}, errors.Join(ErrSubmitUncertain, s.MarkUncertain(ctx))
	}
}

type submissionOutcomeKind uint8

const (
	outcomeUncertain submissionOutcomeKind = iota
	outcomeCommitted
	outcomePreCommitRejected
)

type preCommitRejectKind uint8

const (
	rejectNone preCommitRejectKind = iota
	rejectInsufficientCredits
	rejectUnauthorized
	rejectEntitlement
	rejectRateLimited
	rejectInvalidParams
)

type submitOutcome struct {
	kind         submissionOutcomeKind
	generationID string
	cost         *float64
	costConflict bool
	reject       preCommitRejectKind
	detail       string
}

type payloadEvidence struct {
	isJSON              bool
	malformedJSON       bool
	taskIDs             []string
	idMalformed         bool
	costs               []float64
	costMalformed       bool
	hasTaskStatus       bool
	tempUnavailable     bool
	ambiguousTextSignal bool
	codes               []string
	messages            []string
	plainText           string
}

func (p *payloadEvidence) addTaskID(id string) {
	if !slices.Contains(p.taskIDs, id) {
		p.taskIDs = append(p.taskIDs, id)
	}
}

func (p *payloadEvidence) addCode(code string) {
	clean := strings.TrimSpace(code)
	if clean != "" && !slices.Contains(p.codes, clean) {
		p.codes = append(p.codes, clean)
	}
}

func (p *payloadEvidence) addMessage(msg string) {
	clean := strings.TrimSpace(msg)
	if clean == "" {
		return
	}
	if isTempUnavailableText(clean) {
		p.tempUnavailable = true
	}
	if containsTaskOrChargeKeyword(clean) {
		p.ambiguousTextSignal = true
	}
	if !slices.Contains(p.messages, clean) {
		p.messages = append(p.messages, clean)
	}
}

func classifySubmission(raw, text []byte, callErr error) submitOutcome {
	if callErr != nil {
		var httpErr *mcpclient.HTTPError
		if errors.As(callErr, &httpErr) && httpErr != nil {
			var parts []payloadEvidence
			if body := bytes.TrimSpace([]byte(httpErr.Body)); len(body) > 0 {
				parts = append(parts, inspectPayloadBytes(body))
			}
			return evaluateEvidence(parts, httpErr.StatusCode, 0, false, true)
		}

		var rpcErr *mcpclient.RPCError
		if errors.As(callErr, &rpcErr) && rpcErr != nil {
			var parts []payloadEvidence
			if msg := bytes.TrimSpace([]byte(rpcErr.Message)); len(msg) > 0 {
				parts = append(parts, inspectPayloadBytes(msg))
			}
			if sc := bytes.TrimSpace(rpcErr.StructuredContent); len(sc) > 0 {
				parts = append(parts, inspectPayloadBytes(sc))
			}
			return evaluateEvidence(parts, 0, rpcErr.Code, rpcErr.IsTool, true)
		}

		return submitOutcome{kind: outcomeUncertain}
	}

	var parts []payloadEvidence
	if t := bytes.TrimSpace(text); len(t) > 0 {
		parts = append(parts, inspectPayloadBytes(t))
	}
	if r := bytes.TrimSpace(raw); len(r) > 0 {
		parts = append(parts, inspectPayloadBytes(r))
	}
	if len(parts) == 0 {
		return submitOutcome{kind: outcomeUncertain}
	}
	return evaluateEvidence(parts, 0, 0, false, false)
}

func evaluateEvidence(parts []payloadEvidence, httpStatus int, rpcCode int, isToolErr bool, fromCallErr bool) submitOutcome {
	var (
		allIDs        []string
		idMalformed   bool
		allCosts      []float64
		costMalformed bool
		anyMalformed  bool
		hasStatus     bool
		tempUnavail   bool
		ambiguousText bool
	)

	for _, p := range parts {
		for _, id := range p.taskIDs {
			if !slices.Contains(allIDs, id) {
				allIDs = append(allIDs, id)
			}
		}
		idMalformed = idMalformed || p.idMalformed
		allCosts = append(allCosts, p.costs...)
		costMalformed = costMalformed || p.costMalformed
		anyMalformed = anyMalformed || p.malformedJSON
		hasStatus = hasStatus || p.hasTaskStatus
		tempUnavail = tempUnavail || p.tempUnavailable
		ambiguousText = ambiguousText || p.ambiguousTextSignal
	}

	if len(allIDs) > 1 {
		return submitOutcome{kind: outcomeUncertain}
	}
	if len(allIDs) == 1 {
		if idMalformed {
			return submitOutcome{kind: outcomeUncertain}
		}
		cost, conflict := mergeCosts(allCosts, costMalformed, anyMalformed)
		return submitOutcome{
			kind:         outcomeCommitted,
			generationID: allIDs[0],
			cost:         cost,
			costConflict: conflict,
		}
	}

	if idMalformed || costMalformed || anyMalformed || hasStatus || tempUnavail || ambiguousText {
		return submitOutcome{kind: outcomeUncertain}
	}
	for _, c := range allCosts {
		if c != 0 {
			return submitOutcome{kind: outcomeUncertain}
		}
	}

	if httpStatus != 0 {
		switch httpStatus {
		case http.StatusUnauthorized:
			if hasConflictingCode(parts, rejectUnauthorized) {
				return submitOutcome{kind: outcomeUncertain}
			}
			return submitOutcome{kind: outcomePreCommitRejected, reject: rejectUnauthorized, detail: fmt.Sprintf("HTTP %d unauthorized", httpStatus)}
		case http.StatusForbidden:
			if hasConflictingCode(parts, rejectEntitlement) {
				return submitOutcome{kind: outcomeUncertain}
			}
			return submitOutcome{kind: outcomePreCommitRejected, reject: rejectEntitlement, detail: fmt.Sprintf("HTTP %d forbidden", httpStatus)}
		case http.StatusTooManyRequests:
			if hasConflictingCode(parts, rejectRateLimited) {
				return submitOutcome{kind: outcomeUncertain}
			}
			return submitOutcome{kind: outcomePreCommitRejected, reject: rejectRateLimited, detail: fmt.Sprintf("HTTP %d too many requests", httpStatus)}
		default:
			return submitOutcome{kind: outcomeUncertain}
		}
	}

	if rpcCode != 0 && !isToolErr {
		if rpcCode == jsonRPCInvalidParams && !hasConflictingCode(parts, rejectInvalidParams) {
			return submitOutcome{
				kind:   outcomePreCommitRejected,
				reject: rejectInvalidParams,
				detail: summarizeEvidenceDetail(parts, "JSON-RPC -32602 invalid params"),
			}
		}
		return submitOutcome{kind: outcomeUncertain}
	}

	if len(parts) == 0 {
		return submitOutcome{kind: outcomeUncertain}
	}

	var agreed preCommitRejectKind
	for _, p := range parts {
		kind := classifyPartRejection(p, rpcCode, isToolErr || fromCallErr)
		if kind == rejectNone {
			return submitOutcome{kind: outcomeUncertain}
		}
		if agreed != rejectNone && agreed != kind {
			return submitOutcome{kind: outcomeUncertain}
		}
		agreed = kind
	}

	return submitOutcome{
		kind:   outcomePreCommitRejected,
		reject: agreed,
		detail: summarizeEvidenceDetail(parts, ""),
	}
}

func mergeCosts(costs []float64, costMalformed bool, anyMalformed bool) (*float64, bool) {
	if costMalformed {
		return nil, true
	}
	if len(costs) == 0 {
		return nil, anyMalformed
	}
	first := costs[0]
	for _, c := range costs[1:] {
		if c != first {
			return nil, true
		}
	}
	return &first, false
}

func summarizeEvidenceDetail(parts []payloadEvidence, fallback string) string {
	for _, p := range parts {
		if len(p.codes) > 0 && len(p.messages) > 0 {
			return p.codes[0] + ": " + p.messages[0]
		}
		if len(p.codes) > 0 {
			return p.codes[0]
		}
		if len(p.messages) > 0 {
			return p.messages[0]
		}
		if p.plainText != "" {
			return p.plainText
		}
	}
	return fallback
}

func inspectPayloadBytes(data []byte) payloadEvidence {
	var ev payloadEvidence
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return ev
	}
	if trimmed[0] != '{' && trimmed[0] != '[' {
		txt := string(trimmed)
		ev.plainText = txt
		if isTempUnavailableText(txt) {
			ev.tempUnavailable = true
		}
		if containsTaskOrChargeKeyword(txt) {
			ev.ambiguousTextSignal = true
		}
		return ev
	}

	ev.isJSON = true
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var root any
	if err := dec.Decode(&root); err != nil {
		ev.malformedJSON = true
		rawTxt := string(trimmed)
		if isTempUnavailableText(rawTxt) {
			ev.tempUnavailable = true
		}
		if containsTaskOrChargeKeyword(rawTxt) {
			ev.ambiguousTextSignal = true
		}
		return ev
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		ev.malformedJSON = true
		return ev
	}

	obj, ok := root.(map[string]any)
	if !ok {
		ev.malformedJSON = true
		return ev
	}
	walkSubmissionJSON(obj, &ev, 0)
	return ev
}

func hasConflictingCode(parts []payloadEvidence, expected preCommitRejectKind) bool {
	for _, p := range parts {
		for _, rawCode := range p.codes {
			if classifyRejectionCode(rawCode) != expected {
				return true
			}
		}
	}
	return false
}

func walkSubmissionJSON(node any, ev *payloadEvidence, depth int) {
	if node == nil {
		return
	}
	if depth > 16 {
		ev.malformedJSON = true
		return
	}
	switch v := node.(type) {
	case string:
		if isTempUnavailableText(v) {
			ev.tempUnavailable = true
		}
		if containsTaskOrChargeKeyword(v) {
			ev.ambiguousTextSignal = true
		}
	case map[string]any:
		for key, val := range v {
			switch key {
			case "generationId", "generation_id", "taskId", "task_id":
				if val == nil {
					continue
				}
				s, ok := val.(string)
				if !ok {
					ev.idMalformed = true
					continue
				}
				clean := strings.TrimSpace(s)
				if clean == "" {
					if s != "" {
						ev.idMalformed = true
					}
					continue
				}
				if clean != s || strings.IndexFunc(clean, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
					ev.idMalformed = true
					continue
				}
				ev.addTaskID(clean)

			case "creditsConsumed", "credits_consumed":
				if val == nil {
					continue
				}
				num, ok := val.(json.Number)
				if !ok {
					ev.costMalformed = true
					continue
				}
				n, err := num.Float64()
				if err != nil || math.IsNaN(n) || math.IsInf(n, 0) || n < 0 {
					ev.costMalformed = true
					continue
				}
				ev.costs = append(ev.costs, n)

			case "status":
				if depth == 0 && val != nil {
					if s, ok := val.(string); !ok || strings.TrimSpace(s) != "" {
						ev.hasTaskStatus = true
					}
				}

			case "code", "errorCode", "error_code":
				if code, ok := extractCodeValue(val); ok {
					ev.addCode(code)
				}

			case "message", "msg", "detail", "error_description":
				if s, ok := val.(string); ok {
					ev.addMessage(s)
				} else {
					walkSubmissionJSON(val, ev, depth+1)
				}

			case "error":
				switch errVal := val.(type) {
				case string:
					ev.addMessage(errVal)
				default:
					walkSubmissionJSON(errVal, ev, depth+1)
				}

			default:
				walkSubmissionJSON(val, ev, depth+1)
			}
		}
	case []any:
		for _, item := range v {
			walkSubmissionJSON(item, ev, depth+1)
		}
	}
}

func extractCodeValue(val any) (string, bool) {
	switch c := val.(type) {
	case string:
		trimmed := strings.TrimSpace(c)
		return trimmed, trimmed != ""
	case json.Number:
		trimmed := strings.TrimSpace(c.String())
		return trimmed, trimmed != ""
	default:
		return "", false
	}
}

func isTempUnavailableText(s string) bool {
	lower := strings.ToLower(s)
	return strings.Contains(lower, "service is temporarily unavailable") || strings.Contains(s, "服务暂时不可用")
}

func containsTaskOrChargeKeyword(s string) bool {
	lower := strings.ToLower(s)
	for _, token := range []string{
		"generationid",
		"generation_id",
		"taskid",
		"task_id",
		"creditsconsumed",
		"credits_consumed",
	} {
		if strings.Contains(lower, token) {
			return true
		}
	}
	return false
}

func classifyPartRejection(p payloadEvidence, rpcCode int, isErrorContext bool) preCommitRejectKind {
	if p.isJSON {
		if len(p.codes) > 0 {
			var codeKind preCommitRejectKind
			for _, rawCode := range p.codes {
				k := classifyRejectionCode(rawCode)
				if k == rejectNone {
					return rejectNone
				}
				if codeKind != rejectNone && codeKind != k {
					return rejectNone
				}
				codeKind = k
			}
			return codeKind
		}
		if rpcCode == jsonRPCInvalidParams {
			return rejectInvalidParams
		}
		if len(p.messages) == 1 && strings.TrimSpace(p.messages[0]) == insufficientCredits {
			return rejectInsufficientCredits
		}
		if isErrorContext {
			for _, msg := range p.messages {
				if k := classifyExplicitErrorMessage(msg); k != rejectNone {
					return k
				}
			}
		}
		return rejectNone
	}

	txt := strings.TrimSpace(p.plainText)
	if txt == "" {
		return rejectNone
	}
	if txt == insufficientCredits || strings.HasPrefix(txt, insufficientCredits+":") || strings.HasPrefix(txt, insufficientCredits+" ") {
		return rejectInsufficientCredits
	}
	if rpcCode == jsonRPCInvalidParams {
		return rejectInvalidParams
	}
	if isErrorContext {
		return classifyExplicitErrorMessage(txt)
	}
	return rejectNone
}

func classifyRejectionCode(raw string) preCommitRejectKind {
	clean := strings.ToLower(strings.TrimSpace(raw))
	switch clean {
	case "task.pointnotenough", "point_not_enough", "insufficient_credits", "account.pointnotenough":
		return rejectInsufficientCredits

	case "-32602",
		"invalid_params",
		"invalid_param",
		"invalid_parameter",
		"invalid_parameters",
		"invalid_argument",
		"invalid_arguments",
		"validation_error",
		"schema_validation_failed",
		"param_invalid",
		"param.invalid",
		"task.invalidparam",
		"task.invalidparameter",
		"task.invalidargument":
		return rejectInvalidParams

	case "401",
		"unauthorized",
		"unauthenticated",
		"auth_failed",
		"invalid_token",
		"token_expired",
		"token_revoked",
		"auth.unauthorized",
		"auth.tokenexpired",
		"auth.invalidtoken":
		return rejectUnauthorized

	case "403",
		"forbidden",
		"permission_denied",
		"insufficient_scope",
		"entitlement_required",
		"membership_required",
		"capability_not_enabled",
		"capability_denied",
		"model_not_available",
		"model_not_allowed",
		"model_access_denied",
		"tool_not_allowed",
		"account.nopermission",
		"account.permissiondenied",
		"account.membershiprequired",
		"account.capabilitydenied",
		"account.entitlementrequired",
		"task.nopermission",
		"task.permissiondenied",
		"task.membershiprequired",
		"task.modelnotallowed",
		"task.capabilitynotenabled",
		"auth.forbidden",
		"auth.insufficientscope":
		return rejectEntitlement

	case "429",
		"too_many_requests",
		"rate_limited",
		"rate_limit_exceeded",
		"throttled",
		"task.ratelimited",
		"task.toomanyrequests",
		"account.ratelimited":
		return rejectRateLimited

	default:
		return rejectNone
	}
}

func classifyExplicitErrorMessage(msg string) preCommitRejectKind {
	clean := strings.TrimSpace(msg)
	if clean == "" {
		return rejectNone
	}
	if clean == insufficientCredits || strings.HasPrefix(clean, insufficientCredits+":") || strings.HasPrefix(clean, insufficientCredits+" ") {
		return rejectInsufficientCredits
	}
	lower := strings.ToLower(clean)

	for _, token := range []string{
		"invalid params",
		"invalid parameter",
		"invalid argument",
		"schema validation failed",
		"validation failed for parameter",
		"missing required parameter",
		"unknown parameter",
		"unsupported parameter",
	} {
		if strings.Contains(lower, token) {
			return rejectInvalidParams
		}
	}
	if strings.Contains(clean, "参数校验失败") || strings.Contains(clean, "参数非法") {
		return rejectInvalidParams
	}

	for _, token := range []string{
		"invalid access token",
		"access token expired",
		"oauth token expired",
		"token expired",
		"authentication failed",
	} {
		if strings.Contains(lower, token) {
			return rejectUnauthorized
		}
	}
	if lower == "unauthorized" || strings.Contains(clean, "鉴权失效") {
		return rejectUnauthorized
	}

	for _, token := range []string{
		"permission denied",
		"membership required",
		"entitlement required",
		"capability not enabled",
		"not authorized to access model",
		"model access denied",
		"insufficient scope",
	} {
		if strings.Contains(lower, token) {
			return rejectEntitlement
		}
	}
	if strings.Contains(clean, "权益未开通") || strings.Contains(clean, "能力未开通") || strings.Contains(clean, "会员权益") || strings.Contains(clean, "无权限使用") {
		return rejectEntitlement
	}

	for _, token := range []string{
		"too many requests",
		"rate limit exceeded",
		"rate limited",
	} {
		if strings.Contains(lower, token) {
			return rejectRateLimited
		}
	}
	if strings.Contains(clean, "请求过于频繁") || strings.Contains(clean, "触发限流") {
		return rejectRateLimited
	}

	return rejectNone
}
