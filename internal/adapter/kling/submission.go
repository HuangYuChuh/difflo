package kling

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

const insufficientCredits = "TASK.PointNotEnough"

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
	raw, text, callErr := b.remote.CallSubmission(ctx, task.account, b.AccessToken, task.tool, task.payload)
	if len(text) != 0 {
		response, err := combineSubmit(text, raw)
		return s.finish(ctx, response, err)
	}
	return s.Finish(ctx, raw, callErr)
}

// 仅根据可灵明确返回的字段判定扣费。解析费用失败不应丢掉任务编号。
type submitResponse struct {
	GenerationID string          `json:"generationId"`
	LegacyID     string          `json:"generation_id"`
	Cost         json.RawMessage `json:"creditsConsumed"`
	LegacyCost   json.RawMessage `json:"credits_consumed"`
	Retryable    *bool           `json:"retryable"`
	Status       string          `json:"status"`
	Code         string          `json:"code"`
	ErrorCode    string          `json:"errorCode"`
	Message      string          `json:"message"`
}

func (r submitResponse) cost() (*float64, error) {
	var cost *float64
	for _, raw := range []json.RawMessage{r.Cost, r.LegacyCost} {
		if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			continue
		}
		var n float64
		if err := json.Unmarshal(raw, &n); err != nil || math.IsInf(n, 0) || n < 0 {
			return nil, errors.New("kling: invalid creditsConsumed")
		}
		if cost != nil && *cost != n {
			return nil, errors.New("kling: inconsistent creditsConsumed")
		}
		cost = &n
	}
	return cost, nil
}

func (r submitResponse) rejectedForCredits() bool {
	if r.GenerationID != "" || r.LegacyID != "" || r.Status != "" || (r.Retryable != nil && !*r.Retryable) ||
		strings.Contains(strings.ToLower(r.Message), "service is temporarily unavailable") || strings.Contains(r.Message, "服务暂时不可用") {
		return false
	}
	cost, err := r.cost()
	if err != nil || (cost != nil && *cost != 0) {
		return false
	}
	if r.Code == "" && r.ErrorCode == "" {
		return strings.TrimSpace(r.Message) == insufficientCredits
	}
	return (r.Code == "" || r.Code == insufficientCredits) && (r.ErrorCode == "" || r.ErrorCode == insufficientCredits)
}

func decodeSubmit(raw []byte, callErr error) (submitResponse, error) {
	var r submitResponse
	if callErr != nil {
		var rpc *mcpclient.RPCError
		if !errors.As(callErr, &rpc) || !rpc.IsTool {
			return r, callErr
		}
		raw = []byte(strings.TrimSpace(rpc.Message))
		if len(rpc.StructuredContent) > 0 {
			return combineSubmit(raw, rpc.StructuredContent)
		}
		return decodeToolMessage(raw)
	}
	err := json.Unmarshal(raw, &r)
	return r, err
}

func decodeToolMessage(text []byte) (submitResponse, error) {
	if string(text) == insufficientCredits {
		return submitResponse{Message: insufficientCredits}, nil
	}
	return decodeSubmit(text, nil)
}

// 两份证据必须一致才能允许换号。任一份返回任务编号时优先保留查询能力。
func combineSubmit(text, structured []byte) (submitResponse, error) {
	a, aErr := decodeToolMessage(text)
	b, bErr := decodeSubmit(structured, nil)
	var id string
	for _, v := range []string{a.GenerationID, a.LegacyID, b.GenerationID, b.LegacyID} {
		if v == "" {
			continue
		}
		if id != "" && id != v {
			return submitResponse{}, ErrSubmitUncertain
		}
		id = v
	}
	if id == "" {
		if aErr == nil && bErr == nil && a.rejectedForCredits() && b.rejectedForCredits() {
			return b, nil
		}
		return submitResponse{}, ErrSubmitUncertain
	}
	return mergeReceipt(id, a, b)
}

func mergeReceipt(id string, a, b submitResponse) (submitResponse, error) {
	out := submitResponse{GenerationID: id}
	x, xErr := a.cost()
	y, yErr := b.cost()
	if xErr != nil || yErr != nil || (x != nil && y != nil && *x != *y) {
		return out, errors.New("kling: conflicting charge evidence")
	}
	if x == nil {
		x = y
	}
	if x == nil {
		return out, nil
	}
	var err error
	out.Cost, err = json.Marshal(*x)
	return out, err
}

// Finish 持久化回执后才向引擎确认成功。查询和写入都只能使用原账号。
func (s *Submission) Finish(ctx context.Context, raw []byte, callErr error) (adapter.UpstreamReceipt, error) {
	r, parseErr := decodeSubmit(raw, callErr)
	return s.finish(ctx, r, parseErr)
}

func (s *Submission) finish(ctx context.Context, r submitResponse, parseErr error) (adapter.UpstreamReceipt, error) {
	id := strings.TrimSpace(r.GenerationID)
	if id == "" {
		id = strings.TrimSpace(r.LegacyID)
	} else if r.LegacyID != "" && r.LegacyID != id {
		return adapter.UpstreamReceipt{}, errors.Join(ErrSubmitUncertain, s.MarkUncertain(ctx))
	}
	if id == "" {
		if parseErr == nil && r.rejectedForCredits() {
			if err := s.ReleaseRejected(ctx, adapter.ErrSubmitRejectedBeforeCommit); err != nil {
				return adapter.UpstreamReceipt{}, err
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w: %s", adapter.ErrSubmitRejectedBeforeCommit, adapter.ErrCandidateIneligible, insufficientCredits)
		}
		return adapter.UpstreamReceipt{}, errors.Join(ErrSubmitUncertain, s.MarkUncertain(ctx))
	}
	cost, costErr := r.cost()
	conflict := costErr != nil || (cost == nil && parseErr != nil)
	receipt := adapter.UpstreamReceipt{
		MediaKind: outputKind(s.tool), SubmittedAt: time.Now().UTC().Truncate(time.Millisecond),
		Provider: ProviderName, AccountID: s.account, TaskTraceID: s.trace.String(),
		UpstreamJobID: string(s.region) + ":" + id, BindingID: s.binding,
	}
	if cost != nil {
		receipt.CreditCost = *cost
		receipt.CreditCostKnown = true
	}
	return receipt, errors.Join(s.markSubmitted(ctx, id, cost, conflict, receipt.SubmittedAt), costErr, parseErr)
}
