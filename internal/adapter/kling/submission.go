package kling

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"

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
	s, err := p.journal.claim(ctx, c.region, task.account, task.key, task.tool, task.model, task.trace)
	if err != nil {
		return empty, err
	}
	raw, callErr := c.mcp.CallTool(ctx, task.account, b.AccessToken, task.tool, task.payload)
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
	if len(r.Cost) == 0 {
		r.Cost = r.LegacyCost
	} else if len(r.LegacyCost) != 0 && !bytes.Equal(r.Cost, r.LegacyCost) {
		return nil, errors.New("kling: inconsistent creditsConsumed")
	}
	if len(r.Cost) == 0 || bytes.Equal(r.Cost, []byte("null")) {
		return nil, nil
	}
	var n float64
	if err := json.Unmarshal(r.Cost, &n); err != nil || math.IsInf(n, 0) || n < 0 {
		return nil, errors.New("kling: invalid creditsConsumed")
	}
	return &n, nil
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
		if string(raw) == insufficientCredits {
			r.Message = insufficientCredits
			return r, nil
		}
	}
	err := json.Unmarshal(raw, &r)
	return r, err
}

// Finish 持久化回执后才向引擎确认成功。查询和写入都只能使用原账号。
func (s *Submission) Finish(ctx context.Context, raw []byte, callErr error) (adapter.UpstreamReceipt, error) {
	r, parseErr := decodeSubmit(raw, callErr)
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
	receipt := adapter.UpstreamReceipt{
		Provider: ProviderName, AccountID: s.account, TaskTraceID: s.trace.String(),
		UpstreamJobID: string(s.region) + ":" + id,
	}
	if cost != nil {
		receipt.CreditCost = *cost
		receipt.CreditCostKnown = true
	}
	return receipt, errors.Join(s.MarkSubmitted(ctx, id, cost), costErr, parseErr)
}
