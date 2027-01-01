package kling

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

type work struct {
	CanUpscaleFinal bool        `json:"canUpscaleFinal"`
	SampleInfo      *sampleInfo `json:"sampleInfo"`
	WorkRef         string      `json:"workRef"`
	Status          string      `json:"status"`
	ContentType     string      `json:"contentType"`
	URL             string      `json:"url"`
	WatermarkFree   string      `json:"urlWithoutWatermark"`
	AudioMP3        string      `json:"audio_mp3"`
	AudioWAV        string      `json:"audio_wav"`
}

type queryResponse struct {
	GenerationID string `json:"generationId"`
	LegacyID     string `json:"generation_id"`
	Status       string `json:"status"`
	Works        []work `json:"works"`
}

func (p *Provider) Reconcile(ctx context.Context, account, key string) (adapter.UpstreamStatus, error) {
	receipt, err := p.RestoreReceipt(ctx, account, key, nil)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	return p.Poll(ctx, receipt)
}

// RestoreReceipt 在联网前恢复任务编号和实扣。只有原账号有权使用回执查询作品。
func (p *Provider) RestoreReceipt(ctx context.Context, account, key string, saved *adapter.UpstreamReceipt) (adapter.UpstreamReceipt, error) {
	var empty adapter.UpstreamReceipt
	c, err := p.account(account)
	if err != nil {
		return empty, err
	}
	if saved != nil && (saved.AccountID != account || saved.Provider != ProviderName ||
		!strings.HasPrefix(saved.UpstreamJobID, string(c.region)+":")) {
		return empty, ErrJournalAffinity
	}
	if saved != nil && key == "" {
		return *saved, nil
	}
	record, err := p.journal.Lookup(ctx, c.region, account, key)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return empty, err
	}
	if record.State != JournalSubmitted {
		if saved == nil {
			return empty, ErrSubmitUncertain
		}
		if err == nil && (record.TaskTraceID.String() != saved.TaskTraceID || record.BindingID != saved.BindingID) {
			return empty, ErrJournalAffinity
		}
		return *saved, nil
	}
	return record.receipt(c.region, account, saved)
}

func (record JournalRecord) receipt(region Region, account string, saved *adapter.UpstreamReceipt) (adapter.UpstreamReceipt, error) {
	r := adapter.UpstreamReceipt{
		MediaKind: outputKind(record.ToolName), SubmittedAt: record.UpdatedAt,
		Provider: ProviderName, AccountID: account, BindingID: record.BindingID,
		UpstreamJobID: string(region) + ":" + record.GenerationID, TaskTraceID: record.TaskTraceID.String(),
	}
	if record.Credits != nil {
		r.CreditCostKnown = true
		r.CreditCost = *record.Credits
	}
	if saved != nil {
		if saved.UpstreamJobID != r.UpstreamJobID ||
			(saved.MediaKind != "" && saved.MediaKind != r.MediaKind) ||
			(saved.TaskTraceID != "" && saved.TaskTraceID != r.TaskTraceID) ||
			(saved.BindingID != "" && saved.BindingID != r.BindingID) {
			return adapter.UpstreamReceipt{}, ErrJournalAffinity
		}
		if saved.CreditCostKnown {
			if r.CreditCostKnown && r.CreditCost != saved.CreditCost {
				return adapter.UpstreamReceipt{}, ErrJournalConflict
			}
			r.CreditCost, r.CreditCostKnown = saved.CreditCost, true
		}
	}
	return r, nil
}

func (p *Provider) Poll(ctx context.Context, r adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	c, err := p.account(r.AccountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	site, id, ok := strings.Cut(r.UpstreamJobID, ":")
	if !ok || r.Provider != ProviderName || site != string(c.region) || strings.TrimSpace(id) == "" || r.BindingID == "" {
		return adapter.UpstreamStatus{}, ErrJournalAffinity
	}
	args := map[string]any{"generationId": id}
	if r.TaskTraceID != "" {
		args["taskTraceId"] = r.TaskTraceID
	}
	status, err := c.query(ctx, r, args)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	switch status.Phase {
	case domain.PhaseSucceeded, domain.PhaseFailed, domain.PhaseCanceled:
		status.Accounting, err = p.finishAccounting(ctx, c.region, r, status.Phase)
		if err != nil {
			log.Printf("kling: accounting storage failed (%T), upstream status preserved", err)
			status.Accounting = pendingReview(accountingReasonStore)
		}
		if r.CreditCostKnown {
			status.Accounting = domain.OfficialCredits(r.CreditCost)
		}
	}
	return status, nil
}

func (c accountClient) query(ctx context.Context, receipt adapter.UpstreamReceipt, args map[string]any) (adapter.UpstreamStatus, error) {
	var empty adapter.UpstreamStatus
	account, binding := receipt.AccountID, receipt.BindingID
	if c.binding != "" && binding != c.binding {
		return empty, ErrJournalAffinity
	}
	b, err := c.accessFor(ctx, account, "generation.read")
	if err != nil {
		if errors.Is(err, mcpclient.ErrTokenMissing) || errors.Is(err, mcpclient.ErrTokenExpired) {
			return empty, errors.Join(adapter.ErrOriginalLoginRequired, err)
		}
		return empty, err
	}
	if binding != c.store.BindingID(c.prefix, b.Subject) {
		return empty, ErrJournalAffinity
	}
	if err := waitFirstPoll(ctx, receipt); err != nil {
		return empty, err
	}
	r, err := b.queryTask(ctx, account, args)
	if err != nil {
		return empty, err
	}
	return c.status(r, receipt)
}

func (b authorization) queryTask(ctx context.Context, account string, args map[string]any) (queryResponse, error) {
	var empty queryResponse
	raw, err := b.remote.CallTool(ctx, account, b.AccessToken, "query_tasks", args)
	if err != nil {
		var h *mcpclient.HTTPError
		if errors.As(err, &h) && (h.StatusCode == 401 || h.StatusCode == 403) {
			return empty, errors.Join(adapter.ErrOriginalLoginRequired, err)
		}
		return empty, err
	}
	var r queryResponse
	if err := json.Unmarshal(raw, &r); err != nil || (r.GenerationID == "" && r.LegacyID == "") ||
		(r.GenerationID != "" && r.GenerationID != args["generationId"]) || (r.LegacyID != "" && r.LegacyID != args["generationId"]) {
		return empty, errors.New("kling: invalid query_tasks response or mismatched generation ID")
	}
	return r, nil
}

// 先核验原账号，再按回执时间等待。恢复历史任务不会重置等待时间。
func waitFirstPoll(ctx context.Context, r adapter.UpstreamReceipt) error {
	delay := time.Until(r.SubmittedAt.Add(minPollInterval(r.MediaKind)))
	if delay <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func taskPhase(status string) (domain.JobPhase, error) {
	switch strings.ToLower(status) {
	case "submitted", "pending", "queuing", "queueing":
		return domain.PhaseQueued, nil
	case "processing", "running":
		return domain.PhaseRunning, nil
	case "succeed", "succeeded", "success", "completed", "partial_completed":
		return domain.PhaseSucceeded, nil
	case "failed", "fail", "error", "rejected":
		return domain.PhaseFailed, nil
	case "canceled", "cancelled":
		return domain.PhaseCanceled, nil
	default:
		return "", errors.New("kling: unrecognized task status")
	}
}

func (c accountClient) status(r queryResponse, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	var status adapter.UpstreamStatus
	phase, err := taskPhase(r.Status)
	if err != nil {
		return status, err
	}
	status.Phase = phase
	if receipt.CreditCostKnown {
		status.CreditCostKnown = true
		status.CreditCost = receipt.CreditCost
	}
	switch phase {
	case domain.PhaseSucceeded:
		if receipt.MediaKind == domain.MediaAudio && len(r.Works) != 1 {
			return adapter.UpstreamStatus{}, errors.New("kling: expected one mixed audio work")
		}
		for _, item := range r.Works {
			if strings.EqualFold(r.Status, "partial_completed") && strings.EqualFold(item.Status, "failed") {
				continue
			}
			// 旧回执可能缺少媒体类型，旧版只支持图片和视频。
			kind := domain.MediaKind(item.ContentType)
			if (receipt.MediaKind != "" || kind == domain.MediaAudio) && kind != receipt.MediaKind {
				return adapter.UpstreamStatus{}, errors.New("kling: work type does not match submitted task")
			}
			raw, valid := item.resultURL(c.region, c.watermarkFree, c.extraMediaDomains)
			if !valid {
				return adapter.UpstreamStatus{}, errors.New("kling: missing or untrusted work URL")
			}
			status.MediaURLs = append(status.MediaURLs, raw)
		}
		if len(status.MediaURLs) == 0 {
			return adapter.UpstreamStatus{}, errors.New("kling: no works for completed task")
		}
		status.Progress = 100
	case domain.PhaseFailed:
		status.ErrorCode = "kling_generation_failed"
		status.ErrorText = "Kling reported a failed generation"
	}
	return status, nil
}
