package kling

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

type work struct {
	Status        string `json:"status"`
	ContentType   string `json:"contentType"`
	URL           string `json:"url"`
	WatermarkFree string `json:"urlWithoutWatermark"`
}

type queryResponse struct {
	GenerationID string `json:"generationId"`
	LegacyID     string `json:"generation_id"`
	Status       string `json:"status"`
	Works        []work `json:"works"`
}

func (p *Provider) Reconcile(ctx context.Context, account, key string) (adapter.UpstreamStatus, error) {
	c, err := p.account(account)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	record, err := p.journal.Lookup(ctx, c.region, account, key)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) || errors.Is(err, ErrJournalAffinity) {
			return adapter.UpstreamStatus{}, errors.Join(ErrSubmitUncertain, err)
		}
		return adapter.UpstreamStatus{}, err
	}
	args, err := record.QueryArgs()
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	return c.query(ctx, account, args, record.Credits)
}

func (p *Provider) Poll(ctx context.Context, r adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	c, err := p.account(r.AccountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	site, id, ok := strings.Cut(r.UpstreamJobID, ":")
	if !ok || r.Provider != ProviderName || site != string(c.region) || strings.TrimSpace(id) == "" {
		return adapter.UpstreamStatus{}, ErrJournalAffinity
	}
	args := map[string]any{"generationId": id}
	if r.TaskTraceID != "" {
		args["taskTraceId"] = r.TaskTraceID
	}
	var cost *float64
	if r.CreditCostKnown {
		cost = &r.CreditCost
	}
	return c.query(ctx, r.AccountID, args, cost)
}

func (c accountClient) query(ctx context.Context, account string, args map[string]any, cost *float64) (adapter.UpstreamStatus, error) {
	var empty adapter.UpstreamStatus
	if c.region != RegionCN {
		return empty, ErrJournalAffinity
	}
	b, err := c.accessFor(ctx, account, "generation.read")
	if err != nil {
		return empty, err
	}
	raw, err := c.mcp.CallTool(ctx, account, b.AccessToken, "query_tasks", args)
	if err != nil {
		return empty, err
	}
	var r queryResponse
	if err := json.Unmarshal(raw, &r); err != nil || (r.GenerationID == "" && r.LegacyID == "") ||
		(r.GenerationID != "" && r.GenerationID != args["generationId"]) || (r.LegacyID != "" && r.LegacyID != args["generationId"]) {
		return empty, errors.New("kling: invalid query_tasks response or mismatched generation ID")
	}
	return c.status(r, cost)
}

func (c accountClient) status(r queryResponse, cost *float64) (adapter.UpstreamStatus, error) {
	var status adapter.UpstreamStatus
	if cost != nil {
		status.CreditCostKnown = true
		status.CreditCost = *cost
	}
	switch strings.ToLower(r.Status) {
	case "submitted", "pending", "queuing", "queueing":
		status.Phase = domain.PhaseQueued
	case "processing", "running":
		status.Phase = domain.PhaseRunning
	case "succeed", "succeeded", "success", "completed", "partial_completed":
		for _, item := range r.Works {
			if strings.EqualFold(r.Status, "partial_completed") && strings.EqualFold(item.Status, "failed") {
				continue
			}
			raw, valid := item.resultURL(c.region, c.watermarkFree)
			if !valid || (item.ContentType != "image" && item.ContentType != "video") {
				return adapter.UpstreamStatus{}, errors.New("kling: missing or untrusted work URL")
			}
			status.MediaURLs = append(status.MediaURLs, raw)
		}
		if len(status.MediaURLs) == 0 {
			return adapter.UpstreamStatus{}, errors.New("kling: no works for completed task")
		}
		status.Phase = domain.PhaseSucceeded
		status.Progress = 100
	case "failed", "fail", "error", "rejected":
		status.Phase = domain.PhaseFailed
		status.ErrorCode = "kling_generation_failed"
		status.ErrorText = "Kling reported a failed generation"
	case "canceled", "cancelled":
		status.Phase = domain.PhaseCanceled
	default:
		return adapter.UpstreamStatus{}, errors.New("kling: unrecognized task status")
	}
	return status, nil
}
