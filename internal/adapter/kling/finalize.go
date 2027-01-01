package kling

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

type sampleInfo struct {
	IsSample  *bool  `json:"isSample,omitempty"`
	IsExpired *bool  `json:"isExpired"`
	ExpireTip string `json:"expireTip,omitempty"`
}

func (r queryResponse) currentDraft() (string, error) {
	if len(r.Works) != 1 || !completed(r.Status) {
		return "", errors.New("kling: expected one completed draft")
	}
	w := r.Works[0]
	info := w.SampleInfo
	if w.ContentType != "video" || (w.Status != "" && !completed(w.Status)) ||
		!w.CanUpscaleFinal || info == nil || (info.IsSample != nil && !*info.IsSample) ||
		info.IsExpired == nil || *info.IsExpired ||
		strings.TrimSpace(w.WorkRef) == "" {
		return "", errors.New("kling: draft expired or not eligible for finalization")
	}
	return w.WorkRef, nil
}

func completed(status string) bool {
	phase, err := taskPhase(status)
	return err == nil && phase == domain.PhaseSucceeded && !strings.EqualFold(status, "partial_completed")
}

// 确认后从原账号重查作品，workRef 只保留到本次提交。
func (p *Provider) draftPlan(ctx context.Context, c accountClient, b authorization, spec domain.JobSpec, catalog ModelCatalog) (ToolPlan, error) {
	d := spec.Draft
	if d == nil || spec.Model != PreviewModel || spec.IdempotencyKey != d.FinalKey() ||
		spec.Prompt != "" || len(spec.Extra) != 0 || len(spec.ReferenceIDs) != 0 ||
		spec.Resolution != "" || spec.AspectRatio != "" || spec.DurationSec != 0 || spec.AllowRelax {
		return ToolPlan{}, errors.New("kling: invalid finalization request")
	}
	row := p.journal.db.QueryRowContext(ctx, journalSelect+" WHERE j.trace_id=?", d.TraceID)
	record, err := readRecord(row, c.region, d.AccountID)
	if err != nil {
		return ToolPlan{}, err
	}
	if record.BindingID != c.binding || c.binding == "" || record.Model != PreviewModel ||
		(record.ToolName != "text_to_video" && record.ToolName != "image_to_video") {
		return ToolPlan{}, ErrJournalAffinity
	}
	args, err := record.QueryArgs()
	if err != nil {
		return ToolPlan{}, err
	}
	response, err := b.queryTask(ctx, d.AccountID, args)
	if err != nil {
		return ToolPlan{}, err
	}
	ref, err := response.currentDraft()
	if err != nil {
		return ToolPlan{}, err
	}
	return catalog.finalPlan(ref)
}

func (catalog ModelCatalog) finalPlan(ref string) (ToolPlan, error) {
	if strings.TrimSpace(ref) == "" {
		return ToolPlan{}, errors.New("kling: missing current draft reference")
	}
	if !catalog.supportsFinal() {
		return ToolPlan{}, fmt.Errorf("%w: incompatible Kling draft model or arguments", adapter.ErrCandidateIneligible)
	}
	return ToolPlan{
		Tool: finalTool, Model: PreviewModel,
		arguments: []map[string]string{{"name": "source_work", "value": ref}},
	}, nil
}

func (catalog ModelCatalog) supportsFinal() bool {
	for _, model := range catalog[finalTool].Models {
		if model.Name == PreviewModel && len(model.Arguments) == 1 &&
			model.Arguments[0].Name == "source_work" && model.Arguments[0].Required && len(model.Inputs) == 0 {
			return true
		}
	}
	return false
}
