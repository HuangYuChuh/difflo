package app

import (
	"context"
	"fmt"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

func (s *EngineJobService) FinalizeVideo(ctx context.Context, jobID string) (*gateway.JobRecord, error) {
	if s == nil || s.engine == nil {
		return nil, gateway.ErrServiceUnavailable
	}
	source, err := s.engine.Get(jobID)
	if err != nil {
		return nil, mapEngineError(err)
	}
	r := source.Receipt
	if source.Phase != domain.PhaseSucceeded || source.Provider != kling.ProviderName ||
		source.Spec.Kind != domain.MediaVideo || source.Spec.Model != kling.PreviewModel ||
		source.Spec.Draft != nil || len(source.MediaURLs) != 1 ||
		(source.Spec.Resolution != "" && source.Spec.Resolution != "480p") ||
		r == nil || r.Provider != source.Provider || r.AccountID != source.AccountID ||
		r.BindingID == "" || r.TaskTraceID == "" {
		return nil, fmt.Errorf("%w: expected one completed Kling 4.5 Preview draft with its original receipt", gateway.ErrInvalidRequest)
	}
	draft := &domain.DraftSource{JobID: source.ID, AccountID: source.AccountID, TraceID: r.TaskTraceID}
	return s.SubmitJob(ctx, domain.JobSpec{
		Kind: domain.MediaVideo, Model: kling.PreviewModel, RouteMode: domain.RouteOrder,
		IdempotencyKey: draft.FinalKey(), Draft: draft,
	})
}
