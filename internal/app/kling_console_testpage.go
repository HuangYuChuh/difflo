package app

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type klingTestJobRecord struct {
	view         gateway.KlingTestJobView
	traceID      string
	bindingID    string
	receipt      *adapter.UpstreamReceipt
	finalizing   bool
	mediaPersist MediaPersistOptions
}

type klingTestPageService struct {
	catalog          *klingCatalogService
	logs             *flowRequestLogStore
	assetStore       staging.AssetStore
	mediaClient      *http.Client
	bypassProxy      *bool
	extraDomains     []string
	mediaPersistBase MediaPersistOptions
	baseCtx          context.Context
	cancelFn         context.CancelFunc
	wg               sync.WaitGroup

	mu     sync.Mutex
	closed bool
	jobs   map[string]*klingTestJobRecord
	order  []string
}

func cloneBoolPtr(v *bool) *bool {
	if v == nil {
		return nil
	}
	cp := *v
	return &cp
}

func newKlingTestPageService(
	catalog *klingCatalogService,
	logs *flowRequestLogStore,
	assetStore staging.AssetStore,
	mediaClient *http.Client,
	bypassProxy *bool,
	extraDomains []string,
) *klingTestPageService {
	baseCtx, cancel := context.WithCancel(context.Background())
	return &klingTestPageService{
		catalog:      catalog,
		logs:         logs,
		assetStore:   assetStore,
		mediaClient:  mediaClient,
		bypassProxy:  cloneBoolPtr(bypassProxy),
		extraDomains: slices.Clone(extraDomains),
		baseCtx:      baseCtx,
		cancelFn:     cancel,
		jobs:         make(map[string]*klingTestJobRecord),
	}
}

func (s *klingTestPageService) mediaPersistOptions() MediaPersistOptions {
	opts := s.mediaPersistBase
	opts.KlingBypassProxy = cloneBoolPtr(s.bypassProxy)
	opts.KlingExtraMediaDomains = slices.Clone(s.extraDomains)
	return opts
}

func (s *klingTestPageService) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	s.closed = true
	s.mu.Unlock()
	s.cancelFn()
	s.wg.Wait()
	return nil
}

func (s *klingTestPageService) ListKlingTestModels(ctx context.Context, accountID string) gateway.KlingTestModelsCatalog {
	out := gateway.KlingTestModelsCatalog{
		AccountID:         strings.TrimSpace(accountID),
		ImageModels:       []string{"kling-image-v2", "kling-image-v1_5"},
		VideoModels:       []string{kling.PreviewModel, "kling-video-v2_5", "kling-video-v2_0"},
		AudioModels:       []string{"kling-audio-v1"},
		ImageAspectRatios: []string{"1:1", "16:9", "9:16", "4:3", "3:4"},
		VideoAspectRatios: []string{"16:9", "9:16", "1:1"},
		ImageResolutions:  []string{"1k", "2k"},
		VideoResolutions:  []string{"720p", "1080p"},
		VideoDurationsSec: []int{5, 10},
		AudioModes:        []string{"fast", "pro"},
	}
	if s == nil || s.catalog == nil || out.AccountID == "" {
		return out
	}
	s.catalog.mu.Lock()
	provider := s.catalog.provider
	s.catalog.mu.Unlock()
	if provider == nil {
		return out
	}

	rep, modelCat, supportsFinal, err := provider.AccountCapabilities(ctx, out.AccountID)
	if err != nil {
		return out
	}
	out.Authorized = true
	out.SupportsFinalVideo = supportsFinal
	out.GenerationTools = slices.Clone(rep.GenerationTools)

	collect := func(tools ...string) []string {
		seen := make(map[string]bool)
		res := make([]string, 0)
		for _, t := range tools {
			entry, ok := modelCat[t]
			if !ok {
				continue
			}
			for _, m := range entry.Models {
				if m.Name != "" && !seen[m.Name] {
					seen[m.Name] = true
					res = append(res, m.Name)
				}
			}
		}
		return res
	}
	if imgs := collect("text_to_image", "image_to_image"); len(imgs) > 0 {
		out.ImageModels = imgs
	}
	if vids := collect("text_to_video", "image_to_video", "motion_control", "omni_ref_video"); len(vids) > 0 {
		out.VideoModels = vids
	}
	if auds := collect("text_to_audio"); len(auds) > 0 {
		out.AudioModels = auds
	} else if !slices.Contains(rep.GenerationTools, "text_to_audio") {
		out.AudioModels = []string{}
	}
	return out
}

func (s *klingTestPageService) StartKlingTestGeneration(ctx context.Context, input gateway.KlingTestGenerateInput) (gateway.KlingTestJobView, error) {
	if s == nil || s.catalog == nil {
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}
	s.catalog.mu.Lock()
	rec, ok := s.catalog.records[input.AccountID]
	provider := s.catalog.provider
	rt := s.catalog.rt
	s.catalog.mu.Unlock()
	if !ok {
		return gateway.KlingTestJobView{}, gateway.ErrKlingAccountNotFound
	}
	if provider == nil {
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}
	if s.assetStore == nil {
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: asset store is not configured", gateway.ErrServiceUnavailable)
	}

	now := time.Now().UTC()
	jobID := "ktest_" + uuid.NewString()
	extra := maps.Clone(input.Extra)
	if input.Kind == domain.MediaAudio {
		if extra == nil {
			extra = make(map[string]string)
		}
		mode := input.AudioMode
		if mode == "" {
			mode = "fast"
		}
		extra["mode"] = mode
	}
	if input.KlingTool != "" {
		if extra == nil {
			extra = make(map[string]string)
		}
		extra["kling_tool"] = input.KlingTool
	}
	spec := domain.JobSpec{
		IdempotencyKey: jobID,
		Kind:           input.Kind,
		Model:          input.Model,
		Prompt:         input.Prompt,
		AspectRatio:    input.AspectRatio,
		Resolution:     input.Resolution,
		DurationSec:    input.DurationSec,
		ReferenceIDs:   slices.Clone(input.ReferenceIDs),
		Extra:          extra,
	}

	prepared, err := provider.Prepare(ctx, input.AccountID, spec)
	if err != nil {
		cleanErr := gateway.SanitizeMessage(vault.Redact(err.Error()))
		s.recordLog(ctx, rec.Region, input.Model, input.AccountID, string(input.Kind), "test_page", "failed", 0, cleanErr)
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, cleanErr)
	}

	view := gateway.KlingTestJobView{
		JobID:       jobID,
		AccountID:   input.AccountID,
		Region:      rec.Region,
		Kind:        input.Kind,
		Model:       input.Model,
		Prompt:      input.Prompt,
		AspectRatio: input.AspectRatio,
		Resolution:  input.Resolution,
		DurationSec: input.DurationSec,
		AudioMode:   input.AudioMode,
		Status:      "queued",
		Progress:    5,
		Message:     "queued",
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}
	s.jobs[jobID] = &klingTestJobRecord{
		view:         view,
		mediaPersist: s.mediaPersistOptions(),
	}
	s.order = append(s.order, jobID)
	s.pruneOldJobsLocked()
	snap := cloneKlingTestJobView(view)
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runKlingTestJob(jobID, rec.Region, spec, prepared, provider, rt, "test_page")
	return snap, nil
}

func (s *klingTestPageService) FinalizeKlingTestJob(ctx context.Context, draftJobID string, confirm bool) (gateway.KlingTestJobView, error) {
	if !confirm {
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: confirm must be true", gateway.ErrInvalidRequest)
	}
	if s == nil || s.catalog == nil {
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}

	s.mu.Lock()
	draftRec, ok := s.jobs[strings.TrimSpace(draftJobID)]
	if !ok {
		s.mu.Unlock()
		return gateway.KlingTestJobView{}, gateway.ErrKlingTestJobNotFound
	}
	if draftRec.view.FinalJobID != "" {
		existingID := draftRec.view.FinalJobID
		if existing, exists := s.jobs[existingID]; exists {
			snap := cloneKlingTestJobView(existing.view)
			s.mu.Unlock()
			return snap, nil
		}
		s.mu.Unlock()
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: finalization already triggered for this draft", gateway.ErrKlingOAuthConflict)
	}
	if draftRec.finalizing {
		s.mu.Unlock()
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: finalization is already in progress", gateway.ErrKlingOAuthConflict)
	}
	if draftRec.view.Status != "succeeded" || !draftRec.view.CanFinalizeDraft || draftRec.traceID == "" {
		s.mu.Unlock()
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: draft job is not eligible for finalization", gateway.ErrInvalidRequest)
	}
	accountID := draftRec.view.AccountID
	region := draftRec.view.Region
	traceID := draftRec.traceID
	draftRec.finalizing = true
	s.mu.Unlock()

	s.catalog.mu.Lock()
	provider := s.catalog.provider
	rt := s.catalog.rt
	s.catalog.mu.Unlock()
	if provider == nil {
		s.clearFinalizing(draftJobID)
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}

	draftRef := &domain.DraftSource{
		JobID:     draftJobID,
		AccountID: accountID,
		TraceID:   traceID,
	}
	spec := domain.JobSpec{
		IdempotencyKey: draftRef.FinalKey(),
		Kind:           domain.MediaVideo,
		Model:          kling.PreviewModel,
		Draft:          draftRef,
	}
	prepared, err := provider.Prepare(ctx, accountID, spec)
	if err != nil {
		s.clearFinalizing(draftJobID)
		cleanErr := gateway.SanitizeMessage(vault.Redact(err.Error()))
		s.recordLog(ctx, region, spec.Model, accountID, string(spec.Kind), "finalize", "failed", 0, cleanErr)
		return gateway.KlingTestJobView{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, cleanErr)
	}

	now := time.Now().UTC()
	finalJobID := "kfinal_" + uuid.NewString()
	view := gateway.KlingTestJobView{
		JobID:      finalJobID,
		AccountID:  accountID,
		Region:     region,
		Kind:       domain.MediaVideo,
		Model:      kling.PreviewModel,
		Status:     "queued",
		Progress:   5,
		Message:    "finalizing 4.5 preview draft",
		DraftJobID: draftJobID,
		CreatedAt:  now,
		UpdatedAt:  now,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		s.clearFinalizing(draftJobID)
		return gateway.KlingTestJobView{}, gateway.ErrServiceUnavailable
	}
	if dr, exists := s.jobs[draftJobID]; exists {
		dr.view.FinalJobID = finalJobID
		dr.view.CanFinalizeDraft = false
		dr.finalizing = false
	}
	s.jobs[finalJobID] = &klingTestJobRecord{
		view:         view,
		mediaPersist: s.mediaPersistOptions(),
	}
	s.order = append(s.order, finalJobID)
	s.pruneOldJobsLocked()
	snap := cloneKlingTestJobView(view)
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runKlingTestJob(finalJobID, region, spec, prepared, provider, rt, "finalize")
	return snap, nil
}

func (s *klingTestPageService) clearFinalizing(jobID string) {
	s.mu.Lock()
	if r, ok := s.jobs[jobID]; ok {
		r.finalizing = false
	}
	s.mu.Unlock()
}

func (s *klingTestPageService) runKlingTestJob(
	jobID string,
	region string,
	spec domain.JobSpec,
	prepared adapter.PreparedPayload,
	provider *kling.Provider,
	rt *Runtime,
	source string,
) {
	defer s.wg.Done()
	startedAt := time.Now()

	s.updateJob(jobID, func(r *klingTestJobRecord) {
		r.view.Status = "running"
		r.view.Progress = 20
		r.view.Message = "submitting to kling"
	})

	timeout := 10 * time.Minute
	if spec.Kind == domain.MediaImage {
		timeout = 3 * time.Minute
	} else if spec.Kind == domain.MediaAudio {
		timeout = 5 * time.Minute
	}
	runCtx, cancel := context.WithTimeout(s.baseCtx, timeout)
	defer cancel()

	fail := func(status string, err error) {
		durMS := max(0, time.Since(startedAt).Milliseconds())
		cleanErr := gateway.SanitizeMessage(vault.Redact(err.Error()))
		now := time.Now().UTC()
		s.updateJob(jobID, func(r *klingTestJobRecord) {
			r.view.Status = status
			r.view.Progress = 100
			r.view.Message = status
			r.view.Error = cleanErr
			r.view.DurationMS = durMS
			r.view.CompletedAt = &now
		})
		s.recordLog(context.Background(), region, spec.Model, prepared.AccountID, string(spec.Kind), source, status, durMS, cleanErr)
	}

	receipt, err := provider.Submit(runCtx, prepared)
	if err != nil {
		fail("failed", err)
		return
	}
	s.updateJob(jobID, func(r *klingTestJobRecord) {
		r.traceID = receipt.TaskTraceID
		r.bindingID = receipt.BindingID
		rc := receipt
		r.receipt = &rc
		r.view.Progress = 45
		r.view.Message = "waiting for kling generation"
	})

	pollInterval := provider.MinPollInterval(spec.Kind)
	if pollInterval <= 0 {
		pollInterval = 2 * time.Second
	}
	var lastStatus adapter.UpstreamStatus
	for {
		status, pollErr := provider.Poll(runCtx, receipt)
		if pollErr != nil {
			fail("failed", pollErr)
			return
		}
		lastStatus = status
		if status.Phase == domain.PhaseSucceeded || status.Phase == domain.PhaseFailed || status.Phase == domain.PhaseCanceled {
			break
		}
		s.updateJob(jobID, func(r *klingTestJobRecord) {
			if status.Progress > r.view.Progress {
				r.view.Progress = min(status.Progress, 80)
			}
			r.view.Message = "generating"
		})
		timer := time.NewTimer(pollInterval)
		select {
		case <-runCtx.Done():
			timer.Stop()
			fail("failed", runCtx.Err())
			return
		case <-timer.C:
		}
	}

	if lastStatus.Accounting != nil {
		s.updateJob(jobID, func(r *klingTestJobRecord) {
			acc := *lastStatus.Accounting
			r.view.Accounting = &acc
		})
	}
	if lastStatus.Phase != domain.PhaseSucceeded {
		msg := firstNonEmptyStr(lastStatus.ErrorText, lastStatus.ErrorCode, "kling generation failed")
		fail(string(lastStatus.Phase), fmt.Errorf("%s", msg))
		return
	}
	if len(lastStatus.MediaURLs) == 0 {
		fail("failed", fmt.Errorf("kling returned empty media list"))
		return
	}

	s.updateJob(jobID, func(r *klingTestJobRecord) {
		r.view.Progress = 85
		r.view.Message = "saving generated media to asset store"
	})

	var baseURLFn func() string
	if rt != nil {
		baseURLFn = rt.effectivePublicBaseURL
	}
	persistCtx := engine.WithPersistJobMeta(runCtx, engine.PersistJobMeta{
		Provider:      kling.ProviderName,
		AccountID:     prepared.AccountID,
		UpstreamJobID: receipt.UpstreamJobID,
	})
	s.mu.Lock()
	persistOpts := s.mediaPersistOptions()
	if rec, ok := s.jobs[jobID]; ok {
		persistOpts = rec.mediaPersist
	}
	s.mu.Unlock()
	assets, err := persistTestAssets(
		persistCtx,
		s.assetStore,
		baseURLFn,
		s.mediaClient,
		persistOpts,
		spec.Kind,
		lastStatus.MediaURLs,
	)
	if err != nil {
		fail("failed", err)
		return
	}

	canFinalize := false
	if source == "test_page" && spec.Kind == domain.MediaVideo && spec.Model == kling.PreviewModel && receipt.TaskTraceID != "" {
		if ok, checkErr := provider.CheckDraftFinalizable(runCtx, prepared.AccountID, receipt.TaskTraceID); checkErr == nil {
			canFinalize = ok
		}
	}

	durMS := max(0, time.Since(startedAt).Milliseconds())
	now := time.Now().UTC()
	s.updateJob(jobID, func(r *klingTestJobRecord) {
		r.view.Status = "succeeded"
		r.view.Progress = 100
		r.view.Message = "completed"
		r.view.Assets = assets
		r.view.CanFinalizeDraft = canFinalize
		r.view.DurationMS = durMS
		r.view.CompletedAt = &now
	})
	s.recordLog(context.Background(), region, spec.Model, prepared.AccountID, string(spec.Kind), source, "succeeded", durMS, "")
}

func (s *klingTestPageService) GetKlingTestJob(_ context.Context, jobID string) (gateway.KlingTestJobView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.jobs[strings.TrimSpace(jobID)]
	if !ok {
		return gateway.KlingTestJobView{}, gateway.ErrKlingTestJobNotFound
	}
	return cloneKlingTestJobView(rec.view), nil
}

func (s *klingTestPageService) ListKlingTestJobs(_ context.Context) ([]gateway.KlingTestJobView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]gateway.KlingTestJobView, 0, len(s.order))
	for i := len(s.order) - 1; i >= 0; i-- {
		if rec, ok := s.jobs[s.order[i]]; ok {
			out = append(out, cloneKlingTestJobView(rec.view))
		}
	}
	return out, nil
}

func (s *klingTestPageService) updateJob(jobID string, fn func(*klingTestJobRecord)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if rec, ok := s.jobs[jobID]; ok {
		fn(rec)
		rec.view.UpdatedAt = time.Now().UTC()
	}
}

func (s *klingTestPageService) pruneOldJobsLocked() {
	for len(s.order) > maxRetainedTestJobs {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.jobs, oldest)
	}
}

func (s *klingTestPageService) recordLog(ctx context.Context, region, model, account, kind, source, status string, durMS int64, errMsg string) {
	if s == nil || s.logs == nil {
		return
	}
	_, _ = s.logs.Record(ctx, flow.RequestLogEntry{
		Provider:   kling.ProviderName,
		Region:     region,
		Model:      model,
		Account:    account,
		Status:     status,
		DurationMS: durMS,
		Error:      errMsg,
		Kind:       kind,
		Source:     source,
	})
}

func cloneKlingTestJobView(v gateway.KlingTestJobView) gateway.KlingTestJobView {
	out := v
	if out.Assets != nil {
		out.Assets = slices.Clone(out.Assets)
	}
	if out.Accounting != nil {
		cp := *out.Accounting
		out.Accounting = &cp
	}
	return out
}

var _ gateway.KlingTestPageService = (*klingTestPageService)(nil)
