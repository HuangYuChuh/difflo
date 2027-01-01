package app

import (
	"context"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const maxRetainedTestJobs = 100

type flowTestPageService struct {
	console  *flowConsoleService
	logs     *flowRequestLogStore
	baseCtx  context.Context
	cancelFn context.CancelFunc
	wg       sync.WaitGroup

	mu     sync.Mutex
	closed bool
	jobs   map[string]*gateway.FlowTestJobView
	order  []string
}

func newFlowTestPageService(console *flowConsoleService, logs *flowRequestLogStore) *flowTestPageService {
	baseCtx, cancel := context.WithCancel(context.Background())
	return &flowTestPageService{
		console:  console,
		logs:     logs,
		baseCtx:  baseCtx,
		cancelFn: cancel,
		jobs:     make(map[string]*gateway.FlowTestJobView),
	}
}

func (s *flowTestPageService) Close() error {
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

func (s *flowTestPageService) ListTestModels(_ context.Context) gateway.FlowTestModelsCatalog {
	return gateway.FlowTestModelsCatalog{
		ImageModels:       flow.SupportedImageModels(),
		VideoModels:       curatedVideoModelsForConsole(),
		ImageAspectRatios: flow.SupportedAspectRatios(),
		VideoAspectRatios: []string{"16:9", "9:16"},
		ImageResolutions:  flow.SupportedResolutions(),
		VideoResolutions:  flow.SupportedVideoResolutions(),
		VideoDurationsSec: []int{3, 4, 5, 6, 8, 10, 12, 15},
	}
}

func curatedVideoModelsForConsole() []string {
	primary := []string{
		"veo-3.1-lite",
		"veo-3.1-lite-landscape",
		"veo-3.1-lite-portrait",
		"veo-3.1-lite-4s-landscape",
		"veo-3.1-lite-6s-landscape",
		"veo-3.1-lite-8s-landscape",
		"omni-1.2-flash",
		"omni-1.2-flash-landscape",
		"omni-1.2-flash-portrait",
		"omni-1.2-flash-360p",
		"omni-1.2-flash-720p",
		"omni-1.2-flash-extend",
	}
	seen := make(map[string]bool, len(primary))
	out := make([]string, 0, len(primary))
	for _, m := range primary {
		seen[m] = true
		out = append(out, m)
	}
	for _, m := range flow.SupportedVideoModels() {
		if !seen[m] && len(out) < 64 {
			out = append(out, m)
		}
	}
	return out
}

func (s *flowTestPageService) StartTestGeneration(ctx context.Context, input gateway.FlowTestGenerateInput) (gateway.FlowTestJobView, error) {
	if s == nil || s.console == nil {
		return gateway.FlowTestJobView{}, gateway.ErrServiceUnavailable
	}

	s.console.mu.Lock()
	s.console.syncStandaloneVaultSessionsLocked()
	targetID := s.console.findMatchingIDLocked(input.AccountID, "")
	if targetID == "" {
		s.console.mu.Unlock()
		return gateway.FlowTestJobView{}, fmt.Errorf("%w: %s", gateway.ErrFlowAccountNotFound, gateway.SanitizeMessage(input.AccountID))
	}
	rec := cloneFlowRecord(s.console.records[targetID])
	dyn := s.console.dynAdapter
	assetStore := s.console.assetStore
	provCfg := s.console.provCfg
	var captchaAPIKey string
	if provCfg.Captcha != nil {
		captchaAPIKey = provCfg.Captcha.APIKey
	}
	provInfo := configProviderInfo{
		Endpoint: provCfg.Endpoint,
		APIKey:   captchaAPIKey,
	}
	rt := s.console.rt
	flowHTTPClient := s.console.flowHTTPClient
	s.console.mu.Unlock()

	if dyn == nil {
		return gateway.FlowTestJobView{}, fmt.Errorf("%w: flow adapter is not configured", gateway.ErrServiceUnavailable)
	}
	if assetStore == nil {
		return gateway.FlowTestJobView{}, fmt.Errorf("%w: asset store is not configured", gateway.ErrServiceUnavailable)
	}

	now := time.Now().UTC()
	jobID := "ftest_" + uuid.NewString()
	spec := domain.JobSpec{
		IdempotencyKey: jobID,
		Kind:           input.Kind,
		Model:          input.Model,
		Prompt:         input.Prompt,
		AspectRatio:    input.AspectRatio,
		Resolution:     input.Resolution,
		DurationSec:    input.DurationSec,
	}

	// Validate model and parameters synchronously before spawning background execution.
	suppressedPrepCtx := flow.WithSuppressRequestLog(flow.WithRequestLogSource(ctx, "test_page"))
	if _, prepErr := dyn.Prepare(suppressedPrepCtx, targetID, spec); prepErr != nil {
		secrets := s.collectTestSecrets(rec, provInfo)
		cleanErr := scrubAppSecrets(prepErr.Error(), secrets...)
		s.recordTestLog(ctx, input.Model, targetID, string(input.Kind), "failed", 0, 0, cleanErr, secrets...)
		return gateway.FlowTestJobView{}, fmt.Errorf("%w: %s", gateway.ErrInvalidRequest, cleanErr)
	}

	view := &gateway.FlowTestJobView{
		JobID:       jobID,
		AccountID:   targetID,
		Kind:        input.Kind,
		Model:       input.Model,
		Prompt:      input.Prompt,
		AspectRatio: input.AspectRatio,
		Resolution:  input.Resolution,
		DurationSec: input.DurationSec,
		Status:      "queued",
		Progress:    5,
		Message:     "queued",
		CreatedAt:   now,
		UpdatedAt:   now,
	}

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return gateway.FlowTestJobView{}, gateway.ErrServiceUnavailable
	}
	s.jobs[jobID] = view
	s.order = append(s.order, jobID)
	for len(s.order) > maxRetainedTestJobs {
		oldest := s.order[0]
		s.order = s.order[1:]
		delete(s.jobs, oldest)
	}
	snapshot := cloneTestJobView(view)
	s.wg.Add(1)
	s.mu.Unlock()

	go s.runTestJob(jobID, targetID, rec, spec, dyn, assetStore, provInfo, rt, flowHTTPClient)

	return snapshot, nil
}

func (s *flowTestPageService) runTestJob(
	jobID string,
	accountID string,
	rec flowConsoleRecord,
	spec domain.JobSpec,
	dyn *dynamicFlowAdapter,
	assetStore staging.AssetStore,
	provCfg configProviderInfo,
	rt *Runtime,
	flowHTTPClient *http.Client,
) {
	defer s.wg.Done()

	startedAt := time.Now()
	secrets := s.collectTestSecrets(rec, provCfg)

	s.updateTestJob(jobID, func(j *gateway.FlowTestJobView) {
		j.Status = "running"
		j.Progress = 20
		j.Message = "submitting to flow account"
	})

	timeout := flow.DefaultImageSubmitTimeout + 30*time.Second
	if spec.Kind == domain.MediaVideo {
		timeout = flow.DefaultVideoSubmitTimeout + 30*time.Second
	}
	runCtx, cancel := context.WithTimeout(s.baseCtx, timeout)
	defer cancel()

	// Suppress duplicate adapter-level log so the test page records one end-to-end entry.
	suppressedCtx := flow.WithCaptchaRetryCounter(flow.WithSuppressRequestLog(flow.WithRequestLogSource(runCtx, "test_page")))

	fail := func(err error) {
		durMS := max(0, time.Since(startedAt).Milliseconds())
		cleanErr := scrubAppSecrets(err.Error(), secrets...)
		cleanErr = vault.Redact(cleanErr)
		now := time.Now().UTC()
		s.updateTestJob(jobID, func(j *gateway.FlowTestJobView) {
			j.Status = "failed"
			j.Progress = 100
			j.Message = "failed"
			j.Error = cleanErr
			j.DurationMS = durMS
			j.CompletedAt = &now
		})
		s.recordTestLog(context.Background(), spec.Model, accountID, string(spec.Kind), "failed", durMS, flow.CaptchaRetriesFromContext(suppressedCtx), cleanErr, secrets...)
	}

	prepared, err := dyn.Prepare(suppressedCtx, accountID, spec)
	if err != nil {
		fail(err)
		return
	}

	receipt, err := dyn.Submit(suppressedCtx, prepared)
	if err != nil {
		fail(err)
		return
	}

	s.updateTestJob(jobID, func(j *gateway.FlowTestJobView) {
		j.Progress = 75
		j.Message = "saving generated media to asset store"
	})

	status, err := dyn.Poll(suppressedCtx, receipt)
	if err != nil {
		fail(err)
		return
	}
	if status.Phase == domain.PhaseFailed {
		msg := strings.TrimSpace(status.ErrorText)
		if msg == "" {
			msg = strings.TrimSpace(status.ErrorCode)
		}
		if msg == "" {
			msg = "flow generation failed"
		}
		fail(fmt.Errorf("%s", msg))
		return
	}
	if len(status.MediaURLs) == 0 {
		fail(fmt.Errorf("flow returned empty media list"))
		return
	}

	var baseURLFn func() string
	if rt != nil {
		baseURLFn = rt.effectivePublicBaseURL
	}
	persister := NewStagingPersisterWithOptions(assetStore, baseURLFn, flowHTTPClient, MediaPersistOptions{})
	persistedURLs, err := persister(runCtx, spec.Kind, status.MediaURLs)
	if err != nil {
		fail(fmt.Errorf("persist generated media: %w", err))
		return
	}

	assets := make([]gateway.FlowTestAsset, 0, len(persistedURLs))
	for _, rawURL := range persistedURLs {
		assetID, ok := localStagedAssetID(rawURL)
		if !ok {
			continue
		}
		statCtx, statCancel := context.WithTimeout(context.WithoutCancel(runCtx), 10*time.Second)
		meta, statErr := assetStore.Stat(statCtx, assetID)
		statCancel()
		if statErr != nil {
			fail(fmt.Errorf("stat saved asset %s: %w", assetID, statErr))
			return
		}
		assets = append(assets, gateway.FlowTestAsset{
			AssetID:   assetID,
			URL:       rawURL,
			MimeType:  meta.MimeType,
			SizeBytes: meta.SizeBytes,
		})
	}
	if len(assets) == 0 {
		fail(fmt.Errorf("failed to persist any generated media asset"))
		return
	}

	durMS := max(0, time.Since(startedAt).Milliseconds())
	now := time.Now().UTC()
	s.updateTestJob(jobID, func(j *gateway.FlowTestJobView) {
		j.Status = "succeeded"
		j.Progress = 100
		j.Message = "completed"
		j.Assets = assets
		j.DurationMS = durMS
		j.CompletedAt = &now
	})
	s.recordTestLog(context.Background(), spec.Model, accountID, string(spec.Kind), "succeeded", durMS, flow.CaptchaRetriesFromContext(suppressedCtx), "", secrets...)
}

func (s *flowTestPageService) GetTestJob(_ context.Context, jobID string) (gateway.FlowTestJobView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[strings.TrimSpace(jobID)]
	if !ok {
		return gateway.FlowTestJobView{}, fmt.Errorf("%w: %s", gateway.ErrFlowTestJobNotFound, gateway.SanitizeMessage(jobID))
	}
	return cloneTestJobView(j), nil
}

func (s *flowTestPageService) ListTestJobs(_ context.Context) ([]gateway.FlowTestJobView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]gateway.FlowTestJobView, 0, len(s.order))
	for i := len(s.order) - 1; i >= 0; i-- {
		if j, ok := s.jobs[s.order[i]]; ok {
			out = append(out, cloneTestJobView(j))
		}
	}
	return out, nil
}

func (s *flowTestPageService) updateTestJob(jobID string, fn func(*gateway.FlowTestJobView)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.jobs[jobID]
	if !ok {
		return
	}
	fn(j)
	j.UpdatedAt = time.Now().UTC()
}

func (s *flowTestPageService) recordTestLog(ctx context.Context, model, account, kind, status string, durationMS int64, captchaRetries int, errMsg string, extraSecrets ...string) {
	if s.logs == nil {
		return
	}
	_, _ = s.logs.Record(ctx, flow.RequestLogEntry{
		Model:          model,
		Account:        account,
		Status:         status,
		DurationMS:     durationMS,
		Error:          errMsg,
		Kind:           kind,
		Source:         "test_page",
		CaptchaRetries: max(0, captchaRetries),
		CreatedAt:      time.Now().UTC(),
	}, extraSecrets...)
}

type configProviderInfo = struct {
	Endpoint string
	APIKey   string
}

func (s *flowTestPageService) collectTestSecrets(rec flowConsoleRecord, provCfg configProviderInfo) []string {
	var secrets []string
	if s.console != nil && s.console.vault != nil {
		if sess, err := flow.LoadSession(s.console.vault, rec.ID, rec.VaultKey); err == nil {
			for _, c := range sess.Cookies {
				if len(strings.TrimSpace(c.Value)) >= minAppSecretScrubLen {
					secrets = append(secrets, strings.TrimSpace(c.Value))
				}
			}
		}
	}
	secrets = append(secrets, collectAppFlowSecrets("", rec.ProxyURL, provCfg.Endpoint)...)
	if len(strings.TrimSpace(provCfg.APIKey)) >= minAppSecretScrubLen {
		secrets = append(secrets, strings.TrimSpace(provCfg.APIKey))
	}
	return secrets
}

func cloneTestJobView(in *gateway.FlowTestJobView) gateway.FlowTestJobView {
	out := *in
	if in.Assets != nil {
		out.Assets = slices.Clone(in.Assets)
	}
	if in.CompletedAt != nil {
		cp := *in.CompletedAt
		out.CompletedAt = &cp
	}
	return out
}

var _ gateway.FlowTestPageService = (*flowTestPageService)(nil)
