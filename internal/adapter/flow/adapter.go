package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	DefaultImageSubmitTimeout  = 300 * time.Second
	DefaultVideoSubmitTimeout  = 1500 * time.Second
	DefaultVideoPollInterval   = 3 * time.Second
	DefaultEngineSubmitTimeout = 26 * time.Minute

	paramResolvedRequest      = "resolved_image_request"
	paramResolvedVideoRequest = "resolved_video_request"
	paramIdempotencyKey       = "idempotency_key"
)

// AccountConfig 描述单个 Flow 账号的端点、凭据键、代理与初始等级配置。
type AccountConfig struct {
	BaseURL  string
	VaultKey string
	ProxyURL string
	Tier     domain.FlowTier
}

// Config 描述 Flow 适配器的初始化参数。
type Config struct {
	BaseURL            string
	BypassProxy        *bool
	Vault              vault.Vault
	Sessions           *SessionManager
	AssetStore         staging.AssetStore
	JournalPath        string
	Accounts           map[string]AccountConfig
	Captcha            CaptchaSolver
	CaptchaConfig      *CaptchaConfig
	CaptchaPool        *CaptchaPool
	ImageSubmitTimeout time.Duration
	VideoSubmitTimeout time.Duration
	VideoPollInterval  time.Duration
	HTTPClient         *http.Client
	Clock              func() time.Time
}

type accountRuntime struct {
	cfg           AccountConfig
	baseURL       *url.URL
	httpClient    *http.Client
	captchaClient *http.Client
	secrets       []string
}

// Adapter 实现基于 Google Flow web_session 的图片与视频生成通道适配器。
type Adapter struct {
	vault                   vault.Vault
	sessions                *SessionManager
	assets                  staging.AssetStore
	journal                 *Journal
	client                  *rpcClient
	captcha                 CaptchaSolver
	captchaPool             *CaptchaPool
	providerSecrets         []string
	accounts                map[string]accountRuntime
	imageSubmitTimeout      time.Duration
	videoSubmitTimeout      time.Duration
	videoPollInterval       time.Duration
	upsamplePollInterval    time.Duration
	maxRefUploadConcurrency int
	refCache                *refMediaCache
	clock                   func() time.Time

	tierMu       sync.RWMutex
	accountTiers map[string]domain.FlowTier

	projectMu sync.Mutex
	projLocks map[string]*sync.Mutex

	closeOnce sync.Once
	closeErr  error
}

// New 初始化 Flow 适配器、SQLite 提交日志与打码求解器。
func New(ctx context.Context, cfg Config) (*Adapter, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	imageTimeout := cfg.ImageSubmitTimeout
	if imageTimeout <= 0 {
		imageTimeout = DefaultImageSubmitTimeout
	}
	videoTimeout := cfg.VideoSubmitTimeout
	if videoTimeout <= 0 {
		videoTimeout = DefaultVideoSubmitTimeout
	}
	videoPoll := cfg.VideoPollInterval
	if videoPoll <= 0 {
		videoPoll = DefaultVideoPollInterval
	}

	bypassProxy := cfg.BypassProxy != nil && *cfg.BypassProxy
	defaultBase := strings.TrimSpace(cfg.BaseURL)
	if defaultBase == "" {
		defaultBase = DefaultBaseURL
	}

	providerSecrets := collectProviderSecrets(cfg, defaultBase)
	if cfg.CaptchaPool != nil {
		providerSecrets = append(providerSecrets, cfg.CaptchaPool.collectSecrets()...)
	}

	var captchaBaseClient *http.Client
	if cfg.CaptchaConfig != nil && cfg.CaptchaConfig.HTTPClient != nil {
		captchaBaseClient = cfg.CaptchaConfig.HTTPClient
	} else {
		captchaBaseClient = cfg.HTTPClient
	}

	accounts := make(map[string]accountRuntime, len(cfg.Accounts))
	initialTiers := make(map[string]domain.FlowTier, len(cfg.Accounts))
	for id, acc := range cfg.Accounts {
		cleanID := strings.TrimSpace(id)
		if cleanID == "" {
			continue
		}
		rawBase := strings.TrimSpace(acc.BaseURL)
		if rawBase == "" {
			rawBase = defaultBase
		}
		parsedBase, err := parseEndpointURL(rawBase)
		if err != nil {
			return nil, fmt.Errorf("flow: account %q has invalid base_url: %w", cleanID, err)
		}

		cleanProxy := strings.TrimSpace(acc.ProxyURL)
		clientTimeout := max(max(imageTimeout, videoTimeout)+30*time.Second, DefaultValidationTimeout)
		httpClient := cfg.HTTPClient
		if httpClient == nil || cleanProxy != "" {
			httpClient, err = NewHTTPClientWithBase(cfg.HTTPClient, clientTimeout, cleanProxy, bypassProxy)
			if err != nil {
				return nil, fmt.Errorf("flow: account %q proxy config: %w", cleanID, err)
			}
		}

		var captchaClient *http.Client
		if cleanProxy != "" {
			captchaClient, err = NewHTTPClientWithBase(captchaBaseClient, DefaultValidationTimeout, cleanProxy, bypassProxy)
			if err != nil {
				return nil, fmt.Errorf("flow: account %q captcha proxy config: %w", cleanID, err)
			}
		}

		if canonicalTier := acc.Tier.Canonical(); canonicalTier != domain.FlowTierUnknown {
			initialTiers[cleanID] = canonicalTier
		}

		accSecrets := appendURLSecrets(slices.Clone(providerSecrets), cleanProxy, rawBase)
		accounts[cleanID] = accountRuntime{
			cfg: AccountConfig{
				BaseURL:  rawBase,
				VaultKey: strings.TrimSpace(acc.VaultKey),
				ProxyURL: cleanProxy,
				Tier:     acc.Tier.Canonical(),
			},
			baseURL:       parsedBase,
			httpClient:    httpClient,
			captchaClient: captchaClient,
			secrets:       accSecrets,
		}
	}

	captchaSolver := cfg.Captcha
	captchaPool := cfg.CaptchaPool
	if captchaSolver == nil && captchaPool != nil {
		captchaSolver = captchaPool
	} else if captchaPool == nil {
		if pool, ok := captchaSolver.(*CaptchaPool); ok {
			captchaPool = pool
		}
	}
	if captchaSolver == nil && cfg.CaptchaConfig != nil {
		capCfg := *cfg.CaptchaConfig
		if capCfg.Vault == nil {
			capCfg.Vault = cfg.Vault
		}
		if capCfg.HTTPClient == nil {
			capClient, err := NewHTTPClient(DefaultValidationTimeout, "", bypassProxy)
			if err != nil {
				return nil, fmt.Errorf("flow: init captcha http client: %w", err)
			}
			capCfg.HTTPClient = capClient
		}
		solver, err := NewCaptchaSolver(capCfg)
		if err != nil {
			return nil, err
		}
		provName, _ := NormalizeCaptchaProvider(capCfg.Provider)
		pool, err := NewCaptchaPool(CaptchaPoolConfig{
			Strategy: CaptchaStrategyBalanced,
			Entries: []CaptchaPoolEntry{{
				ID:       provName,
				Name:     provName,
				Provider: provName,
				Config:   capCfg,
				Solver:   solver,
			}},
			Vault:                capCfg.Vault,
			HTTPClient:           capCfg.HTTPClient,
			Clock:                cfg.Clock,
			SkipCooldownBlocking: true,
		})
		if err != nil {
			return nil, err
		}
		captchaPool = pool
		captchaSolver = pool
	}

	journalPath := strings.TrimSpace(cfg.JournalPath)
	if journalPath == "" {
		journalPath = ":memory:"
	}
	journal, err := OpenJournal(ctx, journalPath)
	if err != nil {
		return nil, err
	}

	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	return &Adapter{
		vault:                   cfg.Vault,
		sessions:                cfg.Sessions,
		assets:                  cfg.AssetStore,
		journal:                 journal,
		client:                  newRPCClient(cfg.Vault, cfg.Sessions, clock),
		captcha:                 captchaSolver,
		captchaPool:             captchaPool,
		providerSecrets:         providerSecrets,
		accounts:                accounts,
		imageSubmitTimeout:      imageTimeout,
		videoSubmitTimeout:      videoTimeout,
		videoPollInterval:       videoPoll,
		upsamplePollInterval:    defaultUpsamplePollInterval,
		maxRefUploadConcurrency: defaultRefUploadConcurrency,
		refCache:                newRefMediaCache(journal),
		clock:                   clock,
		accountTiers:            initialTiers,
		projLocks:               make(map[string]*sync.Mutex),
	}, nil
}

// Close 关闭 Flow 适配器持有的 SQLite 提交日志连接。
func (a *Adapter) Close() error {
	if a == nil {
		return nil
	}
	a.closeOnce.Do(func() {
		if a.journal != nil {
			a.closeErr = a.journal.Close()
		}
	})
	return a.closeErr
}

func (a *Adapter) Name() string {
	return ProviderName
}

func (a *Adapter) Channel() domain.ChannelKind {
	return domain.ChannelWebSession
}

// DefaultCapabilities 返回 Flow 渠道的标准能力集合（含按图片/视频区分的参考素材数量上限）。
func DefaultCapabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:         []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		Models:             SupportedModels(),
		AspectRatios:       CapabilitiesAspectRatios(),
		Resolutions:        CapabilitiesResolutions(),
		MaxDurationSec:     MaxVideoDurationSec,
		MaxReferences:      MaxImageReferences,
		MaxImageReferences: MaxImageReferences,
		MaxVideoReferences: MaxVideoReferences,
		SupportsRelax:      false,
	}
}

func (a *Adapter) Capabilities() domain.CapabilitySet {
	return DefaultCapabilities()
}

// Prepare 校验请求参数、参考媒体、账号配置、Vault 会话 Cookie、打码配置与账号等级门槛（零上游调用，零扣费）。
func (a *Adapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return adapter.PreparedPayload{}, err
		}
	}
	acc, err := a.account(accountID)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	params := map[string]any{
		paramIdempotencyKey: strings.TrimSpace(spec.IdempotencyKey),
	}
	switch spec.Kind {
	case domain.MediaImage:
		resolved, err := a.resolveImageWithAssets(ctx, spec)
		if err != nil {
			if errors.Is(err, ErrInvalidParameter) {
				return adapter.PreparedPayload{}, fmt.Errorf("%w: %w: %w", adapter.ErrCandidateIneligible, adapter.ErrInvalidSpec, err)
			}
			return adapter.PreparedPayload{}, err
		}
		params[paramResolvedRequest] = resolved
	case domain.MediaVideo:
		resolved, err := a.resolveVideoWithAssets(ctx, spec)
		if err != nil {
			if errors.Is(err, ErrInvalidParameter) {
				return adapter.PreparedPayload{}, fmt.Errorf("%w: %w: %w", adapter.ErrCandidateIneligible, adapter.ErrInvalidSpec, err)
			}
			return adapter.PreparedPayload{}, err
		}
		params[paramResolvedVideoRequest] = resolved
	default:
		return adapter.PreparedPayload{}, fmt.Errorf("%w: %w: %w: unsupported media kind %q", adapter.ErrCandidateIneligible, adapter.ErrInvalidSpec, ErrInvalidParameter, spec.Kind)
	}

	if a.sessions != nil {
		if _, _, err := a.sessions.CookieHeaderForAccount(ctx, accountID, flowValidationURL); err != nil {
			if errors.Is(err, vault.ErrSecretNotFound) {
				return adapter.PreparedPayload{}, fmt.Errorf("%w: %w", ErrSessionMissing, err)
			}
			if errors.Is(err, ErrSessionExpired) {
				return adapter.PreparedPayload{}, fmt.Errorf("%w: %w", ErrUnauthorized, err)
			}
			return adapter.PreparedPayload{}, err
		}
	} else {
		if a.vault == nil {
			return adapter.PreparedPayload{}, ErrSessionMissing
		}
		sess, err := LoadSession(a.vault, accountID, acc.cfg.VaultKey)
		if err != nil {
			return adapter.PreparedPayload{}, fmt.Errorf("%w: %s", ErrSessionMissing, redactSecrets(err.Error(), acc.secrets...))
		}
		secrets := appendCookieSecrets(slices.Clone(acc.secrets), sess.Cookies)
		if err := ValidateRequiredCookies(sess.Cookies, a.clock().UTC()); err != nil {
			return adapter.PreparedPayload{}, fmt.Errorf("%w: %w: %s", ErrUnauthorized, ErrSessionExpired, redactSecrets(err.Error(), secrets...))
		}
	}
	if a.captcha == nil {
		return adapter.PreparedPayload{}, captchaProviderErrorf("captcha solver is not configured")
	}
	if validator, ok := a.captcha.(CaptchaConfigValidator); ok {
		if err := validator.ValidateConfigured(); err != nil {
			return adapter.PreparedPayload{}, wrapCaptchaProviderError(err, acc.secrets...)
		}
	}

	if err := a.checkAccountTierEligibility(accountID, spec); err != nil {
		return adapter.PreparedPayload{}, err
	}

	return adapter.PreparedPayload{
		Provider:  ProviderName,
		AccountID: accountID,
		Params:    params,
	}, nil
}

// Submit 通过 SQLite 提交日志防双扣，自动复用账号默认项目、上传参考图、求解 reCAPTCHA 并执行 Flow 生图或生视频。
func (a *Adapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = WithCaptchaRetryCounter(ctx)
	acc, err := a.account(prepared.AccountID)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	idemKey, _ := prepared.Params[paramIdempotencyKey].(string)
	idemKey = strings.TrimSpace(idemKey)
	if idemKey == "" {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: idempotency_key is required", ErrInvalidParameter)
	}
	if resolvedVideo, ok := prepared.Params[paramResolvedVideoRequest].(ResolvedVideoRequest); ok {
		return a.submitVideo(ctx, prepared.AccountID, acc, resolvedVideo, idemKey)
	}
	resolved, ok := prepared.Params[paramResolvedRequest].(ResolvedImageRequest)
	if !ok {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing resolved request", ErrInvalidParameter)
	}

	startedAt := time.Now()
	if receipt, handled, err := a.checkExistingJournal(ctx, prepared.AccountID, idemKey); handled {
		return receipt, err
	}

	allSecrets := slices.Clone(acc.secrets)
	projectID, err := a.ensureProject(ctx, prepared.AccountID, acc)
	if err != nil {
		a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", err, allSecrets...)
		return adapter.UpstreamReceipt{}, wrapPreCommitRejectError(err, allSecrets...)
	}

	if a.captcha == nil {
		capErr := captchaProviderErrorf("captcha solver is not configured")
		a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", capErr, allSecrets...)
		return adapter.UpstreamReceipt{}, wrapPreCommitRejectError(capErr, allSecrets...)
	}

	var secretsMu sync.Mutex
	var uploadedMediaIDs []string
	if len(resolved.ReferenceAssetIDs) > 0 {
		var upErr error
		uploadedMediaIDs, upErr = a.uploadReferenceImages(ctx, prepared.AccountID, acc, projectID, resolved.ReferenceAssetIDs, &secretsMu, &allSecrets)
		if upErr != nil {
			secrets := snapshotSecretsLocked(&secretsMu, &allSecrets)
			a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", upErr, secrets...)
			return adapter.UpstreamReceipt{}, wrapPreCommitRejectError(upErr, secrets...)
		}
	}

	imgCapReq := CaptchaRequest{
		WebsiteURL: DefaultBaseURL + "/project/" + projectID,
		WebsiteKey: DefaultRecaptchaSiteKey,
		PageAction: ImageGenerationAction,
		HTTPClient: acc.captchaClient,
	}
	sol, err := solveAndRecordCaptcha(ctx, a.captcha, imgCapReq, &secretsMu, &allSecrets)
	if err != nil {
		secrets := snapshotSecretsLocked(&secretsMu, &allSecrets)
		a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", err, secrets...)
		return adapter.UpstreamReceipt{}, wrapPreCommitRejectError(err, secrets...)
	}

	jobID := "flow_" + uuid.NewString()
	if err := a.journal.ClaimInFlight(ctx, prepared.AccountID, idemKey, jobID, projectID, resolved.Model); err != nil {
		if errors.Is(err, ErrAlreadyRecorded) {
			if receipt, handled, lookupErr := a.checkExistingJournal(ctx, prepared.AccountID, idemKey); handled {
				return receipt, lookupErr
			}
			return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %w", adapter.ErrSubmitUncertain, err)
		}
		return adapter.UpstreamReceipt{}, err
	}

	type genPairsResult struct {
		pairs         []mediaPair
		excludedUUIDs map[string]struct{}
		sent          bool
	}
	genCtx, genCancel := context.WithTimeout(ctx, a.imageSubmitTimeout)
	pairsRes, genErr := retryWithInitialCaptcha(genCtx, a.captcha, imgCapReq, sol, &secretsMu, &allSecrets, func(curSol CaptchaSolution) (genPairsResult, error) {
		secrets := snapshotSecretsLocked(&secretsMu, &allSecrets)
		pairs, excludedUUIDs, sent, callErr := a.client.generateImagePairs(
			genCtx,
			prepared.AccountID,
			acc.baseURL,
			acc.cfg.VaultKey,
			acc.httpClient,
			projectID,
			resolved,
			uploadedMediaIDs,
			curSol,
			secrets...,
		)
		return genPairsResult{pairs: pairs, excludedUUIDs: excludedUUIDs, sent: sent}, callErr
	})

	var mediaURLs []string
	if genErr == nil {
		if needsUpsample(resolved.Resolution) {
			mediaURLs, genErr = a.upsampleImages(
				genCtx,
				prepared.AccountID,
				acc,
				projectID,
				resolved,
				pairsRes.pairs,
				pairsRes.excludedUUIDs,
				&secretsMu,
				&allSecrets,
			)
		} else {
			secrets := snapshotSecretsLocked(&secretsMu, &allSecrets)
			mediaURLs, genErr = a.client.resolveImagePairs(
				genCtx,
				prepared.AccountID,
				acc.baseURL,
				acc.cfg.VaultKey,
				acc.httpClient,
				projectID,
				pairsRes.pairs,
				pairsRes.excludedUUIDs,
				sol.UserAgent,
				pairsRes.sent,
				secrets...,
			)
		}
	}
	genCancel()

	secrets := snapshotSecretsLocked(&secretsMu, &allSecrets)
	if genErr == nil && len(mediaURLs) > 0 {
		if err := a.journal.MarkCompleted(ctx, idemKey, jobID, mediaURLs); err != nil {
			a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", err, secrets...)
			return adapter.UpstreamReceipt{}, fmt.Errorf("flow: persist completed result: %w", err)
		}
		a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "succeeded", nil)
		cost, costKnown := a.zeroCreditCostForImage(prepared.AccountID)
		return adapter.UpstreamReceipt{
			Provider:        ProviderName,
			AccountID:       prepared.AccountID,
			UpstreamJobID:   jobID,
			CreditCost:      cost,
			CreditCostKnown: costKnown,
		}, nil
	}

	if genErr == nil {
		genErr = fmt.Errorf("%w: image generation returned empty media list", ErrUpstreamTransient)
	}

	if isExplicitUpstreamRejection(genErr) {
		errCode := errorCodeFor(genErr)
		errText := redactSecrets(genErr.Error(), secrets...)
		_ = a.journal.MarkFailed(ctx, idemKey, jobID, errCode, errText)
		a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "failed", errors.New(errText), secrets...)
		return adapter.UpstreamReceipt{}, genErr
	}

	redactedErr := redactSecrets(genErr.Error(), secrets...)
	_ = a.journal.MarkUncertain(ctx, idemKey, jobID, redactedErr)
	a.recordRequestLog(ctx, prepared.AccountID, resolved.Model, string(domain.MediaImage), startedAt, "uncertain", errors.New(redactedErr), secrets...)
	return adapter.UpstreamReceipt{}, fmt.Errorf("%w: %s", adapter.ErrSubmitUncertain, redactedErr)
}

func (a *Adapter) checkExistingJournal(ctx context.Context, accountID, idemKey string) (adapter.UpstreamReceipt, bool, error) {
	rec, err := a.journal.LookupByIdempotencyKey(ctx, accountID, idemKey)
	if errors.Is(err, ErrJournalNotFound) {
		return adapter.UpstreamReceipt{}, false, nil
	}
	if err != nil {
		return adapter.UpstreamReceipt{}, true, err
	}
	switch rec.State {
	case JournalCompleted:
		var cost float64
		var costKnown bool
		if isImageJournalModel(rec.Model) {
			cost, costKnown = a.zeroCreditCostForImage(accountID)
		}
		return adapter.UpstreamReceipt{
			Provider:        ProviderName,
			AccountID:       accountID,
			UpstreamJobID:   rec.JobID,
			CreditCost:      cost,
			CreditCostKnown: costKnown,
		}, true, nil
	case JournalFailed:
		return adapter.UpstreamReceipt{}, true, fmt.Errorf("flow: %s: %s", rec.ErrorCode, rec.ErrorText)
	default:
		msg := strings.TrimSpace(rec.ErrorText)
		if msg == "" {
			msg = "previous submission did not confirm completion"
		}
		return adapter.UpstreamReceipt{}, true, fmt.Errorf("%w: %s", adapter.ErrSubmitUncertain, msg)
	}
}

func (a *Adapter) ensureProject(ctx context.Context, accountID string, acc accountRuntime) (string, error) {
	if projectID, found, err := a.journal.GetProjectID(ctx, accountID); err != nil {
		return "", err
	} else if found {
		return projectID, nil
	}

	mu := a.projectMutex(accountID)
	mu.Lock()
	defer mu.Unlock()

	if projectID, found, err := a.journal.GetProjectID(ctx, accountID); err != nil {
		return "", err
	} else if found {
		return projectID, nil
	}

	createdID, err := a.client.CreateProject(ctx, accountID, acc.baseURL, acc.cfg.VaultKey, acc.httpClient, acc.secrets...)
	if err != nil {
		return "", err
	}
	return a.journal.SaveProjectID(ctx, accountID, createdID)
}

func (a *Adapter) projectMutex(accountID string) *sync.Mutex {
	a.projectMu.Lock()
	defer a.projectMu.Unlock()
	mu, ok := a.projLocks[accountID]
	if !ok {
		mu = &sync.Mutex{}
		a.projLocks[accountID] = mu
	}
	return mu
}

// Poll 从 SQLite 提交日志读取已完成或失败的结果；未确认态返回 ErrSubmitUncertain。
func (a *Adapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := a.account(receipt.AccountID); err != nil {
		return adapter.UpstreamStatus{}, err
	}
	rec, err := a.journal.LookupByJobID(ctx, receipt.AccountID, receipt.UpstreamJobID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	return statusFromJournalRecord(rec, a.AccountTier(receipt.AccountID))
}

// Reconcile 按 (accountID, idempotencyKey) 查询 SQLite 提交日志，用于崩溃恢复与防双扣对账。
func (a *Adapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, err := a.account(accountID); err != nil {
		return adapter.UpstreamStatus{}, err
	}
	rec, err := a.journal.LookupByIdempotencyKey(ctx, accountID, idempotencyKey)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	return statusFromJournalRecord(rec, a.AccountTier(accountID))
}

func (a *Adapter) account(accountID string) (accountRuntime, error) {
	acc, ok := a.accounts[strings.TrimSpace(accountID)]
	if !ok {
		return accountRuntime{}, fmt.Errorf("%w: %q", ErrAccountNotConfigured, accountID)
	}
	return acc, nil
}

func (a *Adapter) zeroCreditCostForImage(accountID string) (float64, bool) {
	if domain.IsFlowZeroCreditJob(ProviderName, a.AccountTier(accountID), domain.MediaImage) {
		return 0, true
	}
	return 0, false
}

func isImageJournalModel(model string) bool {
	_, ok := imageModelsByName[strings.ToLower(strings.TrimSpace(model))]
	return ok
}

func statusFromJournalRecord(rec JournalRecord, tier domain.FlowTier) (adapter.UpstreamStatus, error) {
	switch rec.State {
	case JournalCompleted:
		var cost float64
		var costKnown bool
		if isImageJournalModel(rec.Model) && domain.IsFlowZeroCreditJob(ProviderName, tier, domain.MediaImage) {
			cost = 0
			costKnown = true
		}
		return adapter.UpstreamStatus{
			Phase:           domain.PhaseSucceeded,
			Progress:        100,
			MediaURLs:       slices.Clone(rec.MediaURLs),
			CreditCost:      cost,
			CreditCostKnown: costKnown,
		}, nil
	case JournalFailed:
		errCode := strings.TrimSpace(rec.ErrorCode)
		if errCode == "" {
			errCode = "flow_upstream_failed"
		}
		errText := strings.TrimSpace(rec.ErrorText)
		if errText == "" {
			errText = "flow generation failed"
		}
		return adapter.UpstreamStatus{
			Phase:     domain.PhaseFailed,
			ErrorCode: errCode,
			ErrorText: errText,
		}, nil
	default:
		msg := strings.TrimSpace(rec.ErrorText)
		if msg == "" {
			msg = "flow submission state is uncertain"
		}
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: %s", adapter.ErrSubmitUncertain, msg)
	}
}

var _ adapter.ProviderAdapter = (*Adapter)(nil)

// CaptchaStatus returns the sanitized runtime status snapshot of the configured captcha pool.
func (a *Adapter) CaptchaStatus() CaptchaPoolStatus {
	if a == nil || a.captchaPool == nil {
		return CaptchaPoolStatus{
			Strategy:  CaptchaStrategyBalanced,
			Providers: []CaptchaProviderStatus{},
		}
	}
	return a.captchaPool.Status()
}
