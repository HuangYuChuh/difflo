package payg

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	paramRequestBody    = "request_body"
	paramIdempotencyKey = "idempotency_key"
)

// Adapter 实现按量付费 OpenAI Images 兼容兜底适配器（KaienAPI / 火山方舟 / OpenAI）。
type Adapter struct {
	name         string
	vault        vault.Vault
	accounts     map[string]AccountConfig
	capabilities domain.CapabilitySet
	defaultModel string
	defaultSize  string
	httpClient   *http.Client
	clock        func() time.Time

	seq      atomic.Uint64
	mu       sync.RWMutex
	byJob    map[jobKey]*jobRecord
	byIdem   map[idemKey]*jobRecord
	inFlight map[idemKey]*inFlightCall
}

// New 创建按量付费 API 兜底适配器实例。
func New(cfg Config) *Adapter {
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = DefaultProviderName
	}
	caps := cloneCapabilities(cfg.Capabilities)
	if len(caps.MediaKinds) == 0 {
		caps.MediaKinds = []domain.MediaKind{domain.MediaImage}
	}
	defaultModel := strings.TrimSpace(cfg.DefaultModel)
	if defaultModel == "" && len(caps.Models) > 0 {
		defaultModel = caps.Models[0]
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	accounts := make(map[string]AccountConfig, len(cfg.Accounts))
	for id, acc := range cfg.Accounts {
		copied := acc
		if len(acc.Headers) > 0 {
			copied.Headers = make(map[string]string, len(acc.Headers))
			for k, v := range acc.Headers {
				copied.Headers[k] = v
			}
		}
		accounts[id] = copied
	}

	return &Adapter{
		name:         name,
		vault:        cfg.Vault,
		accounts:     accounts,
		capabilities: caps,
		defaultModel: defaultModel,
		defaultSize:  strings.TrimSpace(cfg.DefaultSize),
		httpClient:   httpClient,
		clock:        clock,
		byJob:        make(map[jobKey]*jobRecord),
		byIdem:       make(map[idemKey]*jobRecord),
		inFlight:     make(map[idemKey]*inFlightCall),
	}
}

func (a *Adapter) Name() string {
	return a.name
}

func (a *Adapter) Channel() domain.ChannelKind {
	return domain.ChannelOfficialAPI
}

func (a *Adapter) Capabilities() domain.CapabilitySet {
	return cloneCapabilities(a.capabilities)
}

// Prepare 校验 JobSpec 参数与 Vault 凭据存在性，并构造标准化请求体（失败零扣费）。
func (a *Adapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return adapter.PreparedPayload{}, err
		}
	}
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}
	if _, err := a.readAPIKey(acc); err != nil {
		return adapter.PreparedPayload{}, err
	}

	reqBody, err := buildRequestBody(a.capabilities, a.defaultModel, a.defaultSize, spec)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	return adapter.PreparedPayload{
		Provider:  a.name,
		AccountID: accountID,
		Params: map[string]any{
			paramRequestBody:    reqBody,
			paramIdempotencyKey: strings.TrimSpace(spec.IdempotencyKey),
		},
	}, nil
}

// Submit 携带 Idempotency-Key 调用上游 /v1/images/generations，合并并发同 key 请求并缓存结果。
func (a *Adapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	acc, err := a.accountConfig(prepared.AccountID)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	reqBody, ok := prepared.Params[paramRequestBody].(imageGenerationRequest)
	if !ok {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing request body", ErrInvalidParameter)
	}
	idem, _ := prepared.Params[paramIdempotencyKey].(string)
	idem = strings.TrimSpace(idem)

	var call *inFlightCall
	var iKey idemKey
	if idem != "" {
		iKey = idemKey{AccountID: prepared.AccountID, IdempotencyKey: idem}
		a.mu.Lock()
		if existing, found := a.byIdem[iKey]; found {
			a.mu.Unlock()
			return existing.Receipt, nil
		}
		if inflight, active := a.inFlight[iKey]; active {
			a.mu.Unlock()
			select {
			case <-inflight.done:
				return inflight.receipt, inflight.err
			case <-ctx.Done():
				return adapter.UpstreamReceipt{}, ctx.Err()
			}
		}
		call = &inFlightCall{done: make(chan struct{})}
		a.inFlight[iKey] = call
		a.mu.Unlock()
	}

	receipt, record, submitErr := a.executeSubmit(ctx, prepared.AccountID, acc, idem, reqBody)

	a.mu.Lock()
	if submitErr == nil {
		if idem != "" {
			a.byIdem[iKey] = record
		}
		a.byJob[jobKey{AccountID: prepared.AccountID, UpstreamJobID: receipt.UpstreamJobID}] = record
	}
	if call != nil {
		call.receipt = receipt
		call.err = submitErr
		delete(a.inFlight, iKey)
		close(call.done)
	}
	a.mu.Unlock()

	return receipt, submitErr
}

func (a *Adapter) executeSubmit(
	ctx context.Context,
	accountID string,
	acc AccountConfig,
	idem string,
	reqBody imageGenerationRequest,
) (adapter.UpstreamReceipt, *jobRecord, error) {
	apiKey, err := a.readAPIKey(acc)
	if err != nil {
		return adapter.UpstreamReceipt{}, nil, err
	}
	targetURL, err := resolveImagesURL(acc)
	if err != nil {
		return adapter.UpstreamReceipt{}, nil, err
	}

	var resp imageGenerationResponse
	if err := a.doJSON(ctx, acc, http.MethodPost, targetURL, apiKey, idem, reqBody, &resp); err != nil {
		return adapter.UpstreamReceipt{}, nil, err
	}
	return a.recordSubmitResponse(accountID, acc, idem, resp)
}

// Poll 返回对应 UpstreamReceipt 的标准化状态，兼容同步缓存结果与异步 task_id 轮询。
func (a *Adapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	acc, err := a.accountConfig(receipt.AccountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	jobID := strings.TrimSpace(receipt.UpstreamJobID)
	if jobID == "" {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: empty upstream job id", ErrInvalidParameter)
	}

	jKey := jobKey{AccountID: receipt.AccountID, UpstreamJobID: jobID}
	a.mu.RLock()
	rec, found := a.byJob[jKey]
	if found && rec.Result != nil && isTerminalPhase(rec.Result.Phase) {
		status := toUpstreamStatus(*rec.Result)
		a.mu.RUnlock()
		return status, nil
	}
	a.mu.RUnlock()

	if !found && strings.TrimSpace(acc.TaskPollPath) == "" {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: account=%s job=%s", ErrTaskNotFound, receipt.AccountID, jobID)
	}

	return a.pollUpstreamTask(ctx, receipt.AccountID, acc, jobID)
}

// Reconcile 通过 (accountID, idempotencyKey) 返回原账号缓存或对账状态，绝不重复发扣费 POST 请求。
func (a *Adapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	idem := strings.TrimSpace(idempotencyKey)
	if idem == "" {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: idempotency_key is required for reconcile", ErrInvalidParameter)
	}

	a.mu.RLock()
	rec, found := a.byIdem[idemKey{AccountID: accountID, IdempotencyKey: idem}]
	if !found {
		a.mu.RUnlock()
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: account=%s idempotency_key=%s", ErrTaskNotFound, accountID, idem)
	}
	if rec.Result != nil && isTerminalPhase(rec.Result.Phase) {
		status := toUpstreamStatus(*rec.Result)
		a.mu.RUnlock()
		return status, nil
	}
	jobID := rec.Receipt.UpstreamJobID
	a.mu.RUnlock()

	return a.pollUpstreamTask(ctx, accountID, acc, jobID)
}

// Quota 若配置了自定义余额查询端点则返回实时现金余额，否则返回 adapter.ErrQuotaUnsupported。
func (a *Adapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	quotaURL, configured, err := resolveQuotaURL(acc)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	if !configured {
		return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
	}

	apiKey, err := a.readAPIKey(acc)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}

	var resp quotaResponse
	if err := a.doJSON(ctx, acc, http.MethodGet, quotaURL, apiKey, "", nil, &resp); err != nil {
		return adapter.QuotaSnapshot{}, err
	}

	balance, ok := extractQuotaBalance(resp)
	if !ok {
		return adapter.QuotaSnapshot{}, fmt.Errorf("%w: quota response missing balance field", ErrBadRequest)
	}

	return adapter.QuotaSnapshot{
		AccountID: accountID,
		Buckets: []domain.CreditBucket{
			{
				Kind:       domain.BucketPaygCash,
				Remaining:  balance,
				KnownExact: true,
			},
		},
	}, nil
}

func (a *Adapter) accountConfig(accountID string) (AccountConfig, error) {
	acc, ok := a.accounts[accountID]
	if !ok {
		return AccountConfig{}, fmt.Errorf("%w: %q", ErrAccountNotConfigured, accountID)
	}
	return acc, nil
}

func (a *Adapter) readAPIKey(acc AccountConfig) (string, error) {
	if a.vault == nil || strings.TrimSpace(acc.VaultKey) == "" {
		return "", ErrCredentialMissing
	}
	secret, err := a.vault.Get(acc.VaultKey)
	if err != nil {
		return "", fmt.Errorf("%w: %s", ErrCredentialMissing, vault.Redact(err.Error()))
	}
	key := strings.TrimSpace(secret.Expose())
	if key == "" {
		return "", ErrCredentialMissing
	}
	return key, nil
}

func (a *Adapter) recordSubmitResponse(
	accountID string,
	acc AccountConfig,
	idem string,
	resp imageGenerationResponse,
) (adapter.UpstreamReceipt, *jobRecord, error) {
	urls := extractMediaURLs(resp.Data)
	taskID := strings.TrimSpace(resp.TaskID)
	if taskID == "" && len(urls) == 0 {
		taskID = strings.TrimSpace(resp.ID)
	}

	if len(urls) > 0 {
		jobID := strings.TrimSpace(resp.ID)
		if jobID == "" {
			jobID = taskID
		}
		if jobID == "" {
			jobID = a.deterministicJobID(accountID, idem)
		}
		receipt := adapter.UpstreamReceipt{
			Provider:      a.name,
			AccountID:     accountID,
			UpstreamJobID: jobID,
		}
		rec := &jobRecord{
			Receipt: receipt,
			IdemKey: idem,
			Status:  domain.PhaseSucceeded,
			Result: &resolvedJobState{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  urls,
				CreditCost: acc.CostPerImage,
			},
		}
		return receipt, rec, nil
	}

	if taskID == "" {
		return adapter.UpstreamReceipt{}, nil, fmt.Errorf("%w: upstream returned neither image data nor task_id", ErrUpstreamTransient)
	}

	phase := mapTaskPhase(resp.Status)
	if phase == domain.PhaseSucceeded {
		return adapter.UpstreamReceipt{}, nil, fmt.Errorf("%w: upstream reported succeeded without media data", ErrUpstreamTransient)
	}

	receipt := adapter.UpstreamReceipt{
		Provider:      a.name,
		AccountID:     accountID,
		UpstreamJobID: taskID,
	}
	rec := &jobRecord{
		Receipt: receipt,
		IdemKey: idem,
		Status:  phase,
		Result: &resolvedJobState{
			Phase:    phase,
			Progress: progressForPhase(phase),
		},
	}
	return receipt, rec, nil
}

func (a *Adapter) pollUpstreamTask(
	ctx context.Context,
	accountID string,
	acc AccountConfig,
	jobID string,
) (adapter.UpstreamStatus, error) {
	apiKey, err := a.readAPIKey(acc)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	pollURL, err := resolveTaskPollURL(acc, jobID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}

	var resp taskPollResponse
	if err := a.doJSON(ctx, acc, http.MethodGet, pollURL, apiKey, "", nil, &resp); err != nil {
		return adapter.UpstreamStatus{}, err
	}

	phase := mapTaskPhase(resp.Status)
	urls := extractMediaURLs(resp.Data)
	if len(urls) > 0 && phase != domain.PhaseFailed && phase != domain.PhaseCanceled {
		phase = domain.PhaseSucceeded
	}

	progress := resp.Progress
	if progress == 0 {
		progress = progressForPhase(phase)
	}

	state := resolvedJobState{
		Phase:     phase,
		Progress:  progress,
		MediaURLs: urls,
	}
	if phase == domain.PhaseSucceeded {
		state.Progress = 100
		state.CreditCost = acc.CostPerImage
		if resp.CreditCost > 0 {
			state.CreditCost = resp.CreditCost
		}
	} else if phase == domain.PhaseFailed {
		state.ErrorCode = "payg_upstream_failed"
		if resp.Error != nil {
			if c := strings.TrimSpace(resp.Error.Code); c != "" {
				state.ErrorCode = redactWithSecrets(c, apiKey)
			}
			state.ErrorText = redactWithSecrets(strings.TrimSpace(resp.Error.Message), apiKey)
		}
		if state.ErrorText == "" {
			state.ErrorText = redactWithSecrets(strings.TrimSpace(resp.ErrorMsg), apiKey)
		}
		if state.ErrorText == "" {
			state.ErrorText = "payg upstream task failed"
		}
	}

	jKey := jobKey{AccountID: accountID, UpstreamJobID: jobID}
	a.mu.Lock()
	rec, exists := a.byJob[jKey]
	if !exists {
		rec = &jobRecord{
			Receipt: adapter.UpstreamReceipt{
				Provider:      a.name,
				AccountID:     accountID,
				UpstreamJobID: jobID,
			},
		}
		a.byJob[jKey] = rec
	}
	rec.Status = state.Phase
	copied := state
	copied.MediaURLs = append([]string(nil), state.MediaURLs...)
	rec.Result = &copied
	a.mu.Unlock()

	return toUpstreamStatus(state), nil
}

func (a *Adapter) deterministicJobID(accountID string, idem string) string {
	if idem != "" {
		sum := sha256.Sum256([]byte(accountID + "\x00" + idem))
		return "payg-" + hex.EncodeToString(sum[:8])
	}
	n := a.seq.Add(1)
	return "payg-" + accountID + "-" + strconv.FormatUint(n, 10)
}
