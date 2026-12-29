package gemini

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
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
	paramTargetURL      = "target_url"
	paramIdempotencyKey = "idempotency_key"
)

// Adapter 实现标准 Google Gemini /v1beta generateContent 官方生图适配器。
type Adapter struct {
	name         string
	vault        vault.Vault
	accounts     map[string]AccountConfig
	capabilities domain.CapabilitySet
	defaultModel string
	httpClient   *http.Client
	refLoader    ReferenceLoader
	clock        func() time.Time

	baseCtx    context.Context
	baseCancel context.CancelFunc

	seq      atomic.Uint64
	mu       sync.RWMutex
	byJob    map[jobKey]*jobRecord
	byIdem   map[idemKey]*jobRecord
	inFlight map[idemKey]*inFlightCall
}

// New 创建标准 Gemini 官方生图适配器实例。
func New(cfg Config) *Adapter {
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = DefaultProviderName
	}
	caps := cloneCapabilities(cfg.Capabilities)
	if len(caps.MediaKinds) == 0 {
		caps.MediaKinds = []domain.MediaKind{domain.MediaImage}
	}
	if caps.MaxReferences == 0 {
		caps.MaxReferences = DefaultMaxReferences
	}
	defaultModel := strings.TrimSpace(cfg.DefaultModel)
	if defaultModel == "" && len(caps.Models) > 0 {
		defaultModel = caps.Models[0]
	}
	if defaultModel == "" {
		defaultModel = DefaultModel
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
			copied.Headers = maps.Clone(acc.Headers)
		}
		if len(acc.ModelMap) > 0 {
			copied.ModelMap = maps.Clone(acc.ModelMap)
		}
		accounts[id] = copied
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Adapter{
		name:         name,
		vault:        cfg.Vault,
		accounts:     accounts,
		capabilities: caps,
		defaultModel: defaultModel,
		httpClient:   httpClient,
		refLoader:    cfg.ReferenceLoader,
		clock:        clock,
		baseCtx:      baseCtx,
		baseCancel:   baseCancel,
		byJob:        make(map[jobKey]*jobRecord),
		byIdem:       make(map[idemKey]*jobRecord),
		inFlight:     make(map[idemKey]*inFlightCall),
	}
}

// Close 取消所有仍在后台等待响应的上游请求。
func (a *Adapter) Close() error {
	if a != nil && a.baseCancel != nil {
		a.baseCancel()
	}
	return nil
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

// Prepare 校验参数、读取 Vault 密钥并加载参考图，构造 /v1beta generateContent 载荷（零扣费）。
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

	model, reqBody, err := buildRequest(ctx, a.capabilities, acc, a.defaultModel, a.refLoader, spec)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}
	targetURL, err := resolveGenerateContentURL(acc.BaseURL, model)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	return adapter.PreparedPayload{
		Provider:  a.name,
		AccountID: accountID,
		Params: map[string]any{
			paramRequestBody:    reqBody,
			paramTargetURL:      targetURL,
			paramIdempotencyKey: strings.TrimSpace(spec.IdempotencyKey),
		},
	}, nil
}

// Submit 发起 generateContent 请求；若上游在提交超时前完成则直接返回终态结果，
// 若仍在生成中则平滑交接给 Poll 轮询，避免同步长耗时被 SubmitTimeout 误杀或重复提交。
func (a *Adapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	acc, err := a.accountConfig(prepared.AccountID)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	reqBody, ok := prepared.Params[paramRequestBody].(generateContentRequest)
	if !ok {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing request body", ErrInvalidParameter)
	}
	targetURL, ok := prepared.Params[paramTargetURL].(string)
	if !ok || strings.TrimSpace(targetURL) == "" {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing target url", ErrInvalidParameter)
	}
	apiKey, err := a.readAPIKey(acc)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}

	idem, _ := prepared.Params[paramIdempotencyKey].(string)
	idem = strings.TrimSpace(idem)

	var (
		call     *inFlightCall
		iKey     idemKey
		isLeader bool
	)
	if idem != "" {
		iKey = idemKey{AccountID: prepared.AccountID, IdempotencyKey: idem}
		a.mu.Lock()
		if existing, found := a.byIdem[iKey]; found {
			receipt := existing.Receipt
			a.mu.Unlock()
			return receipt, nil
		}
		if inflight, active := a.inFlight[iKey]; active {
			call = inflight
			a.mu.Unlock()
		} else {
			jobID := a.deterministicJobID(prepared.AccountID, idem)
			rec := &jobRecord{
				Receipt: adapter.UpstreamReceipt{
					Provider:      a.name,
					AccountID:     prepared.AccountID,
					UpstreamJobID: jobID,
				},
				IdemKey: idem,
				done:    make(chan struct{}),
			}
			call = &inFlightCall{done: rec.done, rec: rec}
			a.inFlight[iKey] = call
			isLeader = true
			a.mu.Unlock()
		}
	} else {
		jobID := a.deterministicJobID(prepared.AccountID, "")
		rec := &jobRecord{
			Receipt: adapter.UpstreamReceipt{
				Provider:      a.name,
				AccountID:     prepared.AccountID,
				UpstreamJobID: jobID,
			},
			done: make(chan struct{}),
		}
		call = &inFlightCall{done: rec.done, rec: rec}
		isLeader = true
	}

	var httpCancel context.CancelFunc
	if isLeader {
		reqTimeout := acc.Timeout
		if reqTimeout <= 0 {
			reqTimeout = DefaultTimeout
		}
		var httpCtx context.Context
		httpCtx, httpCancel = context.WithTimeout(a.baseCtx, reqTimeout)
		go a.runGenerateInBackground(httpCtx, httpCancel, prepared.AccountID, acc, targetURL, apiKey, idem, iKey, reqBody, call)
	}

	handoffCh, stopTimer := submitHandoffTimer(ctx)
	defer stopTimer()

	select {
	case <-call.done:
		a.mu.RLock()
		submitErr := call.submitErr
		receipt := call.rec.Receipt
		a.mu.RUnlock()
		if submitErr != nil {
			return adapter.UpstreamReceipt{}, submitErr
		}
		return receipt, nil

	case <-handoffCh:
		return a.handoffOrFinish(prepared.AccountID, idem, iKey, call)

	case <-ctx.Done():
		if errors.Is(ctx.Err(), context.Canceled) {
			if isLeader && httpCancel != nil {
				httpCancel()
				<-call.done
			}
			return adapter.UpstreamReceipt{}, ctx.Err()
		}
		return a.handoffOrFinish(prepared.AccountID, idem, iKey, call)
	}
}

func (a *Adapter) runGenerateInBackground(
	httpCtx context.Context,
	httpCancel context.CancelFunc,
	accountID string,
	acc AccountConfig,
	targetURL string,
	apiKey string,
	idem string,
	iKey idemKey,
	reqBody generateContentRequest,
	call *inFlightCall,
) {
	defer httpCancel()

	resolved, submitErr := a.executeGenerateContent(httpCtx, acc, targetURL, apiKey, reqBody)

	a.mu.Lock()
	rec := call.rec
	if submitErr != nil {
		if rec.handedOff || isTerminalNonFailoverError(submitErr) {
			rec.Result = &resolvedJobState{
				Phase:      domain.PhaseFailed,
				Progress:   100,
				ErrorCode:  errorCodeFor(submitErr),
				ErrorText:  redactWithSecrets(submitErr.Error(), apiKey),
				CreditCost: 0,
			}
			a.byJob[jobKey{AccountID: accountID, UpstreamJobID: rec.Receipt.UpstreamJobID}] = rec
			if idem != "" {
				a.byIdem[iKey] = rec
			}
		} else {
			call.submitErr = submitErr
		}
	} else {
		rec.Result = resolved
		a.byJob[jobKey{AccountID: accountID, UpstreamJobID: rec.Receipt.UpstreamJobID}] = rec
		if idem != "" {
			a.byIdem[iKey] = rec
		}
	}
	if idem != "" {
		if cur, ok := a.inFlight[iKey]; ok && cur == call {
			delete(a.inFlight, iKey)
		}
	}
	close(call.done)
	a.mu.Unlock()
}

func (a *Adapter) handoffOrFinish(
	accountID string,
	idem string,
	iKey idemKey,
	call *inFlightCall,
) (adapter.UpstreamReceipt, error) {
	a.mu.Lock()
	defer a.mu.Unlock()

	if call.submitErr != nil {
		return adapter.UpstreamReceipt{}, call.submitErr
	}
	rec := call.rec
	if rec.Result != nil {
		return rec.Receipt, nil
	}
	rec.handedOff = true
	a.byJob[jobKey{AccountID: accountID, UpstreamJobID: rec.Receipt.UpstreamJobID}] = rec
	if idem != "" {
		a.byIdem[iKey] = rec
	}
	return rec.Receipt, nil
}

// Poll 返回已缓存终态或在途请求运行状态。
func (a *Adapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return adapter.UpstreamStatus{}, err
		}
	}
	if _, err := a.accountConfig(receipt.AccountID); err != nil {
		return adapter.UpstreamStatus{}, err
	}
	jobID := strings.TrimSpace(receipt.UpstreamJobID)
	if jobID == "" {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: empty upstream job id", ErrInvalidParameter)
	}

	jKey := jobKey{AccountID: receipt.AccountID, UpstreamJobID: jobID}
	a.mu.RLock()
	rec, found := a.byJob[jKey]
	if !found {
		a.mu.RUnlock()
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: account=%s job=%s", ErrTaskNotFound, receipt.AccountID, jobID)
	}
	if rec.Result != nil {
		status := toUpstreamStatus(*rec.Result)
		a.mu.RUnlock()
		return status, nil
	}
	a.mu.RUnlock()

	return adapter.UpstreamStatus{
		Phase:    domain.PhaseRunning,
		Progress: 50,
	}, nil
}

// Reconcile 按 (accountID, idempotencyKey) 返回原账号在途或终态记录，绝不重发请求。
func (a *Adapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return adapter.UpstreamStatus{}, err
		}
	}
	if _, err := a.accountConfig(accountID); err != nil {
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
	if rec.Result != nil {
		status := toUpstreamStatus(*rec.Result)
		a.mu.RUnlock()
		return status, nil
	}
	a.mu.RUnlock()

	return adapter.UpstreamStatus{
		Phase:    domain.PhaseRunning,
		Progress: 50,
	}, nil
}

// Quota 返回 ErrQuotaUnsupported（Gemini API 不提供余额查询接口）。
func (a *Adapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return adapter.QuotaSnapshot{}, err
		}
	}
	if _, err := a.accountConfig(accountID); err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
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

func (a *Adapter) deterministicJobID(accountID string, idem string) string {
	if idem != "" {
		sum := sha256.Sum256([]byte(accountID + "\x00" + idem))
		return "gemini-" + hex.EncodeToString(sum[:8])
	}
	n := a.seq.Add(1)
	return "gemini-" + accountID + "-" + strconv.FormatUint(n, 10)
}

func isTerminalNonFailoverError(err error) bool {
	if errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
		return false
	}
	return errors.Is(err, ErrContentBlocked) || errors.Is(err, ErrBadRequest)
}

func submitHandoffTimer(ctx context.Context) (<-chan time.Time, func()) {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		return nil, func() {}
	}
	remaining := time.Until(deadline)
	margin := min(2*time.Second, remaining/5)
	waitDur := remaining - margin
	if waitDur < 0 {
		waitDur = 0
	}
	timer := time.NewTimer(waitDur)
	return timer.C, func() { timer.Stop() }
}
