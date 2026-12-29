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

	defaultMaxTerminalRecords = 1024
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

	maxTerminalRecords int

	baseCtx    context.Context
	baseCancel context.CancelFunc
	bgWG       sync.WaitGroup

	seq           atomic.Uint64
	mu            sync.RWMutex
	byJob         map[jobKey]*jobRecord
	byIdem        map[idemKey]*jobRecord
	terminalOrder []jobKey
	inFlight      map[idemKey]*inFlightCall
}

// New 创建标准 Gemini 官方生图适配器实例。
func New(cfg Config) *Adapter {
	name := strings.TrimSpace(cfg.Name)
	if name == "" {
		name = DefaultProviderName
	}
	caps := normalizeCapabilities(cfg.Capabilities)
	defaultModel := strings.TrimSpace(cfg.DefaultModel)
	if defaultModel == "" && len(caps.Models) > 0 {
		defaultModel = caps.Models[0]
	}
	if defaultModel == "" {
		defaultModel = DefaultModel
	}
	providerBaseURL := strings.TrimSpace(cfg.BaseURL)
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
		copied.BaseURL = strings.TrimSpace(acc.BaseURL)
		if copied.BaseURL == "" {
			copied.BaseURL = providerBaseURL
		}
		if len(acc.Headers) > 0 {
			copied.Headers = maps.Clone(acc.Headers)
		}
		copied.ModelMap = mergeModelMaps(cfg.ModelMap, acc.ModelMap)
		if acc.Capabilities != nil {
			normAccCaps := normalizeCapabilities(*acc.Capabilities)
			copied.Capabilities = &normAccCaps
		}
		accounts[id] = copied
	}

	baseCtx, baseCancel := context.WithCancel(context.Background())
	return &Adapter{
		name:               name,
		vault:              cfg.Vault,
		accounts:           accounts,
		capabilities:       caps,
		defaultModel:       defaultModel,
		httpClient:         httpClient,
		refLoader:          cfg.ReferenceLoader,
		clock:              clock,
		maxTerminalRecords: defaultMaxTerminalRecords,
		baseCtx:            baseCtx,
		baseCancel:         baseCancel,
		byJob:              make(map[jobKey]*jobRecord),
		byIdem:             make(map[idemKey]*jobRecord),
		inFlight:           make(map[idemKey]*inFlightCall),
	}
}

func normalizeCapabilities(in domain.CapabilitySet) domain.CapabilitySet {
	caps := cloneCapabilities(in)
	if len(caps.MediaKinds) == 0 {
		caps.MediaKinds = []domain.MediaKind{domain.MediaImage}
	}
	if caps.MaxReferences == 0 {
		caps.MaxReferences = DefaultMaxReferences
	}
	return caps
}

func mergeModelMaps(base, override map[string]string) map[string]string {
	if len(base) == 0 && len(override) == 0 {
		return nil
	}
	merged := make(map[string]string, len(base)+len(override))
	maps.Copy(merged, base)
	maps.Copy(merged, override)
	return merged
}

// Close 取消所有仍在后台等待响应的上游请求并等待后台协程退出。
func (a *Adapter) Close() error {
	if a == nil {
		return nil
	}
	if a.baseCancel != nil {
		a.baseCancel()
	}
	a.bgWG.Wait()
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

	caps := a.capabilities
	if acc.Capabilities != nil {
		caps = *acc.Capabilities
	}
	model, reqBody, err := buildRequest(ctx, caps, acc, a.defaultModel, a.refLoader, spec)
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
	if err := ctx.Err(); err != nil {
		return adapter.UpstreamReceipt{}, err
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

	reqTimeout := acc.Timeout
	if reqTimeout <= 0 {
		reqTimeout = DefaultTimeout
	}

	var (
		call       *inFlightCall
		iKey       idemKey
		isLeader   bool
		httpCtx    context.Context
		httpCancel context.CancelFunc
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
			inflight.waiters++
			call = inflight
			a.mu.Unlock()
		} else {
			if err := a.baseCtx.Err(); err != nil {
				a.mu.Unlock()
				return adapter.UpstreamReceipt{}, err
			}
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
			httpCtx, httpCancel = context.WithTimeout(a.baseCtx, reqTimeout)
			call = &inFlightCall{done: rec.done, rec: rec, waiters: 1, httpCancel: httpCancel}
			a.inFlight[iKey] = call
			a.bgWG.Add(1)
			isLeader = true
			a.mu.Unlock()
		}
	} else {
		a.mu.Lock()
		if err := a.baseCtx.Err(); err != nil {
			a.mu.Unlock()
			return adapter.UpstreamReceipt{}, err
		}
		jobID := a.deterministicJobID(prepared.AccountID, "")
		rec := &jobRecord{
			Receipt: adapter.UpstreamReceipt{
				Provider:      a.name,
				AccountID:     prepared.AccountID,
				UpstreamJobID: jobID,
			},
			done: make(chan struct{}),
		}
		httpCtx, httpCancel = context.WithTimeout(a.baseCtx, reqTimeout)
		call = &inFlightCall{done: rec.done, rec: rec, waiters: 1, httpCancel: httpCancel}
		a.bgWG.Add(1)
		isLeader = true
		a.mu.Unlock()
	}

	if isLeader {
		go a.runGenerateInBackground(httpCtx, httpCancel, prepared.AccountID, acc, targetURL, apiKey, idem, iKey, reqBody, call)
	}

	handoffCh, stopTimer := submitHandoffTimer(ctx)
	defer stopTimer()

	select {
	case <-call.done:
		return a.finishCall(call)

	case <-handoffCh:
		return a.handoffOrFinish(prepared.AccountID, idem, iKey, call)

	case <-ctx.Done():
		select {
		case <-call.done:
			return a.finishCall(call)
		default:
		}
		if errors.Is(ctx.Err(), context.Canceled) {
			return a.cancelWaiter(ctx.Err(), call)
		}
		return a.handoffOrFinish(prepared.AccountID, idem, iKey, call)
	}
}

func (a *Adapter) finishCall(call *inFlightCall) (adapter.UpstreamReceipt, error) {
	a.mu.RLock()
	submitErr := call.submitErr
	receipt := call.rec.Receipt
	a.mu.RUnlock()
	if submitErr != nil {
		return adapter.UpstreamReceipt{}, submitErr
	}
	return receipt, nil
}

func (a *Adapter) cancelWaiter(cancelErr error, call *inFlightCall) (adapter.UpstreamReceipt, error) {
	a.mu.Lock()
	if call.submitErr != nil {
		err := call.submitErr
		a.mu.Unlock()
		return adapter.UpstreamReceipt{}, err
	}
	if call.rec.Result != nil {
		receipt := call.rec.Receipt
		a.mu.Unlock()
		return receipt, nil
	}
	call.waiters--
	shouldAbortHTTP := call.waiters <= 0 && !call.rec.handedOff && call.httpCancel != nil
	abortFn := call.httpCancel
	a.mu.Unlock()

	if shouldAbortHTTP {
		abortFn()
		<-call.done
		a.mu.RLock()
		if call.submitErr != nil {
			err := call.submitErr
			a.mu.RUnlock()
			return adapter.UpstreamReceipt{}, err
		}
		if call.rec.Result != nil {
			receipt := call.rec.Receipt
			a.mu.RUnlock()
			return receipt, nil
		}
		a.mu.RUnlock()
	}
	return adapter.UpstreamReceipt{}, cancelErr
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
	defer a.bgWG.Done()
	defer httpCancel()

	resolved, submitErr := a.executeGenerateContent(httpCtx, acc, targetURL, apiKey, reqBody)

	a.mu.Lock()
	rec := call.rec
	jKey := jobKey{AccountID: accountID, UpstreamJobID: rec.Receipt.UpstreamJobID}
	if submitErr != nil {
		// 仅在明确确认请求未被上游受理时允许提交前故障转移；
		// 取消信号可能在 POST 发出后才到达，必须记录终态以防止重试导致重复扣费。
		preCommitFailover := !rec.handedOff && errors.Is(submitErr, adapter.ErrSubmitRejectedBeforeCommit)
		if !preCommitFailover {
			rec.Result = &resolvedJobState{
				Phase:      domain.PhaseFailed,
				Progress:   100,
				ErrorCode:  errorCodeFor(submitErr),
				ErrorText:  redactWithSecrets(submitErr.Error(), apiKey),
				CreditCost: 0,
			}
			a.recordTerminalLocked(jKey, idem, iKey, rec)
		} else {
			call.submitErr = submitErr
		}
	} else {
		rec.Result = resolved
		a.recordTerminalLocked(jKey, idem, iKey, rec)
	}
	if idem != "" {
		if cur, ok := a.inFlight[iKey]; ok && cur == call {
			delete(a.inFlight, iKey)
		}
	}
	close(call.done)
	a.mu.Unlock()
}

func (a *Adapter) recordTerminalLocked(jKey jobKey, idem string, iKey idemKey, rec *jobRecord) {
	a.byJob[jKey] = rec
	if idem != "" {
		a.byIdem[iKey] = rec
	}
	a.terminalOrder = append(a.terminalOrder, jKey)
	limit := a.maxTerminalRecords
	if limit <= 0 {
		limit = defaultMaxTerminalRecords
	}
	for len(a.terminalOrder) > limit {
		oldKey := a.terminalOrder[0]
		a.terminalOrder[0] = jobKey{}
		a.terminalOrder = a.terminalOrder[1:]
		oldRec, ok := a.byJob[oldKey]
		if !ok || oldRec.Result == nil {
			continue
		}
		delete(a.byJob, oldKey)
		if oldRec.IdemKey != "" {
			oldIKey := idemKey{AccountID: oldKey.AccountID, IdempotencyKey: oldRec.IdemKey}
			if cur, exists := a.byIdem[oldIKey]; exists && cur == oldRec {
				delete(a.byIdem, oldIKey)
			}
		}
	}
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

	iKey := idemKey{AccountID: accountID, IdempotencyKey: idem}
	a.mu.RLock()
	rec, found := a.byIdem[iKey]
	if !found {
		if _, active := a.inFlight[iKey]; active {
			a.mu.RUnlock()
			return adapter.UpstreamStatus{
				Phase:    domain.PhaseRunning,
				Progress: 50,
			}, nil
		}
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
