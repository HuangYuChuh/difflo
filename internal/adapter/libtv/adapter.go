package libtv

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

var _ adapter.ProviderAdapter = (*Adapter)(nil)

var (
	ErrAccountNotConfigured = errors.New("libtv: account not configured")
	ErrAccountNotReady      = errors.New("libtv: account is not ready")
	ErrInvalidReceipt       = errors.New("libtv: invalid upstream receipt")
	ErrTaskNotFound         = errors.New("libtv: upstream task not found during reconcile")
)

// ReferenceAsset 保存预上传到 LibTV OSS 所需的参考图原始字节。
type ReferenceAsset struct {
	Filename    string
	ContentType string
	Data        []byte
}

// ReferenceLoader 按 reference_id 加载参考图内容（用于测试或本地/存储桥接）。
type ReferenceLoader func(ctx context.Context, refID string) (ReferenceAsset, error)

// AccountConfig 描述单个 LibTV 账号的独立配置。
type AccountConfig struct {
	ExpectedMember bool
	ProjectPrefix  string
}

// Config 定义 LibTV 官方 Remote HTTP MCP 适配器的构造参数。
type Config struct {
	MCPEndpoint     string
	Vault           vault.Vault
	HTTPClient      *http.Client
	BypassProxy     *bool
	Accounts        map[string]AccountConfig
	ReferenceLoader ReferenceLoader
	Clock           func() time.Time
}

type submittedTaskMeta struct {
	AccountID      string
	IdempotencyKey string
	ProjectUUID    string
	TaskID         string
	NodeID         string
	SubmittedAt    time.Time
}

// Adapter 实现基于 LibTV 官方 Remote HTTP MCP 的 ProviderAdapter。
type Adapter struct {
	oauth      *OAuthClient
	mcp        *MCPClient
	httpClient *http.Client
	accounts   map[string]AccountConfig
	refLoader  ReferenceLoader
	clock      func() time.Time

	mu             sync.RWMutex
	submittedByKey map[string]submittedTaskMeta
	projectCache   map[string]string
	nodeByReceipt  map[string]string
}

// New 创建 LibTV 官方 Remote HTTP MCP 适配器实例。
func New(cfg Config) *Adapter {
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		bypassProxy := true
		if cfg.BypassProxy != nil {
			bypassProxy = *cfg.BypassProxy
		}
		httpClient = NewHTTPClient(60*time.Second, bypassProxy)
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	mcpEndpoint := strings.TrimSpace(cfg.MCPEndpoint)
	if mcpEndpoint == "" {
		mcpEndpoint = DefaultMCPEndpointURL()
	}
	accounts := make(map[string]AccountConfig, len(cfg.Accounts))
	for id, acc := range cfg.Accounts {
		accounts[id] = acc
	}
	return &Adapter{
		oauth:          NewOAuthClient(cfg.Vault, httpClient, clock),
		mcp:            NewMCPClient(mcpEndpoint, httpClient),
		httpClient:     httpClient,
		accounts:       accounts,
		refLoader:      cfg.ReferenceLoader,
		clock:          clock,
		submittedByKey: make(map[string]submittedTaskMeta),
		projectCache:   make(map[string]string),
		nodeByReceipt:  make(map[string]string),
	}
}

// OAuth 返回底层 OAuth 2.1 客户端，供上层执行授权发现、PKCE 与凭据绑定。
func (a *Adapter) OAuth() *OAuthClient {
	return a.oauth
}

// MCPEndpoint 返回当前适配器绑定的 Remote HTTP MCP 端点 URL。
func (a *Adapter) MCPEndpoint() string {
	return a.mcp.Endpoint()
}

func (a *Adapter) Name() string {
	return ProviderName
}

func (a *Adapter) Channel() domain.ChannelKind {
	return domain.ChannelOfficialMCP
}

func (a *Adapter) Capabilities() domain.CapabilitySet {
	return CapabilitySet()
}

// Prepare 校验账号健康状态、解析/创建周工作区并预上传参考图，失败无扣费影响。
func (a *Adapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}
	idemKey, err := resolveIdempotencyKey(spec.IdempotencyKey)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}
	if _, err := BuildCreateNodeParams(spec, "placeholder-project", nil, idemKey); err != nil {
		return adapter.PreparedPayload{}, err
	}

	token, err := a.oauth.ValidAccessToken(ctx, accountID)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	if err := a.verifyDoctor(ctx, accountID, token, acc); err != nil {
		return adapter.PreparedPayload{}, err
	}

	projectUUID, err := a.resolveWeeklyProject(ctx, accountID, token, acc)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	uploadedAssets := make(map[string]string, len(spec.ReferenceIDs))
	for _, refID := range spec.ReferenceIDs {
		trimmedRef := strings.TrimSpace(refID)
		if trimmedRef == "" {
			continue
		}
		nodeID, err := a.uploadReferenceAsset(ctx, accountID, token, projectUUID, trimmedRef)
		if err != nil {
			return adapter.PreparedPayload{}, err
		}
		uploadedAssets[trimmedRef] = nodeID
	}

	createArgs, err := BuildCreateNodeParams(spec, projectUUID, uploadedAssets, idemKey)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	return adapter.PreparedPayload{
		Provider:       ProviderName,
		AccountID:      accountID,
		UploadedAssets: uploadedAssets,
		Params: map[string]any{
			"project_uuid":     projectUUID,
			"idempotency_key":  idemKey,
			"create_node_args": createArgs,
		},
	}, nil
}

// Submit 调用 create_node 正式提交任务，返回不可变凭据 <project_uuid>:<task_id>。
func (a *Adapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	if _, err := a.accountConfig(prepared.AccountID); err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	projectUUID, _ := prepared.Params["project_uuid"].(string)
	idemKey, _ := prepared.Params["idempotency_key"].(string)
	createArgs, ok := prepared.Params["create_node_args"].(map[string]any)
	if !ok || strings.TrimSpace(projectUUID) == "" {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing create_node_args", ErrInvalidParameter)
	}
	idemKey, err := resolveIdempotencyKey(idemKey)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	createArgs["projectId"] = projectUUID
	createArgs["idempotencyKey"] = idemKey

	token, err := a.oauth.ValidAccessToken(ctx, prepared.AccountID)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}

	raw, err := a.mcp.CallTool(ctx, prepared.AccountID, token, "create_node", createArgs)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}

	var resp struct {
		TaskID          string `json:"taskId"`
		TaskIDSnake     string `json:"task_id"`
		NodeID          string `json:"nodeId"`
		NodeIDSnake     string `json:"node_id"`
		ProjectID       string `json:"projectId"`
		ProjectUUID     string `json:"projectUuid"`
		Plan            *struct {
			NodeID string `json:"nodeId"`
		} `json:"plan"`
		OperationResult *struct {
			SubjectNodeID string `json:"subjectNodeId"`
		} `json:"operationResult"`
	}
	if err := json.Unmarshal(raw, &resp); err != nil {
		return adapter.UpstreamReceipt{}, fmt.Errorf("libtv submit decode create_node: %s", vault.Redact(err.Error()))
	}
	taskID := firstNonEmpty(resp.TaskID, resp.TaskIDSnake)
	if taskID == "" {
		return adapter.UpstreamReceipt{}, errors.New("libtv submit: create_node returned empty task_id")
	}
	if resolvedProj := firstNonEmpty(resp.ProjectID, resp.ProjectUUID); resolvedProj != "" {
		projectUUID = resolvedProj
	}
	var planNodeID, opNodeID string
	if resp.Plan != nil {
		planNodeID = resp.Plan.NodeID
	}
	if resp.OperationResult != nil {
		opNodeID = resp.OperationResult.SubjectNodeID
	}
	nodeID := firstNonEmpty(resp.NodeID, resp.NodeIDSnake, planNodeID, opNodeID)

	receiptID := formatReceiptID(projectUUID, taskID)
	a.saveSubmittedTask(prepared.AccountID, idemKey, submittedTaskMeta{
		AccountID:      prepared.AccountID,
		IdempotencyKey: idemKey,
		ProjectUUID:    projectUUID,
		TaskID:         taskID,
		NodeID:         nodeID,
		SubmittedAt:    a.clock(),
	})
	if nodeID != "" {
		a.mu.Lock()
		if len(a.nodeByReceipt) >= maxSubmittedCacheSize {
			clear(a.nodeByReceipt)
		}
		a.nodeByReceipt[receiptID] = nodeID
		a.mu.Unlock()
	}

	return adapter.UpstreamReceipt{
		Provider:      ProviderName,
		AccountID:     prepared.AccountID,
		UpstreamJobID: receiptID,
	}, nil
}

// Poll 在原账号上查询 task_status，终态 SUCCEEDED 后调用 read_node 并校验产物域名。
func (a *Adapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	if _, err := a.accountConfig(receipt.AccountID); err != nil {
		return adapter.UpstreamStatus{}, err
	}
	projectUUID, taskID, err := parseReceiptID(receipt.UpstreamJobID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	token, err := a.oauth.ValidAccessToken(ctx, receipt.AccountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	a.mu.RLock()
	cachedNodeID := a.nodeByReceipt[receipt.UpstreamJobID]
	a.mu.RUnlock()
	return a.pollTask(ctx, receipt.AccountID, token, projectUUID, taskID, cachedNodeID)
}

// Reconcile 在原账号上通过幂等记录安全对账，严禁换号重发。
func (a *Adapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	if _, err := a.accountConfig(accountID); err != nil {
		return adapter.UpstreamStatus{}, err
	}
	idemKey := strings.TrimSpace(idempotencyKey)
	if idemKey == "" {
		return adapter.UpstreamStatus{}, ErrInvalidIdempotencyKey
	}

	meta, ok := a.loadSubmittedTask(accountID, idemKey)
	if !ok {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: account=%s key=%s", ErrTaskNotFound, accountID, idemKey)
	}

	token, err := a.oauth.ValidAccessToken(ctx, accountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	return a.pollTask(ctx, accountID, token, meta.ProjectUUID, meta.TaskID, meta.NodeID)
}

const maxSubmittedCacheSize = 2048

func (a *Adapter) saveSubmittedTask(accountID, idemKey string, meta submittedTaskMeta) {
	mapKey := reconcileMapKey(accountID, idemKey)
	a.mu.Lock()
	if len(a.submittedByKey) >= maxSubmittedCacheSize {
		clear(a.submittedByKey)
	}
	a.submittedByKey[mapKey] = meta
	a.mu.Unlock()

	if a.oauth != nil && a.oauth.vault != nil {
		if raw, err := json.Marshal(meta); err == nil {
			_ = a.oauth.vault.Set("libtv/reconcile/"+accountID+"/"+idemKey, vault.NewSecretString(string(raw)))
		}
	}
}

func (a *Adapter) loadSubmittedTask(accountID, idemKey string) (submittedTaskMeta, bool) {
	mapKey := reconcileMapKey(accountID, idemKey)
	a.mu.RLock()
	meta, ok := a.submittedByKey[mapKey]
	a.mu.RUnlock()
	if ok {
		return meta, true
	}
	if a.oauth != nil && a.oauth.vault != nil {
		if secret, err := a.oauth.vault.Get("libtv/reconcile/" + accountID + "/" + idemKey); err == nil {
			var stored submittedTaskMeta
			if json.Unmarshal([]byte(secret.Expose()), &stored) == nil {
				a.mu.Lock()
				a.submittedByKey[mapKey] = stored
				a.mu.Unlock()
				return stored, true
			}
		}
	}
	return submittedTaskMeta{}, false
}

// Quota 返回 ErrQuotaUnsupported，表示 LibTV 为黑盒订阅渠道。
func (a *Adapter) Quota(_ context.Context, accountID string) (adapter.QuotaSnapshot, error) {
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



func resolveIdempotencyKey(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		buf := make([]byte, 12)
		if _, err := io.ReadFull(rand.Reader, buf); err != nil {
			return "", fmt.Errorf("libtv: generate idempotency key: %s", vault.Redact(err.Error()))
		}
		return "libtv:" + hex.EncodeToString(buf), nil
	}
	if !IdempotencyKeyRegex.MatchString(trimmed) {
		return "", ErrInvalidIdempotencyKey
	}
	return trimmed, nil
}

func formatReceiptID(projectUUID, taskID string) string {
	return strings.TrimSpace(projectUUID) + ":" + strings.TrimSpace(taskID)
}

func parseReceiptID(upstreamJobID string) (string, string, error) {
	projectUUID, taskID, ok := strings.Cut(strings.TrimSpace(upstreamJobID), ":")
	if !ok || strings.TrimSpace(projectUUID) == "" || strings.TrimSpace(taskID) == "" {
		return "", "", fmt.Errorf("%w: %q", ErrInvalidReceipt, upstreamJobID)
	}
	return strings.TrimSpace(projectUUID), strings.TrimSpace(taskID), nil
}

func reconcileMapKey(accountID, idempotencyKey string) string {
	return accountID + "\x00" + idempotencyKey
}

func mapTaskPhase(raw string) domain.JobPhase {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "SUCCEEDED", "SUCCESS", "COMPLETED", "DONE":
		return domain.PhaseSucceeded
	case "FAILED", "FAIL", "ERROR", "REJECTED":
		return domain.PhaseFailed
	case "CANCELED", "CANCELLED":
		return domain.PhaseCanceled
	case "QUEUED", "PENDING", "INIT":
		return domain.PhaseQueued
	default:
		return domain.PhaseRunning
	}
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
