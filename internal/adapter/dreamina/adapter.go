package dreamina

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	ProviderName        = "dreamina"
	defaultBinary       = "dreamina"
	defaultImageModel   = "5.0"
	defaultVideoModel   = "seedance-2"
	defaultListLimit    = 20
	reconcileScanWindow = 15 * time.Minute
)

var (
	ErrAccountNotConfigured = errors.New("dreamina: account not configured")
	ErrUserIDMismatch       = errors.New("dreamina: isolated account user_id mismatch")
	ErrInvalidParameter     = errors.New("dreamina: invalid generation parameter")
	ErrTaskNotFound         = errors.New("dreamina: upstream task not found during reconcile")
)

var supportedRatios = []string{
	"21:9", "16:9", "3:2", "4:3", "1:1", "3:4", "2:3", "9:16",
}

// modelResolutions 映射 Dreamina 官方 CLI 支持的图片模型与 --resolution_type 合法值。
var modelResolutions = map[string][]string{
	"3.0":    {"1k", "2k"},
	"3.1":    {"1k", "2k"},
	"4.0":    {"2k", "4k"},
	"4.1":    {"2k", "4k"},
	"4.5":    {"2k", "4k"},
	"5.0":    {"2k", "4k"},
	"5.0Pro": {"1.5k", "2k", "4k"},
}

// AccountConfig 描述单个 Dreamina 账号的隔离运行目录与校验身份。
type AccountConfig struct {
	HomeDir        string
	ExpectedUserID int64
	ExtraEnv       map[string]string
}

// ExecResult 保存外部 CLI 命令严格分离后的 stdout 与 stderr。
type ExecResult struct {
	Stdout []byte
	Stderr []byte
}

// CommandRunner 抽象官方 dreamina CLI 执行器，严禁合并 stdout/stderr。
type CommandRunner interface {
	Run(ctx context.Context, binary string, args []string, env []string) (ExecResult, error)
}

type osCommandRunner struct{}

func (osCommandRunner) Run(ctx context.Context, binary string, args []string, env []string) (ExecResult, error) {
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = env
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err := cmd.Run()
	return ExecResult{
		Stdout: stdoutBuf.Bytes(),
		Stderr: stderrBuf.Bytes(),
	}, err
}

// Config 定义 Dreamina 官方 CLI 适配器的构造参数。
type Config struct {
	Binary   string
	Accounts map[string]AccountConfig
	Runner   CommandRunner
	Clock    func() time.Time
}

type submittedTaskMeta struct {
	AccountID      string
	IdempotencyKey string
	SubmitID       string
	TaskType       string
	SubmittedAt    time.Time
}

// Adapter 实现基于官方 dreamina CLI 的 ProviderAdapter。
type Adapter struct {
	binary   string
	accounts map[string]AccountConfig
	runner   CommandRunner
	clock    func() time.Time

	mu             sync.RWMutex
	submittedByKey map[string]submittedTaskMeta
}

// New 创建 Dreamina 官方 CLI 适配器实例。
func New(cfg Config) *Adapter {
	bin := strings.TrimSpace(cfg.Binary)
	if bin == "" {
		bin = defaultBinary
	}
	runner := cfg.Runner
	if runner == nil {
		runner = osCommandRunner{}
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	accounts := make(map[string]AccountConfig, len(cfg.Accounts))
	for id, acc := range cfg.Accounts {
		copied := acc
		if len(acc.ExtraEnv) > 0 {
			copied.ExtraEnv = make(map[string]string, len(acc.ExtraEnv))
			for k, v := range acc.ExtraEnv {
				copied.ExtraEnv[k] = v
			}
		}
		accounts[id] = copied
	}
	return &Adapter{
		binary:         bin,
		accounts:       accounts,
		runner:         runner,
		clock:          clock,
		submittedByKey: make(map[string]submittedTaskMeta),
	}
}

func (a *Adapter) Name() string {
	return ProviderName
}

func (a *Adapter) Channel() domain.ChannelKind {
	return domain.ChannelOfficialCLI
}

func (a *Adapter) Capabilities() domain.CapabilitySet {
	return domain.CapabilitySet{
		MediaKinds:     []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
		Models:         []string{"3.0", "3.1", "4.0", "4.1", "4.5", "5.0", "5.0Pro", "seedance-2"},
		AspectRatios:   slices.Clone(supportedRatios),
		Resolutions:    []string{"1k", "1.5k", "2k", "4k"},
		MaxDurationSec: 15,
		MaxReferences:  4,
		SupportsRelax:  false,
	}
}

type userCreditResponse struct {
	TotalCredit float64 `json:"total_credit"`
	UserID      int64   `json:"user_id"`
	UserName    string  `json:"user_name"`
	VIPLevel    string  `json:"vip_level"`
}

type submitResponse struct {
	SubmitID string `json:"submit_id"`
}

type queryResultResponse struct {
	SubmitID   string `json:"submit_id"`
	GenStatus  string `json:"gen_status"`
	FailReason string `json:"fail_reason"`
	ResultJSON struct {
		Images []struct {
			ItemID   string `json:"item_id"`
			ImageURL string `json:"image_url"`
			Width    int    `json:"width"`
			Height   int    `json:"height"`
		} `json:"images"`
		Videos []struct {
			ItemID   string `json:"item_id"`
			VideoURL string `json:"video_url"`
		} `json:"videos"`
	} `json:"result_json"`
	CreditCount float64 `json:"credit_count"`
	QueueInfo   struct {
		QueueIdx    int    `json:"queue_idx"`
		QueueStatus string `json:"queue_status"`
		QueueLength int    `json:"queue_length"`
	} `json:"queue_info"`
}

type listTaskItem struct {
	SubmitID     string `json:"submit_id"`
	GenTaskType  string `json:"gen_task_type"`
	GenStatus    string `json:"gen_status"`
	FailReason   string `json:"fail_reason"`
	Prompt       string `json:"prompt,omitempty"`
	CommerceInfo struct {
		CreditCount float64 `json:"credit_count"`
	} `json:"commerce_info"`
}

// Prepare 执行账号隔离校验（验证 user_id）与严格参数校验，不产生上游扣费。
func (a *Adapter) Prepare(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	args, taskType, err := buildSubmitArgs(spec)
	if err != nil {
		return adapter.PreparedPayload{}, err
	}

	// 验证账号隔离与登录态：若配置了 ExpectedUserID，则必须与 dreamina user_credit 返回的 user_id 一致。
	credit, err := a.fetchUserCredit(ctx, acc)
	if err != nil {
		return adapter.PreparedPayload{}, fmt.Errorf("dreamina prepare credit check failed: %w", err)
	}
	if acc.ExpectedUserID > 0 && credit.UserID != acc.ExpectedUserID {
		return adapter.PreparedPayload{}, fmt.Errorf(
			"%w: account %q expected user_id=%d, got %d",
			ErrUserIDMismatch, accountID, acc.ExpectedUserID, credit.UserID,
		)
	}

	return adapter.PreparedPayload{
		Provider:  ProviderName,
		AccountID: accountID,
		Params: map[string]any{
			"args":            args,
			"task_type":       taskType,
			"idempotency_key": strings.TrimSpace(spec.IdempotencyKey),
		},
	}, nil
}

// Submit 通过官方 CLI 以 --poll 0 异步提交任务，返回不可变 UpstreamReceipt。
func (a *Adapter) Submit(ctx context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	acc, err := a.accountConfig(prepared.AccountID)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}
	args, ok := prepared.Params["args"].([]string)
	if !ok || len(args) == 0 {
		return adapter.UpstreamReceipt{}, fmt.Errorf("%w: prepared payload missing CLI args", ErrInvalidParameter)
	}
	taskType, _ := prepared.Params["task_type"].(string)
	idemKey, _ := prepared.Params["idempotency_key"].(string)

	res, err := a.runJSONCommand(ctx, acc, args)
	if err != nil {
		return adapter.UpstreamReceipt{}, err
	}

	var parsed submitResponse
	if err := json.Unmarshal(res.Stdout, &parsed); err != nil {
		return adapter.UpstreamReceipt{}, fmt.Errorf("dreamina submit decode stdout: %w", err)
	}
	submitID := strings.TrimSpace(parsed.SubmitID)
	if submitID == "" {
		return adapter.UpstreamReceipt{}, errors.New("dreamina submit returned empty submit_id")
	}

	if idemKey != "" {
		a.mu.Lock()
		a.submittedByKey[idemKey] = submittedTaskMeta{
			AccountID:      prepared.AccountID,
			IdempotencyKey: idemKey,
			SubmitID:       submitID,
			TaskType:       taskType,
			SubmittedAt:    a.clock(),
		}
		a.mu.Unlock()
	}

	return adapter.UpstreamReceipt{
		Provider:      ProviderName,
		AccountID:     prepared.AccountID,
		UpstreamJobID: submitID,
	}, nil
}

// Poll 在原账号上调用 dreamina query_result 查询任务进度、媒体地址与精确扣费。
func (a *Adapter) Poll(ctx context.Context, receipt adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	acc, err := a.accountConfig(receipt.AccountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	submitID := strings.TrimSpace(receipt.UpstreamJobID)
	if submitID == "" {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: empty upstream submit_id", ErrInvalidParameter)
	}

	return a.queryResult(ctx, acc, submitID)
}

// Reconcile 在提交或轮询超时时于原账号对账，避免换号重发导致双扣费。
func (a *Adapter) Reconcile(ctx context.Context, accountID string, idempotencyKey string) (adapter.UpstreamStatus, error) {
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}

	idemKey := strings.TrimSpace(idempotencyKey)
	if idemKey != "" {
		a.mu.RLock()
		meta, ok := a.submittedByKey[idemKey]
		a.mu.RUnlock()
		if ok && meta.AccountID == accountID && meta.SubmitID != "" {
			return a.queryResult(ctx, acc, meta.SubmitID)
		}
	}

	res, err := a.runJSONCommand(ctx, acc, []string{"list_task", "--limit", strconv.Itoa(defaultListLimit)})
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}

	var tasks []listTaskItem
	if err := json.Unmarshal(res.Stdout, &tasks); err != nil {
		return adapter.UpstreamStatus{}, fmt.Errorf("dreamina list_task decode stdout: %w", err)
	}

	matched, ok := matchReconcileTask(tasks, idemKey)
	if !ok {
		return adapter.UpstreamStatus{}, fmt.Errorf("%w: account=%s key=%s", ErrTaskNotFound, accountID, idemKey)
	}

	// 找到 submit_id 后优先调用 query_result 获取完整签名媒体 URL。
	status, err := a.queryResult(ctx, acc, matched.SubmitID)
	if err == nil {
		if status.CreditCost <= 0 && matched.CommerceInfo.CreditCount > 0 {
			status.CreditCost = matched.CommerceInfo.CreditCount
		}
		return status, nil
	}

	// 若 query_result 暂不可达，退回到 list_task 的已确认状态与计费信息。
	phase := mapGenStatus(matched.GenStatus)
	return adapter.UpstreamStatus{
		Phase:      phase,
		Progress:   progressForPhase(phase),
		ErrorText:  vault.Redact(strings.TrimSpace(matched.FailReason)),
		CreditCost: matched.CommerceInfo.CreditCount,
	}, nil
}

// Quota 调用 dreamina user_credit 查询实时精确积分余额。
func (a *Adapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	acc, err := a.accountConfig(accountID)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}

	credit, err := a.fetchUserCredit(ctx, acc)
	if err != nil {
		return adapter.QuotaSnapshot{}, err
	}
	if acc.ExpectedUserID > 0 && credit.UserID != acc.ExpectedUserID {
		return adapter.QuotaSnapshot{}, fmt.Errorf(
			"%w: account %q expected user_id=%d, got %d",
			ErrUserIDMismatch, accountID, acc.ExpectedUserID, credit.UserID,
		)
	}

	return adapter.QuotaSnapshot{
		AccountID: accountID,
		Buckets: []domain.CreditBucket{
			{
				Kind:       domain.BucketMonthlySub,
				Remaining:  credit.TotalCredit,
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

func (a *Adapter) fetchUserCredit(ctx context.Context, acc AccountConfig) (userCreditResponse, error) {
	res, err := a.runJSONCommand(ctx, acc, []string{"user_credit"})
	if err != nil {
		return userCreditResponse{}, err
	}
	var parsed userCreditResponse
	if err := json.Unmarshal(res.Stdout, &parsed); err != nil {
		return userCreditResponse{}, fmt.Errorf("dreamina user_credit decode stdout: %w", err)
	}
	return parsed, nil
}

func (a *Adapter) queryResult(ctx context.Context, acc AccountConfig, submitID string) (adapter.UpstreamStatus, error) {
	res, err := a.runJSONCommand(ctx, acc, []string{"query_result", "--submit_id", submitID})
	if err != nil {
		return adapter.UpstreamStatus{}, err
	}
	var parsed queryResultResponse
	if err := json.Unmarshal(res.Stdout, &parsed); err != nil {
		return adapter.UpstreamStatus{}, fmt.Errorf("dreamina query_result decode stdout: %w", err)
	}

	phase := mapGenStatus(parsed.GenStatus)
	urls := make([]string, 0, len(parsed.ResultJSON.Images)+len(parsed.ResultJSON.Videos))
	for _, img := range parsed.ResultJSON.Images {
		if u := strings.TrimSpace(img.ImageURL); u != "" {
			urls = append(urls, u)
		}
	}
	for _, vid := range parsed.ResultJSON.Videos {
		if u := strings.TrimSpace(vid.VideoURL); u != "" {
			urls = append(urls, u)
		}
	}

	status := adapter.UpstreamStatus{
		Phase:      phase,
		Progress:   progressForPhase(phase),
		MediaURLs:  urls,
		CreditCost: parsed.CreditCount,
	}
	if phase == domain.PhaseFailed {
		status.ErrorCode = "dreamina_generation_failed"
		status.ErrorText = vault.Redact(strings.TrimSpace(parsed.FailReason))
		if status.ErrorText == "" {
			status.ErrorText = "dreamina upstream task failed"
		}
	}
	return status, nil
}

func (a *Adapter) runJSONCommand(ctx context.Context, acc AccountConfig, args []string) (ExecResult, error) {
	env := buildIsolatedEnv(acc)
	res, err := a.runner.Run(ctx, a.binary, args, env)
	if err != nil {
		stderrMsg := vault.Redact(strings.TrimSpace(string(res.Stderr)))
		if stderrMsg != "" {
			return ExecResult{}, fmt.Errorf("dreamina %s failed: %w (stderr: %s)", args[0], err, stderrMsg)
		}
		return ExecResult{}, fmt.Errorf("dreamina %s failed: %w", args[0], err)
	}
	res.Stdout = bytes.TrimSpace(res.Stdout)
	if len(res.Stdout) == 0 {
		return ExecResult{}, fmt.Errorf("dreamina %s returned empty stdout", args[0])
	}
	return res, nil
}

func buildSubmitArgs(spec domain.JobSpec) ([]string, string, error) {
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return nil, "", fmt.Errorf("%w: prompt is required", ErrInvalidParameter)
	}

	switch spec.Kind {
	case domain.MediaImage:
		model := strings.TrimSpace(spec.Model)
		if model == "" {
			model = defaultImageModel
		}
		allowedRes, ok := modelResolutions[model]
		if !ok {
			return nil, "", fmt.Errorf("%w: unsupported dreamina image model %q", ErrInvalidParameter, model)
		}

		resType := strings.ToLower(strings.TrimSpace(spec.Resolution))
		if resType == "" {
			resType = allowedRes[0]
		}
		if !slices.Contains(allowedRes, resType) {
			return nil, "", fmt.Errorf(
				"%w: resolution %q is not supported by dreamina model %q (allowed: %v)",
				ErrInvalidParameter, resType, model, allowedRes,
			)
		}

		args := []string{
			"text2image",
			"--prompt", prompt,
			"--model_version", model,
			"--resolution_type", resType,
			"--poll", "0",
		}
		if ratio := strings.TrimSpace(spec.AspectRatio); ratio != "" {
			if !slices.Contains(supportedRatios, ratio) {
				return nil, "", fmt.Errorf("%w: unsupported aspect ratio %q", ErrInvalidParameter, ratio)
			}
			args = append(args, "--ratio", ratio)
		}
		return args, "text2image", nil

	case domain.MediaVideo:
		model := strings.TrimSpace(spec.Model)
		if model == "" {
			model = defaultVideoModel
		}
		taskType := "text2video"
		if len(spec.ReferenceIDs) > 0 {
			taskType = "image2video"
		}
		args := []string{
			taskType,
			"--prompt", prompt,
			"--model_version", model,
			"--poll", "0",
		}
		if ratio := strings.TrimSpace(spec.AspectRatio); ratio != "" {
			if !slices.Contains(supportedRatios, ratio) {
				return nil, "", fmt.Errorf("%w: unsupported aspect ratio %q", ErrInvalidParameter, ratio)
			}
			args = append(args, "--ratio", ratio)
		}
		if spec.DurationSec > 0 {
			args = append(args, "--duration", strconv.Itoa(spec.DurationSec))
		}
		return args, taskType, nil

	default:
		return nil, "", fmt.Errorf("%w: unsupported media kind %q", ErrInvalidParameter, spec.Kind)
	}
}

func buildIsolatedEnv(acc AccountConfig) []string {
	base := os.Environ()
	overrides := make(map[string]string, 6+len(acc.ExtraEnv))

	if home := strings.TrimSpace(acc.HomeDir); home != "" {
		cleanHome := filepath.Clean(home)
		overrides["HOME"] = cleanHome
		overrides["USERPROFILE"] = cleanHome
		overrides["XDG_CONFIG_HOME"] = filepath.Join(cleanHome, ".config")
		if vol := filepath.VolumeName(cleanHome); vol != "" {
			overrides["HOMEDRIVE"] = vol
			overrides["HOMEPATH"] = strings.TrimPrefix(cleanHome, vol)
		}
	}
	for k, v := range acc.ExtraEnv {
		overrides[k] = v
	}

	result := make([]string, 0, len(base)+len(overrides))
	for _, entry := range base {
		key, _, found := strings.Cut(entry, "=")
		if !found {
			continue
		}
		if hasCaseInsensitiveKey(overrides, key) {
			continue
		}
		result = append(result, entry)
	}
	for k, v := range overrides {
		result = append(result, k+"="+v)
	}
	return result
}

func hasCaseInsensitiveKey(m map[string]string, target string) bool {
	for k := range m {
		if strings.EqualFold(k, target) {
			return true
		}
	}
	return false
}

func matchReconcileTask(tasks []listTaskItem, idempotencyKey string) (listTaskItem, bool) {
	if len(tasks) == 0 {
		return listTaskItem{}, false
	}
	if idempotencyKey != "" {
		for _, item := range tasks {
			if strings.EqualFold(strings.TrimSpace(item.SubmitID), idempotencyKey) {
				return item, true
			}
			if item.Prompt != "" && strings.Contains(item.Prompt, idempotencyKey) {
				return item, true
			}
		}
	}
	// 当仅有一条最新任务时（无直接 submit_id 匹配），仅当明确匹配 submit_id 才允许自动绑定；
	// 若 list_task 仅有单条记录且无 prompt 字段（如官方脱敏列表），返回最新匹配项交由上层校验。
	if len(tasks) == 1 && strings.TrimSpace(tasks[0].SubmitID) != "" {
		return tasks[0], true
	}
	return listTaskItem{}, false
}

func mapGenStatus(raw string) domain.JobPhase {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "success", "succeeded", "finish", "finished", "done":
		return domain.PhaseSucceeded
	case "fail", "failed", "error", "rejected":
		return domain.PhaseFailed
	case "cancel", "canceled", "cancelled":
		return domain.PhaseCanceled
	case "queued", "pending", "init", "waiting":
		return domain.PhaseQueued
	default:
		return domain.PhaseRunning
	}
}

func progressForPhase(phase domain.JobPhase) int {
	switch phase {
	case domain.PhaseSucceeded:
		return 100
	case domain.PhaseRunning:
		return 50
	case domain.PhaseQueued:
		return 10
	default:
		return 0
	}
}
