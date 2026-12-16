package payg

import (
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// DefaultProviderName 是按量付费兜底适配器的默认名称。
	DefaultProviderName = "payg"
	// DefaultTimeout 是单次上游 HTTP 请求的默认超时。
	DefaultTimeout = 60 * time.Second
	// DefaultImagesPath 是 OpenAI 兼容图片生成接口的默认路径。
	DefaultImagesPath = "/v1/images/generations"
)

var (
	// ErrAccountNotConfigured 表示目标账号未在适配器中配置。
	ErrAccountNotConfigured = errors.New("payg: account not configured")
	// ErrCredentialMissing 表示 Vault 中缺少或为空的账号 API Key。
	ErrCredentialMissing = errors.New("payg: api key missing in vault")
	// ErrInvalidParameter 表示请求参数或配置不合法。
	ErrInvalidParameter = errors.New("payg: invalid parameter")
	// ErrTaskNotFound 表示对账或轮询时未找到对应的上游任务记录。
	ErrTaskNotFound = errors.New("payg: upstream task not found")
	// ErrUnauthorized 表示上游返回 401/403 认证失败。
	ErrUnauthorized = errors.New("payg: unauthorized")
	// ErrInsufficientQuota 表示上游返回 402 或 insufficient_quota 余额不足。
	ErrInsufficientQuota = errors.New("payg: insufficient quota")
	// ErrRateLimited 表示上游返回 429 限流。
	ErrRateLimited = errors.New("payg: rate limited")
	// ErrBadRequest 表示上游返回 400/422 参数错误。
	ErrBadRequest = errors.New("payg: bad request")
	// ErrUpstreamTransient 表示上游返回 5xx 等可重试瞬态错误。
	ErrUpstreamTransient = errors.New("payg: upstream transient error")
)

// APIError 表示经过分类与脱敏的上游 HTTP 错误。
type APIError struct {
	Kind       error
	StatusCode int
	Code       string
	Message    string
	RetryAfter time.Duration
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	base := "payg: upstream error"
	if e.Kind != nil {
		base = e.Kind.Error()
	}
	if e.RetryAfter > 0 {
		return fmt.Sprintf("%s (status=%d code=%s retry_after=%s): %s", base, e.StatusCode, e.Code, e.RetryAfter, e.Message)
	}
	if e.Code != "" {
		return fmt.Sprintf("%s (status=%d code=%s): %s", base, e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("%s (status=%d): %s", base, e.StatusCode, e.Message)
}

func (e *APIError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Kind
}

// AccountConfig 描述单个按量付费 API 账号的接入配置。
type AccountConfig struct {
	BaseURL      string
	VaultKey     string
	CostPerImage float64
	Headers      map[string]string
	Timeout      time.Duration
	ImagesPath   string
	TaskPollPath string
	QuotaURL     string
	QuotaPath    string
}

// Config 描述按量付费兜底适配器的初始化参数。
type Config struct {
	Name          string
	Vault         vault.Vault
	Accounts      map[string]AccountConfig
	Capabilities  domain.CapabilitySet
	DefaultModel  string
	DefaultSize   string
	HTTPClient    *http.Client
	Clock         func() time.Time
}

type idemKey struct {
	AccountID      string
	IdempotencyKey string
}

type jobKey struct {
	AccountID     string
	UpstreamJobID string
}

type inFlightCall struct {
	done    chan struct{}
	receipt adapter.UpstreamReceipt
	err     error
}

type jobRecord struct {
	Receipt adapter.UpstreamReceipt
	IdemKey string
	Status  domain.JobPhase
	Result  *resolvedJobState
}

type resolvedJobState struct {
	Phase      domain.JobPhase
	Progress   int
	MediaURLs  []string
	ErrorCode  string
	ErrorText  string
	CreditCost float64
}

type imageGenerationRequest struct {
	Model          string   `json:"model"`
	Prompt         string   `json:"prompt"`
	N              int      `json:"n,omitempty"`
	Size           string   `json:"size,omitempty"`
	AspectRatio    string   `json:"aspect_ratio,omitempty"`
	Resolution     string   `json:"resolution,omitempty"`
	ResponseFormat string   `json:"response_format,omitempty"`
	ReferenceIDs   []string `json:"reference_ids,omitempty"`
}

type imageGenerationResponse struct {
	ID     string          `json:"id,omitempty"`
	TaskID string          `json:"task_id,omitempty"`
	Status string          `json:"status,omitempty"`
	Data   []imageDataItem `json:"data,omitempty"`
}

type imageDataItem struct {
	URL     string `json:"url,omitempty"`
	B64JSON string `json:"b64_json,omitempty"`
}

type taskPollResponse struct {
	ID         string          `json:"id,omitempty"`
	TaskID     string          `json:"task_id,omitempty"`
	Status     string          `json:"status,omitempty"`
	Progress   int             `json:"progress,omitempty"`
	Data       []imageDataItem `json:"data,omitempty"`
	Error      *openAIError    `json:"error,omitempty"`
	ErrorMsg   string          `json:"error_message,omitempty"`
	CreditCost float64         `json:"credit_cost,omitempty"`
}

type openAIErrorEnvelope struct {
	Error *openAIError `json:"error,omitempty"`
	Code  string       `json:"code,omitempty"`
	Msg   string       `json:"message,omitempty"`
}

type openAIError struct {
	Message string `json:"message"`
	Type    string `json:"type"`
	Code    string `json:"code"`
}

type quotaResponse struct {
	Balance          *float64 `json:"balance,omitempty"`
	AvailableBalance *float64 `json:"available_balance,omitempty"`
	CashBalance      *float64 `json:"cash_balance,omitempty"`
	Remaining        *float64 `json:"remaining,omitempty"`
	TotalAvailable   *float64 `json:"total_available,omitempty"`
	Data             *struct {
		Balance          *float64 `json:"balance,omitempty"`
		AvailableBalance *float64 `json:"available_balance,omitempty"`
		CashBalance      *float64 `json:"cash_balance,omitempty"`
		Remaining        *float64 `json:"remaining,omitempty"`
		TotalAvailable   *float64 `json:"total_available,omitempty"`
	} `json:"data,omitempty"`
}
