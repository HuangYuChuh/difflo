package gemini

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// DefaultProviderName 是 Google Gemini 官方 API 适配器的默认渠道名。
	DefaultProviderName = "gemini"
	// DefaultBaseURL 是 Google Gemini 官方 REST API 根地址。
	DefaultBaseURL = "https://generativelanguage.googleapis.com"
	// DefaultModel 是未显式指定模型时使用的默认 Gemini 图像生成模型。
	DefaultModel = "gemini-3.1-flash-image-preview"
	// DefaultTimeout 是单次 generateContent 生图请求的默认超时。
	DefaultTimeout = 180 * time.Second
	// DefaultProbeTimeout 是 GET /v1beta/models 零扣费连通性探活的默认超时。
	DefaultProbeTimeout = 15 * time.Second
	// DefaultMaxReferences 是未显式声明能力时允许的最大参考图数量。
	DefaultMaxReferences = 14
	// DefaultMaxConcurrency 是未显式指定时推荐的单账号默认并发上限。
	DefaultMaxConcurrency = 2
)

var (
	// ErrAccountNotConfigured 表示目标账号未在适配器中配置。
	ErrAccountNotConfigured = errors.New("gemini: account not configured")
	// ErrCredentialMissing 表示 Vault 中缺少或为空的账号 API Key。
	ErrCredentialMissing = errors.New("gemini: api key missing in vault")
	// ErrInvalidParameter 表示请求参数或配置不合法。
	ErrInvalidParameter = errors.New("gemini: invalid parameter")
	// ErrReferenceLoaderMissing 表示任务包含参考图但适配器未配置素材读取器。
	ErrReferenceLoaderMissing = errors.New("gemini: reference loader is not configured")
	// ErrTaskNotFound 表示轮询或对账时未找到对应的任务记录。
	ErrTaskNotFound = errors.New("gemini: upstream task not found")
	// ErrUnauthorized 表示上游返回 401/403 或无效密钥错误。
	ErrUnauthorized = errors.New("gemini: unauthorized")
	// ErrInsufficientQuota 表示上游返回 402 或配额耗尽错误。
	ErrInsufficientQuota = errors.New("gemini: insufficient quota")
	// ErrRateLimited 表示上游返回 429 限流。
	ErrRateLimited = errors.New("gemini: rate limited")
	// ErrBadRequest 表示上游返回 400/404/422 参数或模型错误。
	ErrBadRequest = errors.New("gemini: bad request")
	// ErrContentBlocked 表示上游内容安全策略拦截了该请求。
	ErrContentBlocked = errors.New("gemini: content blocked")
	// ErrUpstreamTransient 表示上游返回 5xx 或瞬态网络异常。
	ErrUpstreamTransient = errors.New("gemini: upstream transient error")
)

// APIError 表示经过分类与脱敏的上游 HTTP 错误。
type APIError struct {
	Kind                 error
	RejectedBeforeCommit bool
	StatusCode           int
	Code                 string
	Message              string
	RetryAfter           time.Duration
}

func (e *APIError) Error() string {
	if e == nil {
		return ""
	}
	base := "gemini: upstream error"
	if e.Kind != nil {
		base = e.Kind.Error()
	}
	if e.RetryAfter > 0 {
		return fmt.Sprintf("%s (status=%d code=%s retry_after=%s): %s", base, e.StatusCode, e.Code, e.RetryAfter, e.Message)
	}
	if e.Code != "" {
		return fmt.Sprintf("%s (status=%d code=%s): %s", base, e.StatusCode, e.Code, e.Message)
	}
	if e.StatusCode > 0 {
		return fmt.Sprintf("%s (status=%d): %s", base, e.StatusCode, e.Message)
	}
	return fmt.Sprintf("%s: %s", base, e.Message)
}

func (e *APIError) Unwrap() []error {
	if e == nil {
		return nil
	}
	var out []error
	if e.Kind != nil {
		out = append(out, e.Kind)
	}
	if e.RejectedBeforeCommit {
		out = append(out, adapter.ErrSubmitRejectedBeforeCommit)
	}
	return out
}

// ReferenceAsset 表示从本地暂存区读取的一张参考图。
type ReferenceAsset struct {
	Filename    string
	ContentType string
	Data        []byte
}

// ReferenceLoader 按 asset_id 读取暂存参考图字节。
type ReferenceLoader func(ctx context.Context, refID string) (ReferenceAsset, error)

// AccountConfig 描述单个 Gemini API 账号配置。
type AccountConfig struct {
	BaseURL      string
	VaultKey     string
	CostPerImage float64
	DefaultModel string
	ModelMap     map[string]string
	Headers      map[string]string
	Timeout      time.Duration
	Capabilities *domain.CapabilitySet
}

// Config 描述 Gemini 适配器的初始化参数。
type Config struct {
	Name            string
	BaseURL         string
	Vault           vault.Vault
	Accounts        map[string]AccountConfig
	Capabilities    domain.CapabilitySet
	DefaultModel    string
	ModelMap        map[string]string
	HTTPClient      *http.Client
	ReferenceLoader ReferenceLoader
	Clock           func() time.Time
}

type idemKey struct {
	AccountID      string
	IdempotencyKey string
}

type jobKey struct {
	AccountID     string
	UpstreamJobID string
}

type jobRecord struct {
	Receipt   adapter.UpstreamReceipt
	IdemKey   string
	done      chan struct{}
	handedOff bool
	Result    *resolvedJobState
}

type inFlightCall struct {
	done       chan struct{}
	rec        *jobRecord
	submitErr  error
	waiters    int
	httpCancel context.CancelFunc
}

type resolvedJobState struct {
	Phase      domain.JobPhase
	Progress   int
	MediaURLs  []string
	ErrorCode  string
	ErrorText  string
	CreditCost float64
}

type generateContentRequest struct {
	Contents         []contentMessage  `json:"contents"`
	GenerationConfig *generationConfig `json:"generationConfig,omitempty"`
}

type contentMessage struct {
	Role  string        `json:"role,omitempty"`
	Parts []requestPart `json:"parts"`
}

type requestPart struct {
	Text       string          `json:"text,omitempty"`
	InlineData *inlineDataPart `json:"inlineData,omitempty"`
}

type inlineDataPart struct {
	MimeType string `json:"mimeType"`
	Data     string `json:"data"`
}

type generationConfig struct {
	ResponseModalities []string     `json:"responseModalities,omitempty"`
	ImageConfig        *imageConfig `json:"imageConfig,omitempty"`
}

type imageConfig struct {
	AspectRatio string `json:"aspectRatio,omitempty"`
	ImageSize   string `json:"imageSize,omitempty"`
}

type generateContentResponse struct {
	ResponseID     string              `json:"responseId,omitempty"`
	Candidates     []responseCandidate `json:"candidates,omitempty"`
	PromptFeedback *promptFeedback     `json:"promptFeedback,omitempty"`
	Error          *googleErrorBody    `json:"error,omitempty"`
}

type responseCandidate struct {
	Content       *responseContent `json:"content,omitempty"`
	FinishReason  string           `json:"finishReason,omitempty"`
	FinishMessage string           `json:"finishMessage,omitempty"`
}

type responseContent struct {
	Role  string         `json:"role,omitempty"`
	Parts []responsePart `json:"parts,omitempty"`
}

type responsePart struct {
	Text          string          `json:"text,omitempty"`
	InlineData    *inlineDataResp `json:"inlineData,omitempty"`
	InlineDataAlt *inlineDataResp `json:"inline_data,omitempty"`
	FileData      *fileDataResp   `json:"fileData,omitempty"`
	FileDataAlt   *fileDataResp   `json:"file_data,omitempty"`
}

type inlineDataResp struct {
	MimeType    string `json:"mimeType,omitempty"`
	MimeTypeAlt string `json:"mime_type,omitempty"`
	Data        string `json:"data,omitempty"`
}

type fileDataResp struct {
	MimeType    string `json:"mimeType,omitempty"`
	MimeTypeAlt string `json:"mime_type,omitempty"`
	FileURI     string `json:"fileUri,omitempty"`
	FileURIAlt  string `json:"file_uri,omitempty"`
}

type promptFeedback struct {
	BlockReason        string `json:"blockReason,omitempty"`
	BlockReasonMessage string `json:"blockReasonMessage,omitempty"`
}

type googleErrorEnvelope struct {
	Error *googleErrorBody `json:"error,omitempty"`
}

type googleErrorBody struct {
	Code    any    `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
	Status  string `json:"status,omitempty"`
}

// ProbeResult 描述 GET /v1beta/models 零扣费连通性探活结果。
type ProbeResult struct {
	AccountID string   `json:"account_id"`
	Endpoint  string   `json:"endpoint"`
	Models    []string `json:"models"`
}

type listModelsResponse struct {
	Models        []modelEntry     `json:"models,omitempty"`
	NextPageToken string           `json:"nextPageToken,omitempty"`
	Error         *googleErrorBody `json:"error,omitempty"`
}

type modelEntry struct {
	Name                       string   `json:"name,omitempty"`
	DisplayName                string   `json:"displayName,omitempty"`
	SupportedGenerationMethods []string `json:"supportedGenerationMethods,omitempty"`
}
