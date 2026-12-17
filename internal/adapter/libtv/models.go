package libtv

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

const (
	// ProviderName 是 LibTV 官方 Remote HTTP MCP 适配器的唯一标识。
	ProviderName = "libtv"

	// DefaultMCPHost 是 LibTV 官方 Remote HTTP MCP 服务主机名。
	DefaultMCPHost = "mcp.liblib.tv"

	// DefaultMCPPath 是 LibTV 官方 Streamable HTTP MCP 路径。
	DefaultMCPPath = "/mcp"

	// DefaultAllowedResultHost 是 LibTV 产物 URL 允许的唯一合法域名。
	DefaultAllowedResultHost = "libtv-res.liblib.art"
)

// DefaultMCPEndpointURL 返回官方已验证的 LibTV Remote HTTP MCP 默认端点 URL。
func DefaultMCPEndpointURL() string {
	return (&url.URL{Scheme: "https", Host: DefaultMCPHost, Path: DefaultMCPPath}).String()
}

var (
	// IdempotencyKeyRegex 约束上游 create_node 幂等键格式。
	IdempotencyKeyRegex = regexp.MustCompile(`^[A-Za-z0-9._:-]{8,255}$`)

	// ResultAllowedHosts 为产物下载链接的域名白名单。
	ResultAllowedHosts = []string{DefaultAllowedResultHost}
)

var (
	ErrInvalidParameter      = errors.New("libtv: invalid generation parameter")
	ErrUntrustedResultHost   = errors.New("libtv: result url host is not in whitelist")
	ErrUnsupportedMediaKind  = errors.New("libtv: unsupported media kind")
	ErrInvalidIdempotencyKey = errors.New("libtv: idempotency key does not match ^[A-Za-z0-9._:-]{8,255}$")
)

// ErrorCategory 对 LibTV 上游失败原因进行结构化分类。
type ErrorCategory string

const (
	CategoryAccountQuota       ErrorCategory = "account_quota"
	CategoryDownstreamCapacity ErrorCategory = "downstream_capacity"
	CategoryHardModeration     ErrorCategory = "hard_moderation"
	CategoryTransient          ErrorCategory = "transient"
)

const (
	ErrCodeQuotaExhausted      = "libtv_account_quota_exhausted"
	ErrCodeDownstreamCapacity  = "libtv_downstream_capacity"
	ErrCodeModerationRejected  = "libtv_moderation_rejected"
	ErrCodeTransient           = "libtv_transient_error"
	ErrCodeUntrustedResultHost = "libtv_untrusted_result_host"
)

// ModelSpec 描述 docs/fixtures/libtv/models.json 中的单个模型契约。
type ModelSpec struct {
	ExternalName    string
	LibTVModel      string
	Family          string
	TierKey         string
	SearchKey       string
	Resolutions     []string
	Ratios          []string
	QualityOverride string
	ExpectedCount   int
}

var modelRegistry = map[string]ModelSpec{
	"gemini-3-pro-image-preview": {
		ExternalName:  "gemini-3-pro-image-preview",
		LibTVModel:    "nebula-ultra",
		Family:        "nebula",
		TierKey:       "quality",
		SearchKey:     "searchable",
		Resolutions:   []string{"2K", "4K"},
		Ratios:        []string{"1:1", "4:3", "3:4", "16:9", "9:16", "21:9", "3:2", "2:3"},
		ExpectedCount: 1,
	},
	"gemini-3.1-flash-image-preview": {
		ExternalName:  "gemini-3.1-flash-image-preview",
		LibTVModel:    "nebula-2-flash",
		Family:        "nebula",
		TierKey:       "quality",
		SearchKey:     "search_enabled",
		Resolutions:   []string{"1K", "2K", "4K"},
		Ratios:        []string{"1:1", "4:3", "3:4", "16:9", "9:16", "21:9", "3:2", "2:3"},
		ExpectedCount: 1,
	},
	"gpt-image-2": {
		ExternalName:  "gpt-image-2",
		LibTVModel:    "lib-image-2",
		Family:        "lib",
		TierKey:       "resolution",
		Resolutions:   []string{"1K", "2K", "4K"},
		Ratios:        []string{"1:1", "4:3", "3:4", "16:9", "9:16", "21:9", "9:21", "3:2", "2:3"},
		ExpectedCount: 1,
	},
	"doubao-seedream-5-5": {
		ExternalName:    "doubao-seedream-5-5",
		LibTVModel:      "doubao-seedream-5-5",
		Family:          "seedream",
		Resolutions:     []string{"1K", "2K"},
		Ratios:          []string{"1:1", "4:3", "3:4", "16:9", "9:16", "21:9", "3:2", "2:3"},
		QualityOverride: "2K",
		ExpectedCount:   1,
	},
	"midjourney-v8.2": {
		ExternalName:    "midjourney-v8.2",
		LibTVModel:      "mj-v8.2",
		Family:          "midjourney",
		Resolutions:     []string{"1K", "2K", "4K", "any"},
		Ratios:          []string{"1:1", "4:3", "3:4", "16:9", "9:16", "3:2", "2:3"},
		QualityOverride: "auto",
		ExpectedCount:   4,
	},
}

var modelOrder = []string{
	"gemini-3-pro-image-preview",
	"gemini-3.1-flash-image-preview",
	"gpt-image-2",
	"doubao-seedream-5-5",
	"midjourney-v8.2",
}

// LookupModel 返回外部模型名对应的 LibTV 契约配置。
func LookupModel(externalName string) (ModelSpec, bool) {
	spec, ok := modelRegistry[strings.TrimSpace(externalName)]
	return spec, ok
}

// CapabilitySet 返回由 docs/fixtures/libtv/models.json 导出的完整能力矩阵。
func CapabilitySet() domain.CapabilitySet {
	ratioSet := make(map[string]struct{})
	resSet := make(map[string]struct{})
	var ratios []string
	var resolutions []string

	for _, name := range modelOrder {
		m := modelRegistry[name]
		for _, r := range m.Ratios {
			if _, seen := ratioSet[r]; !seen {
				ratioSet[r] = struct{}{}
				ratios = append(ratios, r)
			}
		}
		for _, res := range m.Resolutions {
			if _, seen := resSet[res]; !seen {
				resSet[res] = struct{}{}
				resolutions = append(resolutions, res)
			}
		}
	}

	return domain.CapabilitySet{
		MediaKinds:    []domain.MediaKind{domain.MediaImage},
		Models:        slices.Clone(modelOrder),
		AspectRatios:  ratios,
		Resolutions:   resolutions,
		MaxReferences: 4,
		SupportsRelax: false,
	}
}

// BuildCreateNodeParams 校验生成参数并构造 create_node 工具参数。
func BuildCreateNodeParams(
	spec domain.JobSpec,
	projectUUID string,
	uploadedAssets map[string]string,
	idempotencyKey string,
) (map[string]any, error) {
	if spec.Kind != "" && spec.Kind != domain.MediaImage {
		return nil, fmt.Errorf("%w: %q", ErrUnsupportedMediaKind, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return nil, fmt.Errorf("%w: prompt is required", ErrInvalidParameter)
	}
	modelName := strings.TrimSpace(spec.Model)
	if modelName == "" {
		modelName = modelOrder[0]
	}
	m, ok := LookupModel(modelName)
	if !ok {
		return nil, fmt.Errorf("%w: unsupported model %q", ErrInvalidParameter, modelName)
	}

	ratio := strings.TrimSpace(spec.AspectRatio)
	if ratio == "" {
		ratio = m.Ratios[0]
	}
	if !slices.Contains(m.Ratios, ratio) {
		return nil, fmt.Errorf("%w: aspect_ratio %q is not supported by %q", ErrInvalidParameter, ratio, modelName)
	}

	resolution := normalizeResolution(spec.Resolution, m.Resolutions)
	if !slices.Contains(m.Resolutions, resolution) {
		return nil, fmt.Errorf("%w: resolution %q is not supported by %q", ErrInvalidParameter, resolution, modelName)
	}

	if idempotencyKey != "" && !IdempotencyKeyRegex.MatchString(idempotencyKey) {
		return nil, ErrInvalidIdempotencyKey
	}

	fullPrompt := attachReferenceNodes(prompt, spec.ReferenceIDs, uploadedAssets)
	params := map[string]any{
		"ratio": ratio,
		"count": m.ExpectedCount,
	}
	tierValue := resolution
	if m.QualityOverride != "" {
		tierValue = m.QualityOverride
	}
	if m.TierKey != "" {
		params[m.TierKey] = tierValue
	} else {
		params["resolution"] = tierValue
	}
	if m.Family == "lib" {
		params["quality"] = "high"
	}
	if m.SearchKey != "" {
		params[m.SearchKey] = 0
	}

	leftNodes := make([]string, 0, len(uploadedAssets))
	if len(uploadedAssets) > 0 {
		for _, refID := range spec.ReferenceIDs {
			if nodeID := strings.TrimSpace(uploadedAssets[refID]); nodeID != "" {
				leftNodes = append(leftNodes, nodeID)
			}
		}
	}

	nodeSuffix := idempotencyKey
	if len(nodeSuffix) > 8 {
		nodeSuffix = nodeSuffix[len(nodeSuffix)-8:]
	}
	if nodeSuffix == "" {
		nodeSuffix = "gen"
	}
	args := map[string]any{
		"name":           "difflo-" + nodeSuffix,
		"nodeType":       "image",
		"projectId":      projectUUID,
		"model":          m.LibTVModel,
		"prompt":         fullPrompt,
		"params":         params,
		"left":           leftNodes,
		"run":            true,
		"idempotencyKey": idempotencyKey,
	}

	return args, nil
}

func normalizeResolution(raw string, allowed []string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return allowed[0]
	}
	for _, candidate := range allowed {
		if strings.EqualFold(candidate, trimmed) {
			return candidate
		}
	}
	return trimmed
}

func attachReferenceNodes(prompt string, refIDs []string, uploadedAssets map[string]string) string {
	if len(refIDs) == 0 || len(uploadedAssets) == 0 {
		return prompt
	}
	var tags []string
	for _, refID := range refIDs {
		nodeID := strings.TrimSpace(uploadedAssets[refID])
		if nodeID == "" {
			continue
		}
		placeholder := fmt.Sprintf("{{Node %s}}", nodeID)
		if !strings.Contains(prompt, placeholder) {
			tags = append(tags, placeholder)
		}
	}
	if len(tags) == 0 {
		return prompt
	}
	return strings.Join(tags, " ") + " " + prompt
}

// ValidateResultURL 严格校验输出 URL 必须为 HTTPS 且主机名位于白名单内。
func ValidateResultURL(rawURL string) (string, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty result url", ErrUntrustedResultHost)
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: parse result url: %s", ErrUntrustedResultHost, vault.Redact(err.Error()))
	}
	if !strings.EqualFold(parsed.Scheme, "https") {
		return "", fmt.Errorf("%w: scheme %q must be https", ErrUntrustedResultHost, parsed.Scheme)
	}
	if parsed.User != nil {
		return "", fmt.Errorf("%w: userinfo is forbidden in result url", ErrUntrustedResultHost)
	}
	if parsed.Port() != "" {
		return "", fmt.Errorf("%w: explicit port is forbidden in result url", ErrUntrustedResultHost)
	}
	host := strings.ToLower(parsed.Hostname())
	if !slices.Contains(ResultAllowedHosts, host) {
		return "", fmt.Errorf("%w: host %q is not allowed", ErrUntrustedResultHost, host)
	}
	return parsed.String(), nil
}

// ClassifyError 将 LibTV 上游报错文本映射为结构化错误码与错误类别。
// 注意：downstream 的 resource_exhausted / api_call_error 优先于账号积分耗尽判定，避免误熔断健康账号。
func ClassifyError(errText string) (string, ErrorCategory) {
	lower := strings.ToLower(strings.TrimSpace(errText))
	if lower == "" {
		return ErrCodeTransient, CategoryTransient
	}

	for _, kw := range []string{"content_policy", "nsfw", "违禁", "违规", "不合规", "安全策略"} {
		if strings.Contains(lower, kw) {
			return ErrCodeModerationRejected, CategoryHardModeration
		}
	}

	for _, kw := range []string{"resource_exhausted", "resource exhausted", "resource has been exhausted", "api_call_error", "provider invoke", "渠道请求失败"} {
		if strings.Contains(lower, kw) {
			return ErrCodeDownstreamCapacity, CategoryDownstreamCapacity
		}
	}

	for _, kw := range []string{"积分不足", "余额不足", "额度不足", "点数不足", "会员已过期", "会员失效", "insufficient balance", "insufficient credit"} {
		if strings.Contains(lower, kw) {
			return ErrCodeQuotaExhausted, CategoryAccountQuota
		}
	}

	return ErrCodeTransient, CategoryTransient
}
