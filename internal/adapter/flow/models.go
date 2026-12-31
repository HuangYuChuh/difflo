package flow

import (
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	UpstreamImageModelBeluga = "BELUGA"
	DefaultImageModel        = "gemini-3.1-flash-image"
	DefaultAspectRatio       = "16:9"

	MinImageCount      = 1
	MaxImageCount      = 4
	MaxImageReferences = 14
)

var (
	// ErrInvalidParameter 表示请求中的模型、分辨率、画幅比例、张数、参考素材或提示词不受支持。
	ErrInvalidParameter = errors.New("flow: invalid parameter")
)

// ImageModelSpec 描述单个 Flow 图片模型的上游映射与默认参数。
type ImageModelSpec struct {
	Name               string
	UpstreamModel      string
	DefaultAspectRatio string
	DefaultResolution  string
}

// ResolvedImageRequest 保存通过校验并标准化后的 Flow 图片生成参数。
type ResolvedImageRequest struct {
	Model             string
	UpstreamModel     string
	Prompt            string
	ImageCount        int
	AspectRatio       string
	AspectRatioEnum   int
	Resolution        string
	NativeResolution  int
	ReferenceAssetIDs []string
}

type aspectRatioEntry struct {
	ratio string
	enum  int
}

var aspectRatioCatalog = []aspectRatioEntry{
	{ratio: "1:1", enum: 1},
	{ratio: "9:16", enum: 2},
	{ratio: "16:9", enum: 3},
	{ratio: "3:4", enum: 4},
	{ratio: "4:3", enum: 5},
	{ratio: "2:3", enum: 6},
	{ratio: "3:2", enum: 7},
	{ratio: "4:5", enum: 8},
	{ratio: "5:4", enum: 9},
	{ratio: "21:9", enum: 10},
	{ratio: "1:4", enum: 11},
	{ratio: "4:1", enum: 12},
	{ratio: "1:8", enum: 13},
	{ratio: "8:1", enum: 14},
}

var aspectRatioEnums = func() map[string]int {
	m := make(map[string]int, len(aspectRatioCatalog))
	for _, entry := range aspectRatioCatalog {
		m[entry.ratio] = entry.enum
	}
	return m
}()

var imageModelCatalog = []ImageModelSpec{
	{Name: "gemini-3.1-flash-image", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "8k"},
	{Name: "gemini-3.1-flash-image-landscape", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-portrait", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "9:16", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-square", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "1:1", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-four-three", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "4:3", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-three-four", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "3:4", DefaultResolution: "1k"},
	{Name: "gemini-3.1-flash-image-landscape-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-portrait-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "9:16", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-square-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "1:1", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-four-three-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "4:3", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-three-four-2k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "3:4", DefaultResolution: "2k"},
	{Name: "gemini-3.1-flash-image-landscape-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-portrait-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "9:16", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-square-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "1:1", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-four-three-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "4:3", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-three-four-4k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "3:4", DefaultResolution: "4k"},
	{Name: "gemini-3.1-flash-image-landscape-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "16:9", DefaultResolution: "8k"},
	{Name: "gemini-3.1-flash-image-portrait-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "9:16", DefaultResolution: "8k"},
	{Name: "gemini-3.1-flash-image-square-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "1:1", DefaultResolution: "8k"},
	{Name: "gemini-3.1-flash-image-four-three-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "4:3", DefaultResolution: "8k"},
	{Name: "gemini-3.1-flash-image-three-four-8k", UpstreamModel: UpstreamImageModelBeluga, DefaultAspectRatio: "3:4", DefaultResolution: "8k"},
}

var imageModelsByName = func() map[string]ImageModelSpec {
	m := make(map[string]ImageModelSpec, len(imageModelCatalog))
	for _, spec := range imageModelCatalog {
		m[spec.Name] = spec
	}
	return m
}()

// SupportedImageModels 返回 Flow 当前支持的图片模型名称列表。
func SupportedImageModels() []string {
	out := make([]string, len(imageModelCatalog))
	for i, spec := range imageModelCatalog {
		out[i] = spec.Name
	}
	return out
}

// SupportedAspectRatios 返回 Flow 支持的图片画幅比例列表。
func SupportedAspectRatios() []string {
	out := make([]string, len(aspectRatioCatalog))
	for i, entry := range aspectRatioCatalog {
		out[i] = entry.ratio
	}
	return out
}

// ResolveImageModel 校验无参考图的 JobSpec 并解析为 Flow 前端生图 RPC 参数。
func ResolveImageModel(spec domain.JobSpec) (ResolvedImageRequest, error) {
	return ResolveImageModelWithRefs(spec, nil)
}

// ResolveImageModelWithRefs 校验 JobSpec 与经 staging.AssetStore 验证后的参考图 MIME 类型及输出张数。
func ResolveImageModelWithRefs(spec domain.JobSpec, refMimes []string) (ResolvedImageRequest, error) {
	if spec.Kind != domain.MediaImage {
		return ResolvedImageRequest{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidParameter, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return ResolvedImageRequest{}, fmt.Errorf("%w: prompt must not be empty", ErrInvalidParameter)
	}
	if len(refMimes) != len(spec.ReferenceIDs) {
		return ResolvedImageRequest{}, fmt.Errorf("%w: reference metadata count mismatch", ErrInvalidParameter)
	}
	if len(spec.ReferenceIDs) > MaxImageReferences {
		return ResolvedImageRequest{}, fmt.Errorf(
			"%w: image generation supports at most %d reference images, got %d",
			ErrInvalidParameter, MaxImageReferences, len(spec.ReferenceIDs),
		)
	}

	var cleanRefs []string
	if len(spec.ReferenceIDs) > 0 {
		cleanRefs = make([]string, len(spec.ReferenceIDs))
		for idx, rawID := range spec.ReferenceIDs {
			trimmed := strings.TrimSpace(rawID)
			if trimmed == "" {
				return ResolvedImageRequest{}, fmt.Errorf("%w: reference_ids[%d] must not be empty", ErrInvalidParameter, idx)
			}
			if !isSupportedImageMime(refMimes[idx]) {
				return ResolvedImageRequest{}, fmt.Errorf(
					"%w: image reference_ids[%d] must be an image (got %q)",
					ErrInvalidParameter, idx, refMimes[idx],
				)
			}
			cleanRefs[idx] = trimmed
		}
	}

	imageCount, err := resolveImageCount(spec)
	if err != nil {
		return ResolvedImageRequest{}, err
	}

	modelName := strings.ToLower(strings.TrimSpace(spec.Model))
	modelSpec, ok := imageModelsByName[modelName]
	if !ok {
		return ResolvedImageRequest{}, fmt.Errorf("%w: unsupported model %q", ErrInvalidParameter, spec.Model)
	}

	resolution := strings.ToLower(strings.TrimSpace(spec.Resolution))
	if resolution == "" {
		resolution = modelSpec.DefaultResolution
	}
	var nativeRes int
	switch resolution {
	case "1k":
		nativeRes = 0
	case "2k", "4k", "8k":
		nativeRes = 2
	default:
		return ResolvedImageRequest{}, fmt.Errorf("%w: unsupported resolution %q", ErrInvalidParameter, spec.Resolution)
	}

	aspectRatio := strings.TrimSpace(spec.AspectRatio)
	if aspectRatio == "" {
		aspectRatio = modelSpec.DefaultAspectRatio
	}
	aspectEnum, ok := aspectRatioEnums[aspectRatio]
	if !ok {
		return ResolvedImageRequest{}, fmt.Errorf("%w: unsupported aspect ratio %q", ErrInvalidParameter, aspectRatio)
	}

	return ResolvedImageRequest{
		Model:             modelSpec.Name,
		UpstreamModel:     modelSpec.UpstreamModel,
		Prompt:            prompt,
		ImageCount:        imageCount,
		AspectRatio:       aspectRatio,
		AspectRatioEnum:   aspectEnum,
		Resolution:        resolution,
		NativeResolution:  nativeRes,
		ReferenceAssetIDs: cleanRefs,
	}, nil
}

func resolveImageCount(spec domain.JobSpec) (int, error) {
	if spec.N < 0 {
		return 0, fmt.Errorf("%w: n must be between %d and %d, got %d", ErrInvalidParameter, MinImageCount, MaxImageCount, spec.N)
	}

	hasCount := spec.N > 0
	count := spec.N

	if rawN, exists := spec.Extra["n"]; exists {
		trimmed := strings.TrimSpace(rawN)
		parsed, err := strconv.Atoi(trimmed)
		if trimmed == "" || err != nil {
			return 0, fmt.Errorf("%w: invalid extra.n %q", ErrInvalidParameter, rawN)
		}
		if hasCount && parsed != count {
			return 0, fmt.Errorf("%w: conflicting n=%d and extra.n=%d", ErrInvalidParameter, count, parsed)
		}
		hasCount = true
		count = parsed
	}

	if rawIC, exists := spec.Extra["image_count"]; exists {
		trimmed := strings.TrimSpace(rawIC)
		parsed, err := strconv.Atoi(trimmed)
		if trimmed == "" || err != nil {
			return 0, fmt.Errorf("%w: invalid extra.image_count %q", ErrInvalidParameter, rawIC)
		}
		if hasCount && parsed != count {
			return 0, fmt.Errorf("%w: conflicting image count (%d vs extra.image_count=%d)", ErrInvalidParameter, count, parsed)
		}
		hasCount = true
		count = parsed
	}

	if !hasCount {
		count = MinImageCount
	}
	if count < MinImageCount || count > MaxImageCount {
		return 0, fmt.Errorf("%w: image count must be between %d and %d, got %d", ErrInvalidParameter, MinImageCount, MaxImageCount, count)
	}
	return count, nil
}

// SupportedResolutions 返回 Flow 图片生成支持的分辨率集合。
func SupportedResolutions() []string {
	return slices.Clone([]string{"1k", "2k", "4k", "8k"})
}
