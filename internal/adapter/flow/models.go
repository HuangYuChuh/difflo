package flow

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

const (
	UpstreamImageModelBeluga = "BELUGA"
	DefaultImageModel        = "gemini-3.1-flash-image"
	DefaultAspectRatio       = "16:9"
)

var (
	// ErrInvalidParameter 表示请求中的模型、分辨率、画幅比例或提示词不受支持。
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
	Model            string
	UpstreamModel    string
	Prompt           string
	AspectRatio      string
	AspectRatioEnum  int
	Resolution       string
	NativeResolution int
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

// ResolveImageModel 校验 JobSpec 并解析为 Flow 前端生图 RPC 所需的枚举与模型参数。
func ResolveImageModel(spec domain.JobSpec) (ResolvedImageRequest, error) {
	if spec.Kind != domain.MediaImage {
		return ResolvedImageRequest{}, fmt.Errorf("%w: unsupported media kind %q", ErrInvalidParameter, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return ResolvedImageRequest{}, fmt.Errorf("%w: prompt must not be empty", ErrInvalidParameter)
	}
	if len(spec.ReferenceIDs) > 0 {
		return ResolvedImageRequest{}, fmt.Errorf("%w: reference images are not supported", ErrInvalidParameter)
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
		Model:            modelSpec.Name,
		UpstreamModel:    modelSpec.UpstreamModel,
		Prompt:           prompt,
		AspectRatio:      aspectRatio,
		AspectRatioEnum:  aspectEnum,
		Resolution:       resolution,
		NativeResolution: nativeRes,
	}, nil
}

// SupportedResolutions 返回 Flow 图片生成支持的分辨率集合。
func SupportedResolutions() []string {
	return slices.Clone([]string{"1k", "2k", "4k", "8k"})
}
