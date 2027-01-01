package flow

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	DefaultVideoDurationSec = 8
	MinOmniDurationSec      = 3
	MaxOmniDurationSec      = 15
	MaxOmniExtendSec        = 10
	MaxVideoDurationSec     = 15
	MaxVideoReferences      = 3

	DefaultVideoResolution = "720p"
	VideoResolution360p    = "360p"
	VideoResolution720p    = "720p"

	VideoAspectLandscape = "VIDEO_ASPECT_RATIO_LANDSCAPE"
	VideoAspectPortrait  = "VIDEO_ASPECT_RATIO_PORTRAIT"

	videoAspectEnumPortrait  = 1
	videoAspectEnumLandscape = 2
)

// VideoFamily 标识 Flow 视频模型族。
type VideoFamily string

const (
	VideoFamilyOmni       VideoFamily = "omni_1_2_flash"
	VideoFamilyOmniExtend VideoFamily = "omni_1_2_flash_extend"
	VideoFamilyVeoLite    VideoFamily = "veo_3_1_lite"
)

// VideoMode 标识 Flow 视频生成 RPC 模式。
type VideoMode string

const (
	VideoModeText       VideoMode = "text"
	VideoModeStartImage VideoMode = "start"
	VideoModeStartEnd   VideoMode = "start_end"
	VideoModeReferences VideoMode = "references"
	VideoModeExtend     VideoMode = "extend"
)

type veoVariantLock string

const (
	veoLockAuto          veoVariantLock = ""
	veoLockTextOnly      veoVariantLock = "t2v"
	veoLockSingleOrFL    veoVariantLock = "i2v"
	veoLockSingleOnly    veoVariantLock = "i2v_single"
	veoLockInterpolation veoVariantLock = "interpolation"
	veoLockReferences    veoVariantLock = "r2v"
)

// VideoModelSpec 描述单个公开或后缀变体 Flow 视频模型的静态解析规则。
type VideoModelSpec struct {
	Name               string
	Family             VideoFamily
	DefaultDurationSec int
	DefaultAspectRatio string
	DefaultResolution  string
	VeoLock            veoVariantLock
}

// ResolvedVideoRequest 保存通过边界校验后的标准化 Flow 视频请求参数。
type ResolvedVideoRequest struct {
	Model                string
	Family               VideoFamily
	Mode                 VideoMode
	UpstreamModel        string
	Prompt               string
	DurationSec          int
	AspectRatio          string
	Orientation          string
	UpstreamAspectRatio  string
	AspectRatioEnum      int
	Resolution           string
	ReferenceAssetIDs    []string
	DirectSourceVideoUID string
}

var (
	videoModelCatalog []VideoModelSpec
	videoModelsByName map[string]VideoModelSpec
)

func init() {
	register := func(spec VideoModelSpec) {
		if spec.DefaultAspectRatio == "" {
			spec.DefaultAspectRatio = DefaultAspectRatio
		}
		if spec.DefaultResolution == "" {
			spec.DefaultResolution = DefaultVideoResolution
		}
		if _, exists := videoModelsByName[spec.Name]; exists {
			return
		}
		videoModelCatalog = append(videoModelCatalog, spec)
		videoModelsByName[spec.Name] = spec
	}
	videoModelsByName = make(map[string]VideoModelSpec, 256)

	register(VideoModelSpec{Name: "omni-1.2-flash", Family: VideoFamilyOmni})
	register(VideoModelSpec{Name: "omni-1.2-flash-extend", Family: VideoFamilyOmniExtend})
	register(VideoModelSpec{Name: "veo-3.1-lite", Family: VideoFamilyVeoLite})
	register(VideoModelSpec{Name: "omni", Family: VideoFamilyOmni, DefaultAspectRatio: "16:9"})
	register(VideoModelSpec{Name: "omni_portrait", Family: VideoFamilyOmni, DefaultAspectRatio: "9:16"})
	register(VideoModelSpec{Name: "omni-portrait", Family: VideoFamilyOmni, DefaultAspectRatio: "9:16"})
	register(VideoModelSpec{Name: "omni-1.2-flash-360p", Family: VideoFamilyOmni, DefaultResolution: VideoResolution360p})
	register(VideoModelSpec{Name: "omni-1.2-flash-720p", Family: VideoFamilyOmni, DefaultResolution: VideoResolution720p})

	orientations := []struct {
		name  string
		ratio string
	}{
		{name: "landscape", ratio: "16:9"},
		{name: "portrait", ratio: "9:16"},
	}
	resVariants := []struct {
		suffix string
		res    string
	}{
		{suffix: "", res: VideoResolution720p},
		{suffix: "-360p", res: VideoResolution360p},
		{suffix: "-720p", res: VideoResolution720p},
	}

	for _, o := range orientations {
		for _, rv := range resVariants {
			register(VideoModelSpec{
				Name:               "omni-1.2-flash-" + o.name + rv.suffix,
				Family:             VideoFamilyOmni,
				DefaultAspectRatio: o.ratio,
				DefaultResolution:  rv.res,
			})
			register(VideoModelSpec{
				Name:               "omni-1.2-flash-extend-" + o.name + rv.suffix,
				Family:             VideoFamilyOmniExtend,
				DefaultAspectRatio: o.ratio,
				DefaultResolution:  rv.res,
			})
		}
		for sec := MinOmniDurationSec; sec <= MaxOmniDurationSec; sec++ {
			for _, rv := range resVariants {
				register(VideoModelSpec{
					Name:               fmt.Sprintf("omni-1.2-flash-%ds-%s%s", sec, o.name, rv.suffix),
					Family:             VideoFamilyOmni,
					DefaultDurationSec: sec,
					DefaultAspectRatio: o.ratio,
					DefaultResolution:  rv.res,
				})
			}
		}
		for sec := MinOmniDurationSec; sec <= MaxOmniExtendSec; sec++ {
			for _, rv := range resVariants {
				register(VideoModelSpec{
					Name:               fmt.Sprintf("omni-1.2-flash-extend-%ds-%s%s", sec, o.name, rv.suffix),
					Family:             VideoFamilyOmniExtend,
					DefaultDurationSec: sec,
					DefaultAspectRatio: o.ratio,
					DefaultResolution:  rv.res,
				})
			}
		}
	}
	register(VideoModelSpec{Name: "omni-1.2-flash-extend-360p", Family: VideoFamilyOmniExtend, DefaultResolution: VideoResolution360p})
	register(VideoModelSpec{Name: "omni-1.2-flash-extend-720p", Family: VideoFamilyOmniExtend, DefaultResolution: VideoResolution720p})

	register(VideoModelSpec{Name: "veo_3_1_t2v_lite", Family: VideoFamilyVeoLite, VeoLock: veoLockTextOnly})
	register(VideoModelSpec{Name: "veo_3_1_i2v_lite", Family: VideoFamilyVeoLite, VeoLock: veoLockSingleOnly})
	register(VideoModelSpec{Name: "veo_3_1_interpolation_lite", Family: VideoFamilyVeoLite, VeoLock: veoLockInterpolation})
	register(VideoModelSpec{Name: "veo_3_1_r2v_lite", Family: VideoFamilyVeoLite, DefaultDurationSec: 8, VeoLock: veoLockReferences})

	for _, o := range orientations {
		register(VideoModelSpec{Name: "veo-3.1-lite-" + o.name, Family: VideoFamilyVeoLite, DefaultAspectRatio: o.ratio})
		register(VideoModelSpec{Name: "veo-3.1-lite-r2v-" + o.name, Family: VideoFamilyVeoLite, DefaultDurationSec: 8, DefaultAspectRatio: o.ratio, VeoLock: veoLockReferences})
		register(VideoModelSpec{Name: "veo-3.1-lite-r2v-8s-" + o.name, Family: VideoFamilyVeoLite, DefaultDurationSec: 8, DefaultAspectRatio: o.ratio, VeoLock: veoLockReferences})
		register(VideoModelSpec{Name: "veo_3_1_t2v_lite_" + o.name, Family: VideoFamilyVeoLite, DefaultAspectRatio: o.ratio, VeoLock: veoLockTextOnly})
		register(VideoModelSpec{Name: "veo_3_1_i2v_lite_" + o.name, Family: VideoFamilyVeoLite, DefaultAspectRatio: o.ratio, VeoLock: veoLockSingleOnly})
		register(VideoModelSpec{Name: "veo_3_1_interpolation_lite_" + o.name, Family: VideoFamilyVeoLite, DefaultAspectRatio: o.ratio, VeoLock: veoLockInterpolation})
		register(VideoModelSpec{Name: "veo_3_1_r2v_lite_" + o.name, Family: VideoFamilyVeoLite, DefaultDurationSec: 8, DefaultAspectRatio: o.ratio, VeoLock: veoLockReferences})

		for _, sec := range []int{4, 6, 8} {
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo-3.1-lite-%ds-%s", sec, o.name),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo-3.1-lite-i2v-%ds-%s", sec, o.name),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockSingleOrFL,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_t2v_lite_%ds_%s", sec, o.name),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockTextOnly,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_t2v_lite_%s_%ds", o.name, sec),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockTextOnly,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_i2v_lite_%ds_%s", sec, o.name),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockSingleOnly,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_i2v_lite_%s_%ds", o.name, sec),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockSingleOnly,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_interpolation_lite_%ds_%s", sec, o.name),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockInterpolation,
			})
			register(VideoModelSpec{
				Name:               fmt.Sprintf("veo_3_1_interpolation_lite_%s_%ds", o.name, sec),
				Family:             VideoFamilyVeoLite,
				DefaultDurationSec: sec,
				DefaultAspectRatio: o.ratio,
				VeoLock:            veoLockInterpolation,
			})
		}
	}
	for _, sec := range []int{4, 6, 8} {
		register(VideoModelSpec{Name: fmt.Sprintf("veo_3_1_t2v_lite_%ds", sec), Family: VideoFamilyVeoLite, DefaultDurationSec: sec, VeoLock: veoLockTextOnly})
		register(VideoModelSpec{Name: fmt.Sprintf("veo_3_1_i2v_lite_%ds", sec), Family: VideoFamilyVeoLite, DefaultDurationSec: sec, VeoLock: veoLockSingleOnly})
		register(VideoModelSpec{Name: fmt.Sprintf("veo_3_1_interpolation_lite_%ds", sec), Family: VideoFamilyVeoLite, DefaultDurationSec: sec, VeoLock: veoLockInterpolation})
	}
}

// SupportedVideoModels 返回 Flow 当前支持的视频模型名称列表（含标准名与后缀变体）。
func SupportedVideoModels() []string {
	out := make([]string, len(videoModelCatalog))
	for i, spec := range videoModelCatalog {
		out[i] = spec.Name
	}
	return out
}

// SupportedModels 返回 Flow 支持的全部图片与视频模型列表。
func SupportedModels() []string {
	imgs := SupportedImageModels()
	vids := SupportedVideoModels()
	out := make([]string, 0, len(imgs)+len(vids))
	out = append(out, imgs...)
	out = append(out, vids...)
	return out
}

// SupportedVideoAspectRatios 返回 Flow 视频生成支持的画幅标识。
func SupportedVideoAspectRatios() []string {
	return []string{"16:9", "9:16", "landscape", "portrait"}
}

// SupportedVideoResolutions 返回 Flow 视频生成支持的分辨率集合。
func SupportedVideoResolutions() []string {
	return []string{VideoResolution360p, VideoResolution720p}
}

// CapabilitiesAspectRatios 返回供路由规划匹配的画幅比例全集（图片 12 种比例 + 视频 landscape/portrait 别名）。
func CapabilitiesAspectRatios() []string {
	base := SupportedAspectRatios()
	extras := []string{
		"landscape",
		"portrait",
		"LANDSCAPE",
		"PORTRAIT",
		VideoAspectLandscape,
		VideoAspectPortrait,
	}
	out := make([]string, 0, len(base)+len(extras))
	out = append(out, base...)
	out = append(out, extras...)
	return out
}

// CapabilitiesResolutions 返回供路由规划匹配的分辨率全集（含大小写兼容）。
func CapabilitiesResolutions() []string {
	return []string{"1k", "2k", "4k", "8k", "1K", "2K", "4K", "8K", "360p", "720p", "360P", "720P"}
}

// ResolveVideoModel 在系统边界上一次性校验并归一化视频生成规格与参考素材类型。
// refMimes 按 spec.ReferenceIDs 顺序提供由 staging.AssetStore 校验后的 MIME 类型。
func ResolveVideoModel(spec domain.JobSpec, refMimes []string) (ResolvedVideoRequest, error) {
	if spec.Kind != domain.MediaVideo {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: unsupported video media kind %q", ErrInvalidParameter, spec.Kind)
	}
	prompt := strings.TrimSpace(spec.Prompt)
	if prompt == "" {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: prompt must not be empty", ErrInvalidParameter)
	}
	if err := validateVideoOutputCount(spec); err != nil {
		return ResolvedVideoRequest{}, err
	}
	if len(refMimes) != len(spec.ReferenceIDs) {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: reference metadata count mismatch", ErrInvalidParameter)
	}

	modelKey := strings.ToLower(strings.TrimSpace(spec.Model))
	modelSpec, ok := videoModelsByName[modelKey]
	if !ok {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: unsupported video model %q", ErrInvalidParameter, spec.Model)
	}

	ratio, orient, upstreamAspect, aspectEnum, err := resolveVideoAspectRatio(spec.AspectRatio, modelSpec.DefaultAspectRatio)
	if err != nil {
		return ResolvedVideoRequest{}, err
	}

	res, err := resolveVideoResolution(spec.Resolution, modelSpec)
	if err != nil {
		return ResolvedVideoRequest{}, err
	}

	durationSec, err := resolveVideoDuration(spec, modelSpec)
	if err != nil {
		return ResolvedVideoRequest{}, err
	}

	cleanRefs := make([]string, len(spec.ReferenceIDs))
	for i, rawID := range spec.ReferenceIDs {
		trimmed := strings.TrimSpace(rawID)
		if trimmed == "" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: reference_ids[%d] must not be empty", ErrInvalidParameter, i)
		}
		cleanRefs[i] = trimmed
	}

	out := ResolvedVideoRequest{
		Model:               modelSpec.Name,
		Family:              modelSpec.Family,
		Prompt:              prompt,
		DurationSec:         durationSec,
		AspectRatio:         ratio,
		Orientation:         orient,
		UpstreamAspectRatio: upstreamAspect,
		AspectRatioEnum:     aspectEnum,
		Resolution:          res,
		ReferenceAssetIDs:   slices.Clone(cleanRefs),
	}

	switch modelSpec.Family {
	case VideoFamilyOmni:
		return finalizeOmniRequest(out, refMimes)
	case VideoFamilyOmniExtend:
		return finalizeOmniExtendRequest(out, spec.Extra, refMimes)
	case VideoFamilyVeoLite:
		return finalizeVeoLiteRequest(out, modelSpec, spec.Extra, refMimes)
	default:
		return ResolvedVideoRequest{}, fmt.Errorf("%w: unsupported video family %q", ErrInvalidParameter, modelSpec.Family)
	}
}

func resolveVideoAspectRatio(raw, fallback string) (ratio, orient, upstream string, enumVal int, err error) {
	candidate := strings.TrimSpace(raw)
	if candidate == "" {
		candidate = fallback
	}
	normalized := strings.ToLower(strings.ReplaceAll(strings.TrimSpace(candidate), "：", ":"))
	switch normalized {
	case "16:9", "landscape", "video_aspect_ratio_landscape", "image_aspect_ratio_landscape", "image_aspect_ratio_16_9":
		return "16:9", "landscape", VideoAspectLandscape, videoAspectEnumLandscape, nil
	case "9:16", "portrait", "video_aspect_ratio_portrait", "image_aspect_ratio_portrait":
		return "9:16", "portrait", VideoAspectPortrait, videoAspectEnumPortrait, nil
	default:
		return "", "", "", 0, fmt.Errorf("%w: unsupported video aspect ratio %q (supported: 16:9/landscape, 9:16/portrait)", ErrInvalidParameter, raw)
	}
}

func resolveVideoResolution(raw string, modelSpec VideoModelSpec) (string, error) {
	trimmed := strings.ToLower(strings.TrimSpace(raw))
	if trimmed == "" {
		trimmed = modelSpec.DefaultResolution
	}
	switch modelSpec.Family {
	case VideoFamilyOmni, VideoFamilyOmniExtend:
		switch trimmed {
		case VideoResolution720p, VideoResolution360p:
			return trimmed, nil
		default:
			return "", fmt.Errorf("%w: unsupported resolution %q for %s (supported: 720p, 360p)", ErrInvalidParameter, raw, modelSpec.Name)
		}
	case VideoFamilyVeoLite:
		if trimmed == VideoResolution720p {
			return VideoResolution720p, nil
		}
		return "", fmt.Errorf("%w: unsupported resolution %q for %s (supported: 720p)", ErrInvalidParameter, raw, modelSpec.Name)
	default:
		return "", fmt.Errorf("%w: unsupported resolution %q", ErrInvalidParameter, raw)
	}
}

func resolveVideoDuration(spec domain.JobSpec, modelSpec VideoModelSpec) (int, error) {
	if spec.DurationSec < 0 {
		return 0, fmt.Errorf("%w: duration_sec must not be negative", ErrInvalidParameter)
	}
	dur := spec.DurationSec
	if dur == 0 && len(spec.Extra) > 0 {
		for _, key := range []string{"duration_sec", "durationSeconds", "duration_seconds", "duration"} {
			if rawVal, exists := spec.Extra[key]; exists && strings.TrimSpace(rawVal) != "" {
				parsed, err := parsePositiveDuration(rawVal)
				if err != nil {
					return 0, err
				}
				dur = parsed
				break
			}
		}
	}
	if dur == 0 {
		if modelSpec.DefaultDurationSec > 0 {
			dur = modelSpec.DefaultDurationSec
		} else {
			dur = DefaultVideoDurationSec
		}
	}

	switch modelSpec.Family {
	case VideoFamilyOmni:
		if dur < MinOmniDurationSec || dur > MaxOmniDurationSec {
			return 0, fmt.Errorf("%w: omni-1.2-flash duration_sec must be between %d and %d seconds, got %d", ErrInvalidParameter, MinOmniDurationSec, MaxOmniDurationSec, dur)
		}
	case VideoFamilyOmniExtend:
		if dur < MinOmniDurationSec || dur > MaxOmniExtendSec {
			return 0, fmt.Errorf("%w: omni-1.2-flash-extend duration_sec must be between %d and %d seconds, got %d", ErrInvalidParameter, MinOmniDurationSec, MaxOmniExtendSec, dur)
		}
	case VideoFamilyVeoLite:
		if dur != 4 && dur != 6 && dur != 8 {
			return 0, fmt.Errorf("%w: veo-3.1-lite duration_sec must be 4, 6, or 8 seconds, got %d", ErrInvalidParameter, dur)
		}
	}
	return dur, nil
}

func parsePositiveDuration(raw string) (int, error) {
	cleaned := strings.TrimSpace(raw)
	cleaned = strings.TrimRight(cleaned, "sS")
	cleaned = strings.TrimSpace(cleaned)
	n, err := strconv.Atoi(cleaned)
	if err != nil || n <= 0 {
		return 0, fmt.Errorf("%w: invalid duration %q", ErrInvalidParameter, raw)
	}
	return n, nil
}

func validateVideoOutputCount(spec domain.JobSpec) error {
	if spec.N < 0 || spec.N > 1 {
		return fmt.Errorf("%w: video generation supports n=1 only, got %d", ErrInvalidParameter, spec.N)
	}
	if rawN, exists := spec.Extra["n"]; exists {
		trimmed := strings.TrimSpace(rawN)
		parsed, err := strconv.Atoi(trimmed)
		if trimmed == "" || err != nil || parsed != 1 {
			return fmt.Errorf("%w: video generation does not support extra.n=%q", ErrInvalidParameter, rawN)
		}
	}
	if rawIC, exists := spec.Extra["image_count"]; exists {
		return fmt.Errorf("%w: video generation does not support extra.image_count=%q", ErrInvalidParameter, rawIC)
	}
	return nil
}

func isSupportedImageMime(mime string) bool {
	switch mime {
	case staging.MimePNG, staging.MimeJPEG, staging.MimeWebP:
		return true
	default:
		return false
	}
}

func finalizeOmniRequest(out ResolvedVideoRequest, refMimes []string) (ResolvedVideoRequest, error) {
	if len(refMimes) > MaxVideoReferences {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: omni-1.2-flash supports at most %d reference images, got %d", ErrInvalidParameter, MaxVideoReferences, len(refMimes))
	}
	for idx, mime := range refMimes {
		if !isSupportedImageMime(mime) {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: omni-1.2-flash reference_ids[%d] must be an image (got %q)", ErrInvalidParameter, idx, mime)
		}
	}
	keySuffix := ""
	if out.Resolution == VideoResolution360p {
		keySuffix = "_360p"
	}
	if len(refMimes) == 0 {
		out.Mode = VideoModeText
		out.UpstreamModel = fmt.Sprintf("macaron_cookie_t2v_%ds%s", out.DurationSec, keySuffix)
		return out, nil
	}
	out.Mode = VideoModeReferences
	out.UpstreamModel = fmt.Sprintf("macaron_cookie_r2v_%ds%s", out.DurationSec, keySuffix)
	return out, nil
}

func finalizeOmniExtendRequest(out ResolvedVideoRequest, extra map[string]string, refMimes []string) (ResolvedVideoRequest, error) {
	out.Mode = VideoModeExtend
	keySuffix := ""
	if out.Resolution == VideoResolution360p {
		keySuffix = "_360p"
	}
	out.UpstreamModel = fmt.Sprintf("macaron_cookie_extend_%ds%s", out.DurationSec, keySuffix)

	if len(refMimes) > 1 {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: omni-1.2-flash-extend requires exactly 1 source video reference, got %d", ErrInvalidParameter, len(refMimes))
	}
	if len(refMimes) == 1 {
		if refMimes[0] != staging.MimeMP4 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: omni-1.2-flash-extend source reference must be video/mp4 (got %q)", ErrInvalidParameter, refMimes[0])
		}
		return out, nil
	}

	if rawDirect := extractExtraVideoMediaID(extra); rawDirect != "" {
		parsedUUID, err := parseExtendMediaUUID(rawDirect)
		if err != nil {
			return ResolvedVideoRequest{}, err
		}
		out.DirectSourceVideoUID = parsedUUID
		return out, nil
	}

	return ResolvedVideoRequest{}, fmt.Errorf("%w: omni-1.2-flash-extend requires a source video reference in reference_ids", ErrInvalidParameter)
}

func extractExtraVideoMediaID(extra map[string]string) string {
	if len(extra) == 0 {
		return ""
	}
	for _, key := range []string{"video_media_id", "videoMediaId", "source_video_media_id", "media_generation_id"} {
		if val := strings.TrimSpace(extra[key]); val != "" {
			return val
		}
	}
	return ""
}

func parseExtendMediaUUID(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if after, ok := strings.CutPrefix(trimmed, "extend://"); ok {
		trimmed = strings.TrimSpace(after)
	}
	if _, err := uuid.Parse(trimmed); err != nil {
		return "", fmt.Errorf("%w: invalid source video media UUID %q", ErrInvalidParameter, raw)
	}
	return trimmed, nil
}

func finalizeVeoLiteRequest(
	out ResolvedVideoRequest,
	modelSpec VideoModelSpec,
	extra map[string]string,
	refMimes []string,
) (ResolvedVideoRequest, error) {
	if len(refMimes) > MaxVideoReferences {
		return ResolvedVideoRequest{}, fmt.Errorf("%w: veo-3.1-lite supports at most %d reference images, got %d", ErrInvalidParameter, MaxVideoReferences, len(refMimes))
	}
	for idx, mime := range refMimes {
		if !isSupportedImageMime(mime) {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: veo-3.1-lite reference_ids[%d] must be an image (got %q)", ErrInvalidParameter, idx, mime)
		}
	}

	refCount := len(refMimes)
	modeOverride := strings.ToLower(strings.TrimSpace(extra["video_mode"]))

	switch modelSpec.VeoLock {
	case veoLockTextOnly:
		if refCount > 0 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: text-to-video model %q does not accept reference images", ErrInvalidParameter, modelSpec.Name)
		}
		if modeOverride != "" && modeOverride != "text" && modeOverride != "t2v" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q conflicts with text-to-video model %q", ErrInvalidParameter, modeOverride, modelSpec.Name)
		}
	case veoLockSingleOnly:
		if refCount != 1 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: model %q requires exactly 1 start-frame image, got %d", ErrInvalidParameter, modelSpec.Name, refCount)
		}
		if modeOverride != "" && modeOverride != "start" && modeOverride != "first_frame" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q conflicts with start-frame model %q", ErrInvalidParameter, modeOverride, modelSpec.Name)
		}
	case veoLockSingleOrFL:
		if refCount < 1 || refCount > 2 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: model %q requires 1 or 2 frame images, got %d", ErrInvalidParameter, modelSpec.Name, refCount)
		}
		if modeOverride == "references" || modeOverride == "r2v" || modeOverride == "multi_reference" || modeOverride == "text" || modeOverride == "t2v" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q conflicts with frame model %q", ErrInvalidParameter, modeOverride, modelSpec.Name)
		}
	case veoLockInterpolation:
		if refCount != 2 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: interpolation model %q requires exactly 2 (first and last) frame images, got %d", ErrInvalidParameter, modelSpec.Name, refCount)
		}
		if modeOverride != "" && modeOverride != "start_end" && modeOverride != "first_last" && modeOverride != "interpolation" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q conflicts with interpolation model %q", ErrInvalidParameter, modeOverride, modelSpec.Name)
		}
	case veoLockReferences:
		if refCount < 1 || refCount > MaxVideoReferences {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: multi-reference model %q requires 1 to 3 reference images, got %d", ErrInvalidParameter, modelSpec.Name, refCount)
		}
		if modeOverride != "" && modeOverride != "references" && modeOverride != "r2v" && modeOverride != "multi_reference" {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q conflicts with multi-reference model %q", ErrInvalidParameter, modeOverride, modelSpec.Name)
		}
		if out.DurationSec != 8 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: multi-reference veo-3.1-lite supports 8s duration only, got %d", ErrInvalidParameter, out.DurationSec)
		}
		out.Mode = VideoModeReferences
		out.UpstreamModel = "veo_3_1_r2v_lite"
		return out, nil
	}

	if modeOverride != "" {
		switch modeOverride {
		case "references", "r2v", "multi_reference":
			if refCount < 1 || refCount > MaxVideoReferences {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q requires 1 to 3 reference images", ErrInvalidParameter, modeOverride)
			}
			if out.DurationSec != 8 {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: veo-3.1-lite multi-reference mode supports 8s duration only, got %d", ErrInvalidParameter, out.DurationSec)
			}
			out.Mode = VideoModeReferences
			out.UpstreamModel = "veo_3_1_r2v_lite"
			return out, nil
		case "start_end", "first_last", "interpolation":
			if refCount != 2 {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q requires 2 frame images", ErrInvalidParameter, modeOverride)
			}
		case "start", "first_frame":
			if refCount != 1 {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q requires 1 frame image", ErrInvalidParameter, modeOverride)
			}
		case "text", "t2v":
			if refCount != 0 {
				return ResolvedVideoRequest{}, fmt.Errorf("%w: video_mode=%q does not accept reference images", ErrInvalidParameter, modeOverride)
			}
		default:
			return ResolvedVideoRequest{}, fmt.Errorf("%w: unsupported video_mode %q", ErrInvalidParameter, modeOverride)
		}
	}

	switch refCount {
	case 0:
		out.Mode = VideoModeText
		switch out.DurationSec {
		case 4:
			out.UpstreamModel = "veo_3_1_t2v_lite_4s"
		case 6:
			out.UpstreamModel = "veo_3_1_t2v_lite_6s"
		default:
			out.UpstreamModel = "veo_3_1_t2v_lite"
		}
		return out, nil

	case 1:
		out.Mode = VideoModeStartImage
		switch out.DurationSec {
		case 4:
			out.UpstreamModel = "veo_3_1_i2v_s_lite_4s"
		case 6:
			out.UpstreamModel = "veo_3_1_i2v_s_lite_6s"
		default:
			out.UpstreamModel = "veo_3_1_i2v_lite"
		}
		return out, nil

	case 2:
		out.Mode = VideoModeStartEnd
		switch out.DurationSec {
		case 4:
			out.UpstreamModel = "veo_3_1_i2v_s_lite_4s_fl"
		case 6:
			out.UpstreamModel = "veo_3_1_i2v_s_lite_6s_fl"
		default:
			out.UpstreamModel = "veo_3_1_interpolation_lite"
		}
		return out, nil

	case 3:
		if out.DurationSec != 8 {
			return ResolvedVideoRequest{}, fmt.Errorf("%w: veo-3.1-lite 3-image multi-reference mode supports 8s duration only, got %d", ErrInvalidParameter, out.DurationSec)
		}
		out.Mode = VideoModeReferences
		out.UpstreamModel = "veo_3_1_r2v_lite"
		return out, nil

	default:
		return ResolvedVideoRequest{}, fmt.Errorf("%w: unsupported reference image count %d", ErrInvalidParameter, refCount)
	}
}
