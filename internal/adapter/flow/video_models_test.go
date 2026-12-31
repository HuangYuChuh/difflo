package flow

import (
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func TestResolveVideoModelValidCases(t *testing.T) {
	t.Parallel()

	srcVideoUUID := uuid.NewString()

	cases := []struct {
		name             string
		spec             domain.JobSpec
		refMimes         []string
		wantFamily       VideoFamily
		wantMode         VideoMode
		wantUpstream     string
		wantDur          int
		wantRatio        string
		wantOrient       string
		wantRatioEnum    int
		wantRes          string
		wantDirectSrcUID string
	}{
		{
			name: "omni_default_8s_landscape_720p",
			spec: domain.JobSpec{
				Kind:   domain.MediaVideo,
				Model:  "omni-1.2-flash",
				Prompt: "a whale swimming through clouds",
			},
			wantFamily:    VideoFamilyOmni,
			wantMode:      VideoModeText,
			wantUpstream:  "macaron_cookie_t2v_8s",
			wantDur:       8,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "omni_3s_portrait_360p",
			spec: domain.JobSpec{
				Kind:        domain.MediaVideo,
				Model:       "omni-1.2-flash",
				Prompt:      "neon rain",
				DurationSec: 3,
				AspectRatio: "portrait",
				Resolution:  "360P",
			},
			wantFamily:    VideoFamilyOmni,
			wantMode:      VideoModeText,
			wantUpstream:  "macaron_cookie_t2v_3s_360p",
			wantDur:       3,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "360p",
		},
		{
			name: "omni_15s_9_16_with_2_reference_images",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash",
				Prompt:       "time-lapse bloom",
				DurationSec:  15,
				AspectRatio:  "9:16",
				Resolution:   "720p",
				ReferenceIDs: []string{"ast_111111111111111111111111", "ast_222222222222222222222222"},
			},
			refMimes:      []string{staging.MimePNG, staging.MimeJPEG},
			wantFamily:    VideoFamilyOmni,
			wantMode:      VideoModeReferences,
			wantUpstream:  "macaron_cookie_r2v_15s",
			wantDur:       15,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "720p",
		},
		{
			name: "omni_suffixed_variant_12s_portrait_360p",
			spec: domain.JobSpec{
				Kind:   domain.MediaVideo,
				Model:  "omni-1.2-flash-12s-portrait-360p",
				Prompt: "lantern festival",
			},
			wantFamily:    VideoFamilyOmni,
			wantMode:      VideoModeText,
			wantUpstream:  "macaron_cookie_t2v_12s_360p",
			wantDur:       12,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "360p",
		},
		{
			name: "omni_extend_with_staged_mp4",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash-extend",
				Prompt:       "camera keeps panning right",
				DurationSec:  6,
				AspectRatio:  "landscape",
				ReferenceIDs: []string{"ast_333333333333333333333333"},
			},
			refMimes:      []string{staging.MimeMP4},
			wantFamily:    VideoFamilyOmniExtend,
			wantMode:      VideoModeExtend,
			wantUpstream:  "macaron_cookie_extend_6s",
			wantDur:       6,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "omni_extend_with_direct_media_uuid_in_extra",
			spec: domain.JobSpec{
				Kind:        domain.MediaVideo,
				Model:       "omni-1.2-flash-extend",
				Prompt:      "continue motion",
				AspectRatio: "9:16",
				Resolution:  "360p",
				Extra:       map[string]string{"video_media_id": "extend://" + srcVideoUUID},
			},
			wantFamily:       VideoFamilyOmniExtend,
			wantMode:         VideoModeExtend,
			wantUpstream:     "macaron_cookie_extend_8s_360p",
			wantDur:          8,
			wantRatio:        "9:16",
			wantOrient:       "portrait",
			wantRatioEnum:    videoAspectEnumPortrait,
			wantRes:          "360p",
			wantDirectSrcUID: srcVideoUUID,
		},
		{
			name: "veo_lite_t2v_default_8s",
			spec: domain.JobSpec{
				Kind:   domain.MediaVideo,
				Model:  "veo-3.1-lite",
				Prompt: "ocean waves crashing on rocks",
			},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeText,
			wantUpstream:  "veo_3_1_t2v_lite",
			wantDur:       8,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_t2v_4s_portrait",
			spec: domain.JobSpec{
				Kind:        domain.MediaVideo,
				Model:       "veo-3.1-lite",
				Prompt:      "cat stretching",
				DurationSec: 4,
				AspectRatio: "PORTRAIT",
			},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeText,
			wantUpstream:  "veo_3_1_t2v_lite_4s",
			wantDur:       4,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_first_frame_6s",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "start walking forward",
				DurationSec:  6,
				ReferenceIDs: []string{"ast_111111111111111111111111"},
			},
			refMimes:      []string{staging.MimePNG},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeStartImage,
			wantUpstream:  "veo_3_1_i2v_s_lite_6s",
			wantDur:       6,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_first_last_frame_8s_interpolation",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "morph from seed to tree",
				AspectRatio:  "9:16",
				ReferenceIDs: []string{"ast_111111111111111111111111", "ast_222222222222222222222222"},
			},
			refMimes:      []string{staging.MimePNG, staging.MimeWebP},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeStartEnd,
			wantUpstream:  "veo_3_1_interpolation_lite",
			wantDur:       8,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_first_last_frame_4s",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "door opens",
				DurationSec:  4,
				ReferenceIDs: []string{"ast_111111111111111111111111", "ast_222222222222222222222222"},
			},
			refMimes:      []string{staging.MimeJPEG, staging.MimeJPEG},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeStartEnd,
			wantUpstream:  "veo_3_1_i2v_s_lite_4s_fl",
			wantDur:       4,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_multi_reference_3_images",
			spec: domain.JobSpec{
				Kind:        domain.MediaVideo,
				Model:       "veo-3.1-lite",
				Prompt:      "character walks into the cafe holding the cup",
				AspectRatio: "16:9",
				ReferenceIDs: []string{
					"ast_111111111111111111111111",
					"ast_222222222222222222222222",
					"ast_333333333333333333333333",
				},
			},
			refMimes:      []string{staging.MimePNG, staging.MimePNG, staging.MimePNG},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeReferences,
			wantUpstream:  "veo_3_1_r2v_lite",
			wantDur:       8,
			wantRatio:     "16:9",
			wantOrient:    "landscape",
			wantRatioEnum: videoAspectEnumLandscape,
			wantRes:       "720p",
		},
		{
			name: "veo_lite_explicit_r2v_alias_with_2_images",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite-r2v-8s-portrait",
				Prompt:       "combine two references",
				ReferenceIDs: []string{"ast_111111111111111111111111", "ast_222222222222222222222222"},
			},
			refMimes:      []string{staging.MimePNG, staging.MimeJPEG},
			wantFamily:    VideoFamilyVeoLite,
			wantMode:      VideoModeReferences,
			wantUpstream:  "veo_3_1_r2v_lite",
			wantDur:       8,
			wantRatio:     "9:16",
			wantOrient:    "portrait",
			wantRatioEnum: videoAspectEnumPortrait,
			wantRes:       "720p",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ResolveVideoModel(tc.spec, tc.refMimes)
			if err != nil {
				t.Fatalf("ResolveVideoModel unexpected error: %v", err)
			}
			if got.Family != tc.wantFamily ||
				got.Mode != tc.wantMode ||
				got.UpstreamModel != tc.wantUpstream ||
				got.DurationSec != tc.wantDur ||
				got.AspectRatio != tc.wantRatio ||
				got.Orientation != tc.wantOrient ||
				got.AspectRatioEnum != tc.wantRatioEnum ||
				got.Resolution != tc.wantRes ||
				got.DirectSourceVideoUID != tc.wantDirectSrcUID {
				t.Fatalf("unexpected resolved video request: %+v", got)
			}
		})
	}
}

func TestResolveVideoModelInvalidCases(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name     string
		spec     domain.JobSpec
		refMimes []string
	}{
		{
			name: "wrong_media_kind",
			spec: domain.JobSpec{Kind: domain.MediaImage, Model: "omni-1.2-flash", Prompt: "cat"},
		},
		{
			name: "empty_prompt",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "   "},
		},
		{
			name: "unknown_video_model",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "sora-2", Prompt: "cat"},
		},
		{
			name: "omni_duration_too_short_2s",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", DurationSec: 2},
		},
		{
			name: "omni_duration_too_long_16s",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", DurationSec: 16},
		},
		{
			name: "omni_negative_duration",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", DurationSec: -1},
		},
		{
			name: "omni_invalid_extra_duration",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", Extra: map[string]string{"duration": "19s"}},
		},
		{
			name: "omni_unsupported_square_aspect_ratio",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", AspectRatio: "1:1"},
		},
		{
			name: "omni_unsupported_4k_resolution",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash", Prompt: "cat", Resolution: "4k"},
		},
		{
			name: "omni_too_many_references_4",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash",
				Prompt:       "cat",
				ReferenceIDs: []string{"a1", "a2", "a3", "a4"},
			},
			refMimes: []string{staging.MimePNG, staging.MimePNG, staging.MimePNG, staging.MimePNG},
		},
		{
			name: "omni_rejects_video_reference",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash",
				Prompt:       "cat",
				ReferenceIDs: []string{"a1"},
			},
			refMimes: []string{staging.MimeMP4},
		},
		{
			name: "omni_extend_missing_source_video",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "omni-1.2-flash-extend", Prompt: "continue"},
		},
		{
			name: "omni_extend_rejects_image_reference",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash-extend",
				Prompt:       "continue",
				ReferenceIDs: []string{"ast_111111111111111111111111"},
			},
			refMimes: []string{staging.MimePNG},
		},
		{
			name: "omni_extend_rejects_multiple_references",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash-extend",
				Prompt:       "continue",
				ReferenceIDs: []string{"ast_1", "ast_2"},
			},
			refMimes: []string{staging.MimeMP4, staging.MimeMP4},
		},
		{
			name: "omni_extend_rejects_invalid_direct_uuid",
			spec: domain.JobSpec{
				Kind:   domain.MediaVideo,
				Model:  "omni-1.2-flash-extend",
				Prompt: "continue",
				Extra:  map[string]string{"video_media_id": "not-a-uuid"},
			},
		},
		{
			name: "omni_extend_duration_out_of_range_12s",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "omni-1.2-flash-extend",
				Prompt:       "continue",
				DurationSec:  12,
				ReferenceIDs: []string{"ast_1"},
			},
			refMimes: []string{staging.MimeMP4},
		},
		{
			name: "veo_lite_invalid_duration_5s",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "cat", DurationSec: 5},
		},
		{
			name: "veo_lite_rejects_360p_resolution",
			spec: domain.JobSpec{Kind: domain.MediaVideo, Model: "veo-3.1-lite", Prompt: "cat", Resolution: "360p"},
		},
		{
			name: "veo_lite_3_refs_rejects_4s_duration",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "cat",
				DurationSec:  4,
				ReferenceIDs: []string{"a1", "a2", "a3"},
			},
			refMimes: []string{staging.MimePNG, staging.MimePNG, staging.MimePNG},
		},
		{
			name: "veo_lite_rejects_mp4_reference",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "cat",
				ReferenceIDs: []string{"a1"},
			},
			refMimes: []string{staging.MimeMP4},
		},
		{
			name: "veo_lite_interpolation_alias_requires_2_images",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo_3_1_interpolation_lite",
				Prompt:       "cat",
				ReferenceIDs: []string{"a1"},
			},
			refMimes: []string{staging.MimePNG},
		},
		{
			name: "blank_reference_id",
			spec: domain.JobSpec{
				Kind:         domain.MediaVideo,
				Model:        "veo-3.1-lite",
				Prompt:       "cat",
				ReferenceIDs: []string{"   "},
			},
			refMimes: []string{staging.MimePNG},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ResolveVideoModel(tc.spec, tc.refMimes); !errors.Is(err, ErrInvalidParameter) {
				t.Fatalf("expected ErrInvalidParameter for %s, got %v", tc.name, err)
			}
		})
	}
}

func TestVideoProtocolArgumentBuildersAndCatalog(t *testing.T) {
	t.Parallel()

	models := SupportedVideoModels()
	for _, required := range []string{"omni-1.2-flash", "omni-1.2-flash-extend", "veo-3.1-lite"} {
		if !slices.Contains(models, required) {
			t.Fatalf("SupportedVideoModels missing %q", required)
		}
	}

	projID := uuid.NewString()
	img1 := uuid.NewString()
	img2 := uuid.NewString()
	img3 := uuid.NewString()
	vidID := uuid.NewString()

	// 1. Text-to-video (YhhmEf)
	rpcID, env, err := buildVideoGenerationArgument(projID, ResolvedVideoRequest{
		Mode:            VideoModeText,
		UpstreamModel:   "macaron_cookie_t2v_15s",
		Prompt:          "sunrise",
		AspectRatioEnum: videoAspectEnumLandscape,
	}, "tok-1", nil, "")
	if err != nil || rpcID != rpcGenerateVideoText {
		t.Fatalf("text builder failed: rpc=%s err=%v", rpcID, err)
	}
	reqList := env[0].([]any)[0].([]any)
	if reqList[1] != "macaron_cookie_t2v_15s" || reqList[2] != 2 {
		t.Fatalf("unexpected YhhmEf request shape: %+v", reqList)
	}

	// 2. First/last frame (nprQif)
	rpcID, env, err = buildVideoGenerationArgument(projID, ResolvedVideoRequest{
		Mode:            VideoModeStartEnd,
		UpstreamModel:   "veo_3_1_interpolation_lite",
		Prompt:          "morph",
		AspectRatioEnum: videoAspectEnumPortrait,
	}, "tok-2", []string{img1, img2}, "")
	if err != nil || rpcID != rpcGenerateVideoStartEnd {
		t.Fatalf("start_end builder failed: rpc=%s err=%v", rpcID, err)
	}
	reqList = env[0].([]any)[0].([]any)
	if reqList[4].([]any)[1] != img1 || reqList[5].([]any)[1] != img2 || reqList[2] != 1 {
		t.Fatalf("unexpected nprQif request shape: %+v", reqList)
	}

	// 3. Multi-reference (MZZa6b)
	rpcID, env, err = buildVideoGenerationArgument(projID, ResolvedVideoRequest{
		Mode:            VideoModeReferences,
		UpstreamModel:   "veo_3_1_r2v_lite",
		Prompt:          "three refs",
		AspectRatioEnum: videoAspectEnumLandscape,
	}, "tok-3", []string{img1, img2, img3}, "")
	if err != nil || rpcID != rpcGenerateVideoReferences {
		t.Fatalf("references builder failed: rpc=%s err=%v", rpcID, err)
	}
	reqList = env[0].([]any)[0].([]any)
	if len(reqList[1].([]any)) != 3 || reqList[2] != "veo_3_1_r2v_lite" {
		t.Fatalf("unexpected MZZa6b request shape: %+v", reqList)
	}

	// 4. Extend (fZytfe)
	rpcID, env, err = buildVideoGenerationArgument(projID, ResolvedVideoRequest{
		Mode:            VideoModeExtend,
		UpstreamModel:   "macaron_cookie_extend_8s",
		Prompt:          "keep going",
		AspectRatioEnum: videoAspectEnumLandscape,
	}, "tok-4", nil, vidID)
	if err != nil || rpcID != rpcExtendVideo {
		t.Fatalf("extend builder failed: rpc=%s err=%v", rpcID, err)
	}
	reqList = env[0].([]any)[0].([]any)
	if reqList[0].([]any)[1] != vidID || reqList[2] != "macaron_cookie_extend_8s" {
		t.Fatalf("unexpected fZytfe request shape: %+v", reqList)
	}
}
