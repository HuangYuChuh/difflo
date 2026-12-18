package kling

import (
	"errors"
	"slices"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestPlansUseOfficialKlingCatalog(t *testing.T) {
	t.Parallel()
	var id identity
	fixture(t, RegionCN, "models", &id)
	image := stagedPNG(t).Meta.AssetID
	video := "video_1"
	refs := map[string]domain.MediaKind{image: domain.MediaImage, video: domain.MediaVideo}
	for _, tc := range []struct {
		tool  string
		kind  domain.MediaKind
		ids   []string
		slots []string
	}{
		{"text_to_image", domain.MediaImage, nil, nil},
		{"image_to_image", domain.MediaImage, []string{image}, []string{"image_1"}},
		{"text_to_video", domain.MediaVideo, nil, nil},
		{"image_to_video", domain.MediaVideo, []string{image, image}, []string{"first_image", "tail_image"}},
		{"motion_control", domain.MediaVideo, []string{image, video}, []string{"image", "video"}},
		{"omni_ref_video", domain.MediaVideo, []string{video, image}, []string{"image_1", "video_1"}},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			spec := domain.JobSpec{Kind: tc.kind, ReferenceIDs: tc.ids, Prompt: "海边的日出"}
			if tc.tool == "motion_control" {
				spec.Extra = map[string]string{"motionDirection": "video"}
			} else if tc.kind == domain.MediaVideo {
				spec.DurationSec = 5
			} else {
				spec.Resolution = "2K"
			}
			plan, err := id.Models.PlanTool(tc.tool, spec, refs)
			if err != nil || plan.Model != id.Models[tc.tool].Default {
				t.Fatal("模型选择失败", err)
			}
			var slots []string
			for _, slot := range plan.inputs {
				slots = append(slots, slot.name)
			}
			if !slices.Equal(slots, tc.slots) {
				t.Fatal("素材槽位错误", slots)
			}
			trace, err := uuid.NewV7()
			if err != nil {
				t.Fatal(err)
			}
			payload, err := plan.Envelope(trace, nil)
			if len(tc.ids) > 0 {
				if err == nil || payload != nil {
					t.Fatal("缺少已上传地址时不能生成请求")
				}
				return
			}
			if err != nil || payload["model"] != plan.Model || payload["taskTraceId"] != trace.String() {
				t.Fatal("参数组装失败", err)
			}
			want := "duration"
			if tc.kind == domain.MediaImage {
				want = "img_resolution"
			}
			if len(plan.arguments) != 2 || plan.arguments[1]["name"] != want {
				t.Fatal("标准参数名称错误")
			}
		})
	}
}

func TestPlanRejectsUnavailableModelAndInvalidArguments(t *testing.T) {
	t.Parallel()
	var id identity
	fixture(t, RegionCN, "models", &id)
	catalog := id.Models
	spec := domain.JobSpec{Kind: domain.MediaImage, Model: catalog["text_to_video"].Default, Prompt: "日出"}
	if _, err := catalog.PlanTool("text_to_image", spec, nil); !errors.Is(err, adapter.ErrCandidateIneligible) {
		t.Fatal("账号不支持指定模型时需要跳过该候选")
	}
	spec.Model = ""
	for _, key := range []string{"prompt", "taskTraceId", "inputs", "model"} {
		spec.Extra = map[string]string{key: spec.Prompt}
		if _, err := catalog.PlanTool("text_to_image", spec, nil); err == nil {
			t.Fatal("不允许额外参数覆盖请求结构")
		}
	}
	spec.Extra = nil
	if _, err := catalog.PlanTool("image_to_image", spec, nil); err == nil {
		t.Fatal("图生图不能缺少参考图")
	}
	image := stagedPNG(t).Meta.AssetID
	spec.Kind = domain.MediaVideo
	spec.Model = "kling-video-v4_0_flash"
	spec.ReferenceIDs = []string{image, image}
	refs := map[string]domain.MediaKind{image: domain.MediaImage}
	if _, err := catalog.PlanTool("image_to_video", spec, refs); err == nil {
		t.Fatal("只支持首帧时不能忽略多余的参考图")
	}
	spec.Model = ""
	spec.ReferenceIDs = []string{image}
	if _, err := catalog.PlanTool("motion_control", spec, refs); err == nil {
		t.Fatal("缺少运动方向时不能继续")
	}
}
