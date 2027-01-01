package kling

import (
	"errors"
	"slices"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

func TestPreviewOfficialCatalog(t *testing.T) {
	t.Parallel()
	var id identity
	fixture(t, RegionCN, "models", &id)
	var tools []mcpclient.ToolInfo
	fixture(t, RegionCN, "tools_list", &tools)
	names := id.Models.generationTools(tools)
	if !id.Models.supportsFinal() || !slices.Contains(names, finalTool) || slices.Contains(names, "text_to_audio") {
		t.Fatal("可灵样本中的草稿与音频权限不符")
	}
	if _, err := id.Models.finalPlan(""); err == nil {
		t.Fatal("缺少最新作品引用时不可升级")
	}
	spec := domain.JobSpec{
		Kind: domain.MediaVideo, Prompt: "日出", Model: PreviewModel,
		Resolution: "480p", DurationSec: 5,
	}
	plan, err := id.Models.PlanTool("text_to_video", spec, nil)
	if err != nil || plan.Model != PreviewModel || plan.Tool != "text_to_video" {
		t.Fatal("未能按账号清单准备视频草稿", err)
	}
	if _, err := id.Models.PlanTool(finalTool, spec, nil); err == nil {
		t.Fatal("通用生成接口不能直接转成片")
	}
	var task queryResponse
	for _, fixtureName := range []string{"query_image_to_video_completed", "query_image_to_video_running"} {
		fixture(t, RegionCN, fixtureName, &task)
		if ref, err := task.currentDraft(); err == nil || ref != "" {
			t.Fatal("普通视频或进行中的任务不可转成片")
		}
	}
	audio := domain.JobSpec{Kind: domain.MediaAudio, Model: "kling-audio-v1_0", Prompt: "雨声"}
	if _, err := id.Models.PlanTool("text_to_audio", audio, nil); !errors.Is(err, adapter.ErrCandidateIneligible) {
		t.Fatal("没有音频权限的账号不应生成音频参数")
	}
}

func TestCurrentDraftLiveProductionShape(t *testing.T) {
	t.Parallel()
	var liveDraft queryResponse
	fixture(t, RegionGlobal, "query_draft_480p_completed", &liveDraft)
	ref, err := liveDraft.currentDraft()
	if err != nil || ref != "redacted-work-ref" {
		t.Fatalf("expected live 480p draft without isSample to be finalizable, got ref=%q err=%v", ref, err)
	}

	boolPtr := func(v bool) *bool { return &v }
	for _, tc := range []struct {
		name string
		w    work
	}{
		{
			name: "explicit_isSample_false",
			w: work{
				ContentType: "video", Status: "COMPLETED", CanUpscaleFinal: true, WorkRef: "ref",
				SampleInfo: &sampleInfo{IsSample: boolPtr(false), IsExpired: boolPtr(false)},
			},
		},
		{
			name: "expired_draft",
			w: work{
				ContentType: "video", Status: "COMPLETED", CanUpscaleFinal: true, WorkRef: "ref",
				SampleInfo: &sampleInfo{IsExpired: boolPtr(true)},
			},
		},
		{
			name: "missing_isExpired",
			w: work{
				ContentType: "video", Status: "COMPLETED", CanUpscaleFinal: true, WorkRef: "ref",
				SampleInfo: &sampleInfo{},
			},
		},
		{
			name: "cannot_upscale_final",
			w: work{
				ContentType: "video", Status: "COMPLETED", CanUpscaleFinal: false, WorkRef: "ref",
				SampleInfo: &sampleInfo{IsExpired: boolPtr(false)},
			},
		},
		{
			name: "empty_workRef",
			w: work{
				ContentType: "video", Status: "COMPLETED", CanUpscaleFinal: true, WorkRef: "  ",
				SampleInfo: &sampleInfo{IsExpired: boolPtr(false)},
			},
		},
	} {
		resp := queryResponse{Status: "COMPLETED", Works: []work{tc.w}}
		if got, err := resp.currentDraft(); err == nil || got != "" {
			t.Fatalf("%s: expected rejection, got ref=%q err=%v", tc.name, got, err)
		}
	}
}
