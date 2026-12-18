package kling

import (
	"net/url"
	"slices"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestObservedUploadContract(t *testing.T) {
	t.Parallel()
	var ticket map[string]string
	fixture(t, RegionCN, "file_upload", &ticket)
	if ticket["ticket"] != "string" || ticket["expireAt"] != "float64" ||
		ticket["uploadUrl"] != ticket["upload_url"] || ticket["uploadUrl"] != "https://klingai.com" {
		t.Fatal("上传凭据结构发生变化")
	}
	var result struct{ Data map[string]string }
	fixture(t, RegionCN, "upload_result", &result)
	media, err := url.Parse(result.Data["url"])
	if err != nil || media.Path != "" || media.RawQuery != "" || media.Scheme != "https" ||
		!slices.Contains(verifiedHosts[RegionCN].reference, media.Host) ||
		result.Data["fileSize"] != "float64" || result.Data["fileType"] != "string" {
		t.Fatal("上传响应结构或域名发生变化")
	}
}

func TestObservedPendingTasks(t *testing.T) {
	t.Parallel()
	c := accountClient{Client: &Client{region: RegionCN}}
	for sample, phase := range map[string]domain.JobPhase{
		"query_image_to_video_queuing": domain.PhaseQueued,
		"query_image_to_video_running": domain.PhaseRunning,
		"query_image_to_image_running": domain.PhaseRunning,
	} {
		var task queryResponse
		fixture(t, RegionCN, sample, &task)
		state, err := c.status(task, nil)
		if err != nil || state.Phase != phase || len(state.MediaURLs) != 0 || state.CreditCostKnown {
			t.Fatal("进行中的任务不应返回成品或猜测费用", sample, err)
		}
	}
}

func TestObservedGenerationContracts(t *testing.T) {
	t.Parallel()
	c := accountClient{Client: &Client{region: RegionCN}, watermarkFree: true}
	for _, tool := range []string{"image_to_image", "image_to_video"} {
		var receipt map[string]string
		fixture(t, RegionCN, "submit_"+tool, &receipt)
		if receipt["generationId"] != "string" || receipt["creditsConsumed"] != "float64" ||
			receipt["generationId"] != receipt["generation_id"] || receipt["credits_consumed"] != receipt["creditsConsumed"] {
			t.Fatal("真实回执字段类型不符", tool)
		}
		var task queryResponse
		fixture(t, RegionCN, "query_"+tool+"_completed", &task)
		if len(task.Works) != 1 || task.Status != "COMPLETED" || task.Works[0].ContentType != string(generationKinds[tool]) {
			t.Fatal("成品字段或状态不符", tool)
		}
		u, err := url.Parse(task.Works[0].URL)
		if err != nil || u.Scheme != "https" || u.RawQuery != "" || u.Path != "" || !slices.Contains(verifiedHosts[RegionCN].result, u.Host) {
			t.Fatal("脱敏域名不在中国站清单内", tool)
		}
		if _, err := c.status(task, nil); err == nil {
			t.Fatal("脱敏样本没有作品路径，不可直接下载")
		}
	}
}
