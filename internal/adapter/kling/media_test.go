package kling

import (
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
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
		!RegionCN.validReferenceURL(result.Data["url"]+"/probe.png", nil) ||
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
		state, err := c.status(task, adapter.UpstreamReceipt{})
		if err != nil || state.Phase != phase || len(state.MediaURLs) != 0 || state.CreditCostKnown {
			t.Fatal("进行中的任务不应返回成品或猜测费用", sample, err)
		}
	}
}

func TestRegionGenerationAndProxyRules(t *testing.T) {
	t.Parallel()
	if !RegionCN.GenerationReady() || !RegionGlobal.GenerationReady() || Region("").GenerationReady() {
		t.Fatal("只有已核验三类媒体域名的区域能生成")
	}
	if _, err := NewGenerationClient(RegionGlobal, newTestStore(t), nil); err != nil {
		t.Fatal("海外区域已解锁生成授权", err)
	}
	direct := true
	proxy := false
	if !RegionCN.BypassProxy(nil) || RegionGlobal.BypassProxy(nil) ||
		!RegionGlobal.BypassProxy(&direct) || RegionCN.BypassProxy(&proxy) {
		t.Fatal("区域默认和显式代理设置不符")
	}
}

func TestReadOnlyTaskReport(t *testing.T) {
	t.Parallel()
	for _, region := range []Region{RegionCN, RegionGlobal} {
		c, err := New(region, newTestStore(t), nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, remote := range []*mcpclient.Client{c.legacy, c.mcp} {
			if !remote.IsAllowedTool("query_tasks") || remote.IsAllowedTool("text_to_audio") ||
				remote.IsAllowedTool(finalTool) || remote.IsAllowedTool("file_upload") {
				t.Fatal("只读权限范围不符", region)
			}
			var task queryResponse
			fixture(t, RegionCN, "query_image_to_image_completed", &task)
			report, err := c.taskReport(remote.Endpoint(), task)
			if err != nil || report.Resource != remote.Endpoint() || report.Region != region ||
				report.Status != "completed" || len(report.Works) != 1 {
				t.Fatal("已有任务摘要不符", err)
			}
			w := report.Works[0]
			if w.Kind != "image" || w.Trusted || w.CanFinalize || !slices.Equal(w.Hosts, []string{"p4-fdl.klingai.com"}) {
				t.Fatal("脱敏样本只含域名，不能获得下载或成片许可")
			}
			inProgress := queryResponse{
				Status: "RUNNING",
				Works:  []work{{Status: "RUNNING", ContentType: ""}},
			}
			runningReport, err := c.taskReport(remote.Endpoint(), inProgress)
			if err != nil || runningReport.Status != "running" || len(runningReport.Works) != 0 {
				t.Fatalf("进行中任务占位作品不应报错: report=%+v err=%v", runningReport, err)
			}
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
		if err != nil || u.Scheme != "https" || u.RawQuery != "" || u.Path != "" || !RegionCN.ValidResultURL(task.Works[0].URL+"/probe.png") {
			t.Fatal("脱敏域名不在中国站清单内", tool)
		}
		if _, err := c.status(task, adapter.UpstreamReceipt{MediaKind: domain.MediaAudio}); err == nil ||
			!strings.Contains(err.Error(), "work type") {
			t.Fatal("音频任务不能接收图像或视频", err)
		}
		if _, err := c.status(task, adapter.UpstreamReceipt{MediaKind: outputKind(tool)}); err == nil {
			t.Fatal("脱敏样本没有作品路径，不可直接下载")
		}
	}
}
