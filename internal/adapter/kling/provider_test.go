package kling

import (
	"context"
	"crypto/rand"
	"errors"
	"net/url"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestFirstQueryHonorsSubmissionTimeAndCancellation(t *testing.T) {
	t.Parallel()
	for _, kind := range []domain.MediaKind{domain.MediaImage, domain.MediaVideo, domain.MediaAudio} {
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
		r := adapter.UpstreamReceipt{MediaKind: kind, SubmittedAt: time.Now()}
		err := waitFirstPoll(ctx, r)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal("新任务要等待，取消请求应立即退出", kind, err)
		}
		r.SubmittedAt = r.SubmittedAt.Add(-minPollInterval(kind))
		ctx, cancel = context.WithTimeout(t.Context(), time.Second)
		err = waitFirstPoll(ctx, r)
		cancel()
		if err != nil {
			t.Fatal("查询历史任务不应重复等待", kind, err)
		}
	}
}

func TestKlingMediaOriginIsExact(t *testing.T) {
	t.Parallel()
	c, err := New(RegionCN, newTestStore(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	origin, err := url.Parse(c.mcp.Endpoint())
	if err != nil {
		t.Fatal(err)
	}
	hosts := []string{origin.Hostname()}
	if !trustedMediaURL(origin.String(), hosts) {
		t.Fatal("HTTPS 地址与指定主机完全一致")
	}
	for _, u := range []string{
		"http://klingai.com/mcp", "https://klingai.com:8080/mcp",
		"https://klingai.com@127.0.0.1/mcp", "https://kling.ai/mcp",
		"https://user@klingai.com/mcp", "https://127.0.0.1/mcp",
		"https://klingai.com/v1/media/assets/ast_", "https://klingai.com/mcp#fragment",
	} {
		if trustedMediaURL(u, hosts) {
			t.Error("不应信任", u)
		}
	}
}

func TestChooseToolForMedia(t *testing.T) {
	t.Parallel()
	image := stagedPNG(t).Meta.AssetID
	p := &Provider{}
	refs := map[string]domain.MediaKind{image: domain.MediaImage}
	for _, kind := range p.Capabilities().MediaKinds {
		spec := domain.JobSpec{Kind: kind}
		textTool, _ := selectTool(spec, nil)
		if kind == domain.MediaAudio {
			spec.ReferenceIDs = []string{image}
			spec.Prompt, spec.Model = "小雨", "kling-audio-v1_0"
			if textTool != "text_to_audio" || spec.ValidateAudio() == nil {
				t.Fatal("文生音频不能接受图片")
			}
			continue
		}
		withRef, _ := selectTool(spec, refs)
		if textTool != "text_to_"+string(kind) || withRef != "image_to_"+string(kind) {
			t.Fatal("素材类型选择错误", textTool, withRef)
		}
	}
	spec := domain.JobSpec{Kind: domain.MediaVideo, Extra: map[string]string{"motionDirection": "video"}}
	if tool, _ := selectTool(spec, refs); tool != "motion_control" {
		t.Fatal("动作控制未识别")
	}
	spec.Extra = map[string]string{"kling_tool": "omni_ref_video", "imageCount": "1"}
	tool, bound := selectTool(spec, refs)
	if tool != "omni_ref_video" || spec.Extra["kling_tool"] != tool || len(bound.Extra) != 1 || bound.Extra["imageCount"] != "1" {
		t.Fatal("显式工具名不得修改原请求或被当成模型参数")
	}
}

func TestProviderReconcileWithoutReceipt(t *testing.T) {
	t.Parallel()
	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{t.Name(): {Region: RegionCN}},
		Vault:    newTestStore(t), JournalPath: ":memory:",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	key := rand.Text()
	submission := beginImage(t, p.journal, key)
	if _, err := p.Reconcile(t.Context(), t.Name(), key); !errors.Is(err, ErrSubmitUncertain) {
		t.Fatal("缺少回执不允许查询", err)
	}
	if err := submission.MarkUncertain(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reconcile(t.Context(), t.Name(), key); !errors.Is(err, ErrSubmitUncertain) {
		t.Fatal("对账不得重新提交或猜测任务编号", err)
	}
}

func TestProviderIsolatesRegions(t *testing.T) {
	t.Parallel()
	p, err := NewProvider(t.Context(), Config{
		Accounts: map[string]AccountConfig{
			"cn":     {Region: RegionCN},
			"global": {Region: RegionGlobal},
		},
		Vault: newTestStore(t), JournalPath: ":memory:",
	})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if !RegionGlobal.GenerationReady() {
		t.Fatal("海外站应支持生成")
	}
	if _, err := p.Prepare(t.Context(), "global", domain.JobSpec{}); err == nil {
		t.Fatal("缺少幂等键时应拒绝准备")
	}
	key := rand.Text()
	s, err := p.journal.RecordInFlight(t.Context(), RegionCN, "cn", key, "text_to_image", "kling-image-v4_0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.Reconcile(t.Context(), "global", key); !errors.Is(err, ErrJournalAffinity) {
		t.Fatal("不得跨区对账", err)
	}
	r := adapter.UpstreamReceipt{Provider: ProviderName, AccountID: "global", UpstreamJobID: "cn:" + s.TaskTraceID().String()}
	if _, err := p.Poll(t.Context(), r); !errors.Is(err, ErrJournalAffinity) {
		t.Fatal("不得跨区查询", err)
	}
}
