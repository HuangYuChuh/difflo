//go:build klinglive

package kling

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestLivePublicDiscovery(t *testing.T) {
	for _, region := range []Region{RegionCN, RegionGlobal} {
		t.Run(string(region), func(t *testing.T) {
			client, err := New(region, newTestStore(t), nil)
			if err != nil {
				t.Fatal(err)
			}
			for _, remote := range []*mcpclient.Client{client.mcp, client.legacy} {
				_, err := remote.ListTools(t.Context(), t.Name(), vault.SecretString{})
				var h *mcpclient.HTTPError
				if !errors.As(err, &h) || h.StatusCode != 401 || len(h.WWWAuthenticate) == 0 {
					t.Fatalf("%s 缺少 401 授权挑战 %T", remote.Endpoint(), err)
				}
				meta, err := client.auth.DiscoverMetadataWithChallenge(t.Context(), remote.Endpoint(), h.WWWAuthenticate)
				if err != nil {
					t.Fatal(err)
				}
				if err := client.checkResourceMetadata(meta, remote.Endpoint()); err != nil {
					t.Fatal(err)
				}
				t.Log(meta.Resource)
			}
		})
	}
}

// 仅查询已登录账号，不申请新授权，不写入第二份账号凭据。
func TestLiveKlingReadOnly(t *testing.T) {
	client, region, account := existingKlingLogin(t)
	report, err := client.Check(t.Context(), account)
	if err != nil {
		t.Fatal(err)
	}
	checkLiveReport(t, client, region, account, report)
}

func existingKlingLogin(t *testing.T) (*Client, Region, string) {
	t.Helper()
	region := Region(os.Getenv("DIFFLO_KLING_REGION"))
	if region == "" {
		region = RegionCN
	}
	dir := os.Getenv("DIFFLO_KLING_DATA_DIR")
	account := os.Getenv("DIFFLO_KLING_ACCOUNT")
	if !filepath.IsAbs(dir) || account == "" {
		t.Fatal("需要 DIFFLO_KLING_DATA_DIR 绝对路径和 DIFFLO_KLING_ACCOUNT")
	}
	path := filepath.Join(dir, config.VaultFileName)
	if _, err := os.Stat(path); err != nil {
		t.Fatal(err)
	}
	key, err := config.ResolveVaultKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := vault.NewFileVault(path, key)
	clear(key)
	if err != nil {
		t.Fatal(err)
	}
	client, err := New(region, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	return client, region, account
}

func checkLiveReport(t *testing.T, client *Client, region Region, account string, report Report) {
	t.Helper()
	if report.Account != account || report.Region != region || slices.Contains(report.DuplicateLogins, account) {
		t.Fatal("账号或区域校验失败")
	}
	bundle, err := client.auth.LoadTokenBundle(account)
	if err != nil {
		t.Fatal(err)
	}
	subject := bundle.Subject.Expose()
	linked, err := client.duplicateLogins("", subject)
	if err != nil || subject == "" || !slices.Contains(linked, account) {
		t.Fatal("未能按实际用户编号识别已绑定账号")
	}
	raw, err := json.Marshal(report)
	if err != nil || strings.Contains(string(raw), subject) {
		t.Fatal("账号摘要序列化或脱敏失败")
	}
	if report.Resource != bundle.Resource || len(report.GenerationTools) == 0 {
		t.Fatal("授权资源错误或未发现账号可用工具")
	}
	t.Logf("已核对身份及积分，资源 %s，模型数 %d，草稿转成片 %t，文生音频 %t",
		report.Resource, report.ModelCount, slices.Contains(report.GenerationTools, "draft_to_final_video"),
		slices.Contains(report.GenerationTools, "text_to_audio"))
}

// 仅运行准备阶段，验证权限和真实参数。即使账号已开通，也绝不调用 Submit。
func TestLiveKlingAudioPrepare(t *testing.T) {
	client, region, account := existingKlingLogin(t)
	ctx := t.Context()
	report, err := client.Check(ctx, account)
	if err != nil {
		t.Fatal(err)
	}
	p, err := NewProvider(ctx, Config{
		Vault: client.store, JournalPath: ":memory:",
		Accounts: map[string]AccountConfig{account: {Region: region}},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { checkBinding(t, p.Close()) })
	spec := domain.JobSpec{
		Kind: domain.MediaAudio, IdempotencyKey: t.Name(), Model: "kling-audio-v1_0",
		Prompt: "窗外的雨声", Extra: map[string]string{"mode": "fast"},
	}
	prepared, err := p.Prepare(ctx, account, spec)
	supported := slices.Contains(report.GenerationTools, "text_to_audio") &&
		slices.Contains(report.AvailableModels["text_to_audio"].Models, spec.Model)
	if !report.CanGenerate || !supported {
		if err == nil || prepared.Params != nil {
			t.Fatal("账号未授权时生成了可提交的音频参数")
		}
		if report.CanGenerate && !errors.Is(err, adapter.ErrCandidateIneligible) {
			t.Fatal("未开通的账号应在提交前被拒绝", err)
		}
		t.Log("已在准备阶段拒绝音频，未调用生成工具")
		return
	}
	if err != nil || prepared.Params == nil {
		t.Fatal("无法按现有账号声明准备文生音频请求", err)
	}
	t.Log("音频参数已核验，未调用生成工具")
}

// 只读取官方声明，确认草稿规格与成片参数，没有可升级草稿也无需创建任务。
func TestLiveKlingDraftContract(t *testing.T) {
	c, _, account := existingKlingLogin(t)
	b, err := c.access(t.Context(), account)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := b.remote.CallTool(t.Context(), account, b.AccessToken, "who_am_i", nil)
	if err != nil {
		t.Fatal(err)
	}
	var id identity
	if err := json.Unmarshal(raw, &id); err != nil {
		t.Fatal(err)
	}
	if err := b.requireTool(t.Context(), account, finalTool, id.Models, nil, capabilityCacheKey{}); err != nil {
		t.Fatal(err)
	}
	if !id.Models.supportsFinal() {
		t.Fatal("草稿转成片的接口声明已变化")
	}
	_, err = id.Models.PlanTool("text_to_video", domain.JobSpec{
		Kind: domain.MediaVideo, Model: PreviewModel, Resolution: "480p", DurationSec: 5, Prompt: "日出",
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Log("已核对草稿视频参数和成片所需的 source_work 参数，未提交")
}
