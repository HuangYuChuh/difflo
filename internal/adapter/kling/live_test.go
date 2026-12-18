//go:build klinglive

package kling

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestLivePublicDiscovery(t *testing.T) {
	for _, region := range []Region{RegionCN, RegionGlobal} {
		t.Run(string(region), func(t *testing.T) {
			client, err := New(region, newTestStore(t), nil)
			if err != nil {
				t.Fatal(err)
			}
			meta, err := client.auth.DiscoverMetadata(t.Context(), client.mcp.Endpoint())
			if err != nil {
				t.Fatal(err)
			}
			if err := client.checkMetadata(meta); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// 只验证中国站已登录账号，不申请新授权，不写入第二份账号凭据。
func TestLiveKlingReadOnly(t *testing.T) {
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
	client, err := New(RegionCN, store, nil)
	if err != nil {
		t.Fatal(err)
	}
	report, err := client.Check(t.Context(), account)
	if err != nil {
		t.Fatal(err)
	}
	if report.Account != account || report.Region != RegionCN || slices.Contains(report.DuplicateLogins, account) {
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
	t.Logf("已通过身份、积分及重复账号检查，模型数 %d", report.ModelCount)
}
