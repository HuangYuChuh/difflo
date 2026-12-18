//go:build klinglive

package e2e

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

// 仅凭已有幂等键查询可灵原任务。测试入口不提交生成，也不打印签名地址。
func TestLiveKlingReconcile(t *testing.T) {
	ctx := t.Context()
	dir := os.Getenv("DIFFLO_KLING_DATA_DIR")
	db := os.Getenv("DIFFLO_KLING_JOURNAL")
	if db == "" {
		db = filepath.Join(dir, config.LedgerDBFileName)
	}
	account := os.Getenv("DIFFLO_KLING_ACCOUNT")
	request := os.Getenv("DIFFLO_KLING_REQUEST_KEY")
	if !filepath.IsAbs(dir) || !filepath.IsAbs(db) || account == "" || request == "" {
		t.Fatal("请提供可灵凭据目录、账号及已完成任务的幂等键")
	}
	for _, path := range []string{db, filepath.Join(dir, config.VaultFileName)} {
		if _, err := os.Stat(path); err != nil {
			t.Fatal(err)
		}
	}
	key, err := config.ResolveVaultKey(dir)
	if err != nil {
		t.Fatal(err)
	}
	store, err := vault.NewFileVault(filepath.Join(dir, config.VaultFileName), key)
	clear(key)
	if err != nil {
		t.Fatal(err)
	}
	assets := staging.NewMemoryAssetStore()
	p, err := kling.NewProvider(ctx, kling.Config{
		Accounts: map[string]kling.AccountConfig{account: {Region: kling.RegionCN}},
		Vault:    store, Assets: assets, JournalPath: db,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	}()
	status, err := p.Reconcile(ctx, account, request)
	if err != nil {
		t.Fatal(err)
	}
	if status.Phase != domain.PhaseSucceeded || len(status.MediaURLs) == 0 {
		t.Fatalf("原任务尚无可用作品，状态为 %s", status.Phase)
	}
	saved, err := app.NewStagingPersister(assets, nil, nil)(ctx, status.MediaURLs)
	if err != nil || len(saved) != len(status.MediaURLs) {
		t.Fatal("作品未完整保存", err)
	}
	for _, path := range saved {
		asset, err := assets.Load(ctx, strings.TrimPrefix(path, "/v1/media/assets/"))
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(asset.Meta.MimeType, "image/") {
			if _, _, _, err := validateAnyImageBytes(asset.Data); err != nil {
				t.Fatal(err)
			}
		}
		t.Logf("已核验 %s，%d 字节", asset.Meta.MimeType, len(asset.Data))
	}
}
