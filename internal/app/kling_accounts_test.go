package app

import (
	"crypto/rand"
	"net/http"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
	"github.com/HuangYuChuh/difflo/internal/router"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func checkAccount(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestKlingRedirectStaysInRegion(t *testing.T) {
	t.Parallel()
	cn := newKlingMediaClient(kling.RegionCN, nil, nil)
	global := newKlingMediaClient(kling.RegionGlobal, nil, nil)
	for _, host := range []string{
		"p4-fdl.klingai" + ".com",
		"cdn.kling" + ".ai",
		"cdn-global.example-cdn" + ".net",
		"kling.ai.evil" + ".example",
	} {
		req, err := http.NewRequest(http.MethodGet, "https"+":"+"//"+host+"/out/video.mp4", nil)
		checkAccount(t, err)
		if cn.CheckRedirect(req, nil) != http.ErrUseLastResponse || global.CheckRedirect(req, nil) != http.ErrUseLastResponse {
			t.Fatalf("Kling media client must strictly refuse all redirects for %s", host)
		}
	}
}

func klingAccount(id string) config.AccountConfig {
	return config.AccountConfig{
		ID: id, Provider: kling.ProviderName, Enabled: true, Region: "cn", MaxConcurrency: 1,
		Buckets: []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 9979, KnownExact: true}},
	}
}

func TestKlingAliasesKeepSingleOwnerAfterReorder(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	key, err := config.ResolveVaultKey(dir)
	checkAccount(t, err)
	v, err := vault.NewFileVault(filepath.Join(dir, config.VaultFileName), key)
	clear(key)
	checkAccount(t, err)
	auth := mcpclient.NewOAuthClient(mcpclient.OAuthConfig{
		Vault: v, KeyLayout: mcpclient.PrefixKeyLayout(kling.TokenPrefix+"cn/", kling.PendingPrefix+"cn/"),
	})
	identity := mcpclient.TokenBundle{Subject: vault.NewSecretString(rand.Text())}
	cfg := config.Config{DataDir: dir, Accounts: []config.AccountConfig{klingAccount("one"), klingAccount("two")}}
	for _, a := range cfg.Accounts {
		checkAccount(t, auth.SaveTokenBundle(a.ID, identity))
	}
	ctx := t.Context()
	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{})
	checkAccount(t, err)
	res, err := rt.Ledger.AcquireSlot(ctx, "one", domain.BucketMonthlySub, 1, time.Hour)
	checkAccount(t, err)
	checkAccount(t, rt.Ledger.Commit(ctx, res.ID, 24))
	checkAccount(t, rt.Close(ctx))
	slices.Reverse(cfg.Accounts)
	assertSingleKlingOwner(t, cfg)
}

func TestKlingRegionAndRemovedAccountsCannotSupplyRoutes(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	cfg := config.Config{DataDir: t.TempDir(), Accounts: []config.AccountConfig{klingAccount("one"), klingAccount("two")}}
	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{})
	checkAccount(t, err)
	checkAccount(t, rt.Close(ctx))
	cfg.Accounts = cfg.Accounts[:1]
	cfg.Accounts[0].Region = "global"
	b := &cfg.Accounts[0].Buckets[0]
	b.Remaining, b.KnownExact = 0, false
	next, err := BuildFromConfig(ctx, cfg, BuildOptions{})
	checkAccount(t, err)
	defer next.Close(ctx)
	rows, err := next.Ledger.Snapshot(ctx)
	checkAccount(t, err)
	if b := rows[0].Buckets[0]; b.Remaining != 0 || b.KnownExact || rows[0].Capabilities.QueryOnly || rows[1].Enabled {
		t.Fatalf("切区后状态异常: bucket=%+v queryOnly=%v removedEnabled=%v", b, rows[0].Capabilities.QueryOnly, rows[1].Enabled)
	}
	for _, kind := range []domain.MediaKind{domain.MediaVideo, domain.MediaImage, domain.MediaAudio} {
		for _, route := range router.Plan(time.Now(), domain.JobSpec{Kind: kind}, rows, nil) {
			if route.AccountID == "two" {
				t.Fatal("已移除的账号不得参与生成")
			}
		}
	}
}

func TestKlingDraftAndAudioRouting(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx := t.Context()
	cfg := config.Config{DataDir: t.TempDir(), Accounts: []config.AccountConfig{
		klingAccount("first"), klingAccount("second"), klingAccount("overseas"),
		{ID: "libtv", Provider: "libtv", Enabled: true},
	}}
	cfg.Accounts[2].Region = "global"
	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{})
	checkAccount(t, err)
	defer rt.Close(ctx)
	accounts, err := rt.Ledger.Snapshot(ctx)
	checkAccount(t, err)
	checkRoute := func(spec domain.JobSpec, want ...string) {
		t.Helper()
		var ids []string
		for _, route := range router.Plan(time.Now(), spec, accounts, nil) {
			ids = append(ids, route.AccountID)
		}
		slices.Sort(ids)
		if !slices.Equal(ids, want) {
			t.Fatalf("可选账号 %v，应为 %v", ids, want)
		}
	}
	spec := domain.JobSpec{Kind: domain.MediaVideo, Model: kling.PreviewModel, Resolution: "480p"}
	checkRoute(spec, "first", "overseas", "second")
	for _, a := range accounts {
		if a.Provider == "libtv" && router.MatchesTarget(spec, a) {
			t.Fatal("其他渠道不能接手可灵草稿")
		}
	}
	spec.Resolution = ""
	spec.Draft = &domain.DraftSource{AccountID: "second"}
	checkRoute(spec, "second")
	spec.Draft.AccountID = "overseas"
	checkRoute(spec, "overseas")
	checkRoute(domain.JobSpec{Kind: domain.MediaAudio, Model: "kling-audio-v1_0"}, "first", "overseas", "second")
}

func assertSingleKlingOwner(t *testing.T, cfg config.Config) {
	t.Helper()
	ctx := t.Context()
	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{})
	checkAccount(t, err)
	defer rt.Close(ctx)
	accounts, err := rt.Ledger.Snapshot(ctx)
	checkAccount(t, err)
	routes := router.Plan(time.Now(), domain.JobSpec{Kind: domain.MediaVideo}, accounts, nil)
	if len(routes) != 1 || routes[0].AccountID != "one" {
		t.Fatal("重新排列账号后启用了重复的可灵身份")
	}
	if accounts[0].Buckets[0].Remaining != 9955 {
		t.Fatal("同一身份重复计入额度")
	}
	if _, err := rt.Ledger.AcquireSlot(ctx, "two", domain.BucketMonthlySub, 1, time.Hour); err == nil {
		t.Fatal("重复别名不能绕过并发限制")
	}
}
