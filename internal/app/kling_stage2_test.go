package app

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestKlingCatalogPersistenceMergeAndHotReload(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	cfgPath := filepath.Join(dir, "difflo.json")
	origCfgJSON := `{
		"data_dir": "` + filepath.ToSlash(dir) + `",
		"providers": {
			"kling": {
				"channel": "official_mcp",
				"extra_media_domains": ["partner-cdn.test"]
			}
		},
		"accounts": [
			{
				"id": "cfg-cn",
				"provider": "kling",
				"channel": "official_mcp",
				"region": "cn",
				"enabled": true,
				"max_concurrency": 1
			}
		]
	}`
	if err := os.WriteFile(cfgPath, []byte(origCfgJSON), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	rt, err := BuildFromConfig(t.Context(), cfg, BuildOptions{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if rt.KlingConsole == nil {
		t.Fatal("expected runtime KlingConsole service")
	}

	enabled := true
	added, err := rt.KlingConsole.UpsertAccount(t.Context(), KlingAccountInput{
		ID:      "dyn-global",
		Alias:   "Dynamic Global",
		Region:  "global",
		Enabled: &enabled,
		Buckets: []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
	})
	if err != nil {
		t.Fatalf("UpsertAccount failed: %v", err)
	}
	if added.Region != "global" || added.QueryOnly || added.Source != "console" {
		t.Fatalf("unexpected added account view: %+v", added)
	}

	encPath := filepath.Join(dir, klingCatalogFileName)
	if _, err := os.Stat(encPath); err != nil {
		t.Fatalf("expected encrypted catalog file %s: %v", encPath, err)
	}
	afterCfg, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(afterCfg) != origCfgJSON {
		t.Fatal("config.json must not be modified by dynamic catalog operations")
	}

	snap, err := rt.Ledger.Snapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	bucket := domain.BucketMonthlySub
	for _, st := range snap {
		if st.ID == "dyn-global" && len(st.Buckets) > 0 {
			bucket = st.Buckets[0].Kind
			break
		}
	}
	if _, err := rt.Ledger.AcquireSlot(t.Context(), "dyn-global", bucket, 1, time.Hour); err != nil {
		t.Fatal(err)
	}
	if err := rt.KlingConsole.DeleteAccount(t.Context(), "dyn-global"); !errors.Is(err, ErrKlingAccountBusy) {
		t.Fatalf("expected ErrKlingAccountBusy deleting active account, got %v", err)
	}
	if _, err := rt.KlingConsole.UpsertAccount(t.Context(), KlingAccountInput{
		ID:     "dyn-global",
		Region: "cn",
	}); !errors.Is(err, ErrKlingAccountBusy) {
		t.Fatalf("expected ErrKlingAccountBusy switching region of active account, got %v", err)
	}

	if _, err := rt.KlingConsole.SetAccountEnabled(t.Context(), "cfg-cn", false); err != nil {
		t.Fatal(err)
	}
	_ = rt.Close(t.Context())

	rt2, err := BuildFromConfig(t.Context(), cfg, BuildOptions{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer rt2.Close(t.Context())
	list, err := rt2.KlingConsole.ListAccounts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(list) != 2 {
		t.Fatalf("expected 2 merged accounts after reload, got %d: %+v", len(list), list)
	}
	byID := make(map[string]KlingConsoleAccount)
	for _, a := range list {
		byID[a.ID] = a
	}
	if byID["cfg-cn"].Enabled {
		t.Fatal("expected cfg-cn to remain disabled after restart")
	}
	if byID["dyn-global"].Region != "global" || byID["dyn-global"].Source != "console" {
		t.Fatalf("expected dyn-global to persist after restart: %+v", byID["dyn-global"])
	}

	if err := rt2.KlingConsole.DeleteAccount(t.Context(), "cfg-cn"); err != nil {
		t.Fatalf("expected delete cfg-cn to succeed: %v", err)
	}
	_ = rt2.Close(t.Context())

	rt3, err := BuildFromConfig(t.Context(), cfg, BuildOptions{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer rt3.Close(t.Context())
	list3, err := rt3.KlingConsole.ListAccounts(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(list3) != 1 || list3[0].ID != "dyn-global" {
		t.Fatalf("expected deleted config account to stay deleted, got %+v", list3)
	}
}

func TestKlingExtraMediaDomainsRedirectPolicy(t *testing.T) {
	t.Parallel()
	extras := []string{"partner-cdn" + ".test"}
	client := newKlingMediaClient(kling.RegionGlobal, nil, extras)
	smart := newKlingSmartMediaClient(nil, kling.NormalizeMediaDomains(extras), nil, nil, nil)

	for _, raw := range []string{
		"https" + ":" + "//" + "edge.partner-cdn" + ".test" + "/out/video.mp4",
		"http" + ":" + "//" + "edge.partner-cdn" + ".test" + "/out/video.mp4",
		"https" + ":" + "//" + "evilpartner-cdn" + ".test" + "/out/video.mp4",
	} {
		req, err := http.NewRequest(http.MethodGet, raw, nil)
		checkAccount(t, err)
		if client.CheckRedirect(req, nil) != http.ErrUseLastResponse {
			t.Fatalf("expected strict ErrUseLastResponse redirect refusal for %q", raw)
		}
		if smart.CheckRedirect(req, nil) != http.ErrUseLastResponse {
			t.Fatalf("expected smart media client ErrUseLastResponse redirect refusal for %q", raw)
		}
	}
}
