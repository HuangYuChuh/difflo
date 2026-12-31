package app

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/adapter/libtv"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func TestBuildFromConfigDefaultsLibTVEndpointToOfficialRemoteMCP(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	cfg := config.Config{
		DataDir:    filepath.Join(t.TempDir(), "difflo-data"),
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"libtv": {
				Accounts: []config.AccountConfig{
					{
						ID:             "libtv-main",
						Enabled:        true,
						MaxConcurrency: 1,
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() {
		if err := rt.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	adp, ok := rt.adaptersByName["libtv"].(*libtv.Adapter)
	if !ok {
		t.Fatalf("expected *libtv.Adapter registered, got %T", rt.adaptersByName["libtv"])
	}
	if adp.MCPEndpoint() != libtv.DefaultMCPEndpointURL() {
		t.Fatalf("MCPEndpoint() = %q, want %q", adp.MCPEndpoint(), libtv.DefaultMCPEndpointURL())
	}
}

func TestBuildFromConfigRegistersAllThreeOfficialAdaptersAndQuota(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "difflo-data")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-main",
						Enabled:        true,
						Priority:       1,
						MaxConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
						},
					},
				},
			},
			"libtv": {
				Endpoint: "https://mcp.libtv.example/mcp",
				Accounts: []config.AccountConfig{
					{
						ID:             "libtv-main",
						Enabled:        true,
						Priority:       2,
						MaxConcurrency: 2,
						DailySoftLimit: 50,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, DailySoftLimit: 50},
						},
					},
				},
			},
			"payg": {
				Endpoint: "https://api.openai.example",
				Accounts: []config.AccountConfig{
					{
						ID:             "payg-fallback",
						Enabled:        true,
						Priority:       10,
						MaxConcurrency: 5,
						VaultKey:       "payg/default",
						CostPerImage:   0.04,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketPaygCash, Remaining: 25, KnownExact: true},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() {
		if err := rt.Close(ctx); err != nil {
			t.Fatalf("Close: %v", err)
		}
	}()

	for _, want := range []string{"dreamina", "libtv", "payg"} {
		if !slices.Contains(rt.Adapters, want) {
			t.Fatalf("expected adapter %q registered, got %v", want, rt.Adapters)
		}
	}

	doc, err := rt.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if !doc.Ready || doc.AccountCount != 3 || doc.AdapterCount != 3 || doc.LedgerBackend != LedgerBackendSQLite {
		t.Fatalf("unexpected doctor report: %+v", doc)
	}

	quota, err := rt.Quota(ctx, false)
	if err != nil {
		t.Fatalf("Quota: %v", err)
	}
	if len(quota.Accounts) != 3 {
		t.Fatalf("expected 3 accounts in quota report, got %d", len(quota.Accounts))
	}
}

func TestBuildFromConfigPreservesPersistedHealthAndBalancesAcrossRestart(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-data")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-main",
						Alias:          "Initial Alias",
						Enabled:        true,
						Priority:       10,
						MaxConcurrency: 2,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true, DailySoftLimit: 20},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rt1, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("first BuildFromConfig: %v", err)
	}

	recorder, ok := rt1.Ledger.(ledger.HealthRecorder)
	if !ok {
		_ = rt1.Close(ctx)
		t.Fatalf("expected SQLite ledger to implement ledger.HealthRecorder")
	}
	if err := recorder.RecordOutcome(ctx, "dreamina-main", true, 55*time.Second); err != nil {
		_ = rt1.Close(ctx)
		t.Fatalf("RecordOutcome(success): %v", err)
	}
	res, err := rt1.Ledger.AcquireSlot(ctx, "dreamina-main", domain.BucketMonthlySub, 4, time.Minute)
	if err != nil {
		_ = rt1.Close(ctx)
		t.Fatalf("AcquireSlot: %v", err)
	}
	if err := rt1.Ledger.Commit(ctx, res.ID, 4); err != nil {
		_ = rt1.Close(ctx)
		t.Fatalf("Commit: %v", err)
	}
	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	// 修改静态配置字段，同时配置文件仍保留初始种子余额 100。
	cfg.Providers["dreamina"].Accounts[0].Alias = "Updated Alias"
	cfg.Providers["dreamina"].Accounts[0].Priority = 5
	cfg.Providers["dreamina"].Accounts[0].Buckets[0].DailySoftLimit = 35

	rt2, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("second BuildFromConfig: %v", err)
	}
	defer func() {
		if err := rt2.Close(ctx); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	}()

	quota, err := rt2.Quota(ctx, false)
	if err != nil {
		t.Fatalf("Quota after restart: %v", err)
	}
	if len(quota.Accounts) != 1 {
		t.Fatalf("expected 1 account, got %d", len(quota.Accounts))
	}
	acc := quota.Accounts[0]
	if acc.Alias != "Updated Alias" || acc.Priority != 5 {
		t.Fatalf("expected updated static fields, got alias=%q priority=%d", acc.Alias, acc.Priority)
	}
	if acc.Health.SuccessRate != 1.0 || acc.Health.EWMALatency != 55*time.Second {
		t.Fatalf("expected preserved health (1.0, 55s), got %+v", acc.Health)
	}
	if len(acc.Buckets) != 1 || acc.Buckets[0].Remaining != 96 || acc.Buckets[0].DailySoftLimit != 35 {
		t.Fatalf("expected preserved remaining=96 and updated soft limit=35, got %+v", acc.Buckets)
	}

	// 重启后继续记录一次失败，验证 health_samples 未丢失（1.0*0.8 + 0*0.2 = 0.8）且延迟不被失败毒化。
	recorder2 := rt2.Ledger.(ledger.HealthRecorder)
	if err := recorder2.RecordOutcome(ctx, "dreamina-main", false, 2*time.Second); err != nil {
		t.Fatalf("RecordOutcome(failure): %v", err)
	}
	quota2, err := rt2.Quota(ctx, false)
	if err != nil {
		t.Fatalf("Quota after failure: %v", err)
	}
	gotHealth := quota2.Accounts[0].Health
	if math.Abs(gotHealth.SuccessRate-0.8) > 1e-9 || gotHealth.EWMALatency != 55*time.Second {
		t.Fatalf("expected EWMA convergence to (0.8, 55s), got %+v", gotHealth)
	}
}

func TestBuildFromConfigPreservesCooldownAndProbeAcrossRestart(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-data")

	cfg := config.Config{
		DataDir:    dataDir,
		ListenAddr: "127.0.0.1:0",
		Providers: map[string]config.ProviderConfig{
			"dreamina": {
				Accounts: []config.AccountConfig{
					{
						ID:             "dreamina-cool",
						Enabled:        true,
						MaxConcurrency: 1,
						Buckets: []config.BucketConfig{
							{Kind: domain.BucketMonthlySub, Remaining: 50, KnownExact: true},
						},
					},
				},
			},
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rt1, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("first BuildFromConfig: %v", err)
	}
	if err := rt1.Ledger.MarkCooldown(ctx, "dreamina-cool", 5*time.Minute, "upstream_429"); err != nil {
		_ = rt1.Close(ctx)
		t.Fatalf("MarkCooldown: %v", err)
	}
	if err := rt1.Close(ctx); err != nil {
		t.Fatalf("first Close: %v", err)
	}

	rt2, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("second BuildFromConfig: %v", err)
	}
	defer func() {
		if err := rt2.Close(ctx); err != nil {
			t.Fatalf("second Close: %v", err)
		}
	}()

	quota, err := rt2.Quota(ctx, false)
	if err != nil {
		t.Fatalf("Quota: %v", err)
	}
	h := quota.Accounts[0].Health
	if h.CooldownUntil == nil || !h.CooldownUntil.After(time.Now()) || !h.RequiresProbe {
		t.Fatalf("expected preserved cooldown and requires_probe=true, got %+v", h)
	}
}

func TestBuildFromConfigForwardsAssetPrunePolicy(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dataDir := filepath.Join(t.TempDir(), "difflo-data")

	cfg := config.Config{
		DataDir:             dataDir,
		ListenAddr:          "127.0.0.1:0",
		AssetRetentionHours: 24,
		AssetMaxTotalMB:     512,
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rt, err := BuildFromConfig(ctx, cfg, BuildOptions{Version: "0.2.0-test"})
	if err != nil {
		t.Fatalf("BuildFromConfig: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	bgCfg := rt.DefaultBackgroundConfig()
	if bgCfg.AssetPruneInterval != DefaultAssetPruneInterval {
		t.Fatalf("expected AssetPruneInterval=%v, got %v", DefaultAssetPruneInterval, bgCfg.AssetPruneInterval)
	}
	if bgCfg.AssetPrunePolicy.MaxAge != 24*time.Hour {
		t.Fatalf("expected MaxAge=24h, got %v", bgCfg.AssetPrunePolicy.MaxAge)
	}
	if bgCfg.AssetPrunePolicy.MaxTotalBytes != 512<<20 {
		t.Fatalf("expected MaxTotalBytes=%d, got %d", int64(512<<20), bgCfg.AssetPrunePolicy.MaxTotalBytes)
	}
}

func TestBuildFromConfigAPITokenAndNonLoopbackGuard(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	t.Setenv(config.APITokenEnvVar, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	rtNoToken, err := BuildFromConfig(ctx, config.Config{ListenAddr: "0.0.0.0:3426"}, BuildOptions{Version: "0.1.0"})
	if err != nil {
		t.Fatalf("BuildFromConfig without token: %v", err)
	}
	defer func() { _ = rtNoToken.Close(ctx) }()

	if rtNoToken.HasAPIToken() {
		t.Fatal("expected HasAPIToken() == false")
	}
	if err := rtNoToken.ValidateServeAddr("0.0.0.0:3426"); !errors.Is(err, ErrNonLoopbackRequiresAPIToken) {
		t.Fatalf("expected ErrNonLoopbackRequiresAPIToken, got %v", err)
	}
	if err := rtNoToken.ValidateServeAddr("127.0.0.1:3426"); err != nil {
		t.Fatalf("expected loopback addr allowed without token, got %v", err)
	}

	const secret = "app_config_api_token_secret_112233"
	rtWithToken, err := BuildFromConfig(ctx, config.Config{
		ListenAddr: "0.0.0.0:3426",
		APIToken:   secret,
	}, BuildOptions{Version: "0.1.0"})
	if err != nil {
		t.Fatalf("BuildFromConfig with token: %v", err)
	}
	defer func() { _ = rtWithToken.Close(ctx) }()

	if !rtWithToken.HasAPIToken() {
		t.Fatal("expected HasAPIToken() == true")
	}
	if err := rtWithToken.ValidateServeAddr("0.0.0.0:3426"); err != nil {
		t.Fatalf("expected non-loopback addr allowed when api_token is set, got %v", err)
	}
	doc, err := rtWithToken.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	rawDoc, _ := json.Marshal(doc)
	if strings.Contains(string(rawDoc), secret) {
		t.Fatal("DoctorReport JSON leaked api_token")
	}
}

func TestBuildFromConfigWiresFlowSessionsAndRotateInterval(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	t.Run("configured_interval_and_background_rotation", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{Name: "__Secure-OSID", Value: "cfg_rotated_osid_9999", Path: "/", Secure: true, MaxAge: 3600})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<html><script>window.WIZ_global_data = {"cfb2h":"boq_labs-ai-sandbox-frontend_20260401","oPEP7c":"flow-cfg@example.com"};</script></html>`))
		}))
		defer srv.Close()

		cfg := config.Config{
			DataDir:    filepath.Join(t.TempDir(), "flow-data"),
			ListenAddr: "127.0.0.1:0",
			Providers: map[string]config.ProviderConfig{
				"flow": {
					Endpoint:             srv.URL,
					CookieRotateInterval: "15m",
					Accounts: []config.AccountConfig{
						{ID: "flow-1", Enabled: true},
					},
				},
			},
		}

		rt, err := BuildFromConfig(ctx, cfg, BuildOptions{
			Version:        "0.2.0-test",
			FlowHTTPClient: srv.Client(),
		})
		if err != nil {
			t.Fatalf("BuildFromConfig: %v", err)
		}
		defer func() { _ = rt.Close(ctx) }()

		if rt.FlowSessions == nil {
			t.Fatal("expected rt.FlowSessions to be wired")
		}
		if got := rt.DefaultBackgroundConfig().FlowCookieRotateInterval; got != 15*time.Minute {
			t.Fatalf("expected FlowCookieRotateInterval=15m, got %v", got)
		}

		if _, _, err := flow.SaveSession(rt.Vault, flow.SessionRecord{
			Email:     "flow-cfg@example.com",
			AccountID: "flow-1",
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "cfg_old_osid_1111", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
				{Name: "SID", Value: "cfg_sid_1111", Domain: ".google.com", Path: "/", Secure: true},
			},
		}, time.Now().UTC()); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		res := rt.FlowSessions.RotateDue(ctx)
		if len(res) != 1 || res[0].Err != nil || !res[0].Updated {
			t.Fatalf("expected successful rotation via BuildFromConfig FlowSessions, got %+v", res)
		}
	})

	t.Run("zero_interval_disables_rotation_and_disabled_provider_skips_manager", func(t *testing.T) {
		rtZero, err := BuildFromConfig(ctx, config.Config{
			DataDir:    filepath.Join(t.TempDir(), "flow-zero"),
			ListenAddr: "127.0.0.1:0",
			Providers: map[string]config.ProviderConfig{
				"flow": {
					CookieRotateInterval: "0s",
				},
			},
		}, BuildOptions{Version: "0.2.0-test"})
		if err != nil {
			t.Fatalf("BuildFromConfig zero interval: %v", err)
		}
		defer func() { _ = rtZero.Close(ctx) }()
		if rtZero.FlowSessions == nil {
			t.Fatal("expected FlowSessions wired even when background rotation interval is 0")
		}
		if got := rtZero.DefaultBackgroundConfig().FlowCookieRotateInterval; got != 0 {
			t.Fatalf("expected FlowCookieRotateInterval=0, got %v", got)
		}

		disabled := false
		rtDisabled, err := BuildFromConfig(ctx, config.Config{
			DataDir:    filepath.Join(t.TempDir(), "flow-disabled"),
			ListenAddr: "127.0.0.1:0",
			Providers: map[string]config.ProviderConfig{
				"flow": {
					Enabled: &disabled,
				},
			},
		}, BuildOptions{Version: "0.2.0-test"})
		if err != nil {
			t.Fatalf("BuildFromConfig disabled flow: %v", err)
		}
		defer func() { _ = rtDisabled.Close(ctx) }()
		if rtDisabled.FlowSessions != nil {
			t.Fatal("expected FlowSessions nil when flow provider is disabled")
		}
	})

	t.Run("standalone_vault_sessions_wire_flow_manager", func(t *testing.T) {
		dataDir := filepath.Join(t.TempDir(), "flow-vault-only")
		key, err := config.ResolveVaultKey(dataDir)
		if err != nil {
			t.Fatalf("ResolveVaultKey: %v", err)
		}
		fv, err := vault.NewFileVault(filepath.Join(dataDir, config.VaultFileName), key)
		clear(key)
		if err != nil {
			t.Fatalf("NewFileVault: %v", err)
		}
		if _, _, err := flow.SaveSession(fv, flow.SessionRecord{
			Email: "vault-only@example.com",
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "vo_osid_1111", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
				{Name: "SID", Value: "vo_sid_1111", Domain: ".google.com", Path: "/", Secure: true},
			},
		}, time.Now().UTC()); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		rt, err := BuildFromConfig(ctx, config.Config{
			DataDir:    dataDir,
			ListenAddr: "127.0.0.1:0",
		}, BuildOptions{Version: "0.2.0-test"})
		if err != nil {
			t.Fatalf("BuildFromConfig vault-only: %v", err)
		}
		defer func() { _ = rt.Close(ctx) }()

		if rt.FlowSessions == nil {
			t.Fatal("expected FlowSessions wired when vault.enc already contains flow/session/* entries")
		}
		if got := rt.DefaultBackgroundConfig().FlowCookieRotateInterval; got != DefaultFlowCookieRotateInterval {
			t.Fatalf("expected default FlowCookieRotateInterval=%v, got %v", DefaultFlowCookieRotateInterval, got)
		}
	})
}
