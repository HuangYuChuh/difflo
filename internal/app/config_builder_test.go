package app

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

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
