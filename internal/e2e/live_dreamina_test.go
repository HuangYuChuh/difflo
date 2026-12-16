package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
)

const liveDreaminaPrompt = "a minimal studio photograph of a ceramic teacup on a wooden table, soft daylight"

func TestLiveDreaminaSmoke(t *testing.T) {
	if strings.TrimSpace(os.Getenv("DIFFLO_LIVE_DREAMINA")) != "1" {
		t.Skip("set DIFFLO_LIVE_DREAMINA=1 to run live Dreamina generation smoke test")
	}
	t.Setenv(config.MasterKeyEnvVar, "")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	dreaminaBin := resolveHostDreaminaBinary(t)
	accountHome := resolveHostDreaminaHome(t)
	model := strings.TrimSpace(os.Getenv("DIFFLO_DREAMINA_MODEL"))
	if model == "" {
		model = "5.0"
	}

	workDir := t.TempDir()
	dataDir := filepath.Join(workDir, "difflo-live-data")
	const accountID = "dreamina-live-1"

	rawCfg := map[string]any{
		"data_dir":    dataDir,
		"listen_addr": "127.0.0.1:0",
		"providers": map[string]any{
			"dreamina": map[string]any{
				"binary": dreaminaBin,
				"accounts": []map[string]any{{
					"id":              accountID,
					"alias":           "Host Live Dreamina",
					"enabled":         true,
					"priority":        1,
					"max_concurrency": 1,
					"home_dir":        accountHome,
					"buckets": []map[string]any{{
						"kind":        "monthly_sub",
						"remaining":   0,
						"known_exact": false,
					}},
				}},
			},
		},
	}
	cfgBytes, err := json.MarshalIndent(rawCfg, "", "  ")
	if err != nil {
		t.Fatalf("marshal live config: %v", err)
	}
	cfgPath := filepath.Join(workDir, "difflo-live.json")
	if err := os.WriteFile(cfgPath, cfgBytes, 0o600); err != nil {
		t.Fatalf("write live config: %v", err)
	}

	loadedCfg, err := config.Load(cfgPath)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	rt, err := app.BuildFromConfig(ctx, loadedCfg, app.BuildOptions{Version: "0.2.0-live"})
	if err != nil {
		t.Fatalf("app.BuildFromConfig: %v", err)
	}
	registerRuntimeCleanup(t, rt)

	netHarness := newTestNetwork(t, 4*time.Minute)
	baseURL := netHarness.startRuntimeServer(ctx, t, rt)

	beforeReport, err := rt.Quota(ctx, true)
	if err != nil {
		t.Fatalf("initial rt.Quota(syncLive=true): %v", err)
	}
	assertSyncedQuotaResult(t, beforeReport, accountID)
	_, beforeBucket, ok := findAccountBucket(beforeReport.Accounts, accountID, domain.BucketMonthlySub)
	if !ok {
		t.Fatalf("live account %q missing monthly_sub bucket after initial sync: %+v", accountID, beforeReport.Accounts)
	}
	if beforeBucket.Remaining <= 0 {
		t.Fatalf("live account %q has insufficient initial credits: %.2f", accountID, beforeBucket.Remaining)
	}

	created := submitRESTImageJob(ctx, t, netHarness.client, baseURL, map[string]any{
		"idempotency_key": fmt.Sprintf("live-dreamina-%d", time.Now().UnixNano()),
		"kind":            "image",
		"model":           model,
		"prompt":          liveDreaminaPrompt,
		"aspect_ratio":    "1:1",
		"resolution":      "2k",
	})

	finalJob := pollJobUntilSucceeded(ctx, t, netHarness.client, baseURL, created.JobID, 2*time.Second)
	if len(finalJob.MediaURLs) == 0 {
		t.Fatalf("live job %s succeeded without media_urls: %+v", finalJob.JobID, finalJob)
	}

	outDir := strings.TrimSpace(os.Getenv("DIFFLO_LIVE_OUTPUT_DIR"))
	if outDir == "" {
		outDir = filepath.Join(workDir, "live-output")
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		t.Fatalf("create live output dir: %v", err)
	}

	savedPaths := make([]string, 0, len(finalJob.MediaURLs))
	var firstFormat string
	var firstW, firstH, firstBytes int
	for idx, mediaURL := range finalJob.MediaURLs {
		imgBytes := downloadBytes(ctx, t, netHarness.client, mediaURL)
		imgFormat, width, height, vErr := validateAnyImageBytes(imgBytes)
		if vErr != nil {
			t.Fatalf("downloaded live media[%d] %q is not a valid image: %v", idx, mediaURL, vErr)
		}
		imgPath := filepath.Join(outDir, fmt.Sprintf("%s_%d.%s", finalJob.JobID, idx, imgFormat))
		if wErr := os.WriteFile(imgPath, imgBytes, 0o600); wErr != nil {
			t.Fatalf("persist downloaded live image[%d]: %v", idx, wErr)
		}
		savedPaths = append(savedPaths, imgPath)
		if idx == 0 {
			firstFormat, firstW, firstH, firstBytes = imgFormat, width, height, len(imgBytes)
		}
	}

	shadowSnaps, err := rt.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("snapshot ledger before resync: %v", err)
	}
	shadowAcc, shadowBucket, ok := findAccountBucket(shadowSnaps, accountID, domain.BucketMonthlySub)
	if !ok || shadowAcc.ActiveSlots != 0 {
		t.Fatalf("unexpected shadow ledger state after live job: %+v", shadowSnaps)
	}

	afterReport, err := rt.Quota(ctx, true)
	if err != nil {
		t.Fatalf("post-job rt.Quota(syncLive=true): %v", err)
	}
	assertSyncedQuotaResult(t, afterReport, accountID)
	_, afterBucket, ok := findAccountBucket(afterReport.Accounts, accountID, domain.BucketMonthlySub)
	if !ok {
		t.Fatalf("live account %q missing monthly_sub bucket after resync: %+v", accountID, afterReport.Accounts)
	}

	delta := beforeBucket.Remaining - afterBucket.Remaining
	t.Logf("live Dreamina smoke passed: job_id=%s credit_before=%.2f shadow_after=%.2f credit_after=%.2f credit_delta=%.2f format=%s size=%dx%d bytes=%d image_paths=%v media_urls=%v",
		finalJob.JobID, beforeBucket.Remaining, shadowBucket.Remaining, afterBucket.Remaining, delta, firstFormat, firstW, firstH, firstBytes, savedPaths, finalJob.MediaURLs)
}

func assertSyncedQuotaResult(t *testing.T, report app.QuotaReport, accountID string) {
	t.Helper()
	for _, r := range report.SyncResults {
		if r.AccountID == accountID {
			if r.Status != "synced" {
				t.Fatalf("live quota sync for %q returned status=%q error=%q", accountID, r.Status, r.Error)
			}
			return
		}
	}
	t.Fatalf("missing quota sync result for %q in %+v", accountID, report.SyncResults)
}

func resolveHostDreaminaBinary(t *testing.T) string {
	t.Helper()
	if override := strings.TrimSpace(os.Getenv("DIFFLO_DREAMINA_BIN")); override != "" {
		return override
	}
	exeName := "dreamina"
	if runtime.GOOS == "windows" {
		exeName = "dreamina.exe"
	}
	if p, err := exec.LookPath(exeName); err == nil {
		return p
	}
	var candidates []string
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		candidates = append(candidates,
			filepath.Join(home, ".local", "bin", exeName),
			filepath.Join(home, "bin", exeName),
			filepath.Join(home, "go", "bin", exeName),
		)
	}
	if runtime.GOOS != "windows" {
		candidates = append(candidates, "/opt/homebrew/bin/dreamina", "/usr/local/bin/dreamina")
	}
	for _, c := range candidates {
		if info, err := os.Stat(c); err == nil && !info.IsDir() {
			return c
		}
	}
	t.Fatalf("host %s binary not found in PATH or common locations (set DIFFLO_DREAMINA_BIN)", exeName)
	return ""
}

func resolveHostDreaminaHome(t *testing.T) string {
	t.Helper()
	if override := strings.TrimSpace(os.Getenv("DIFFLO_DREAMINA_HOME")); override != "" {
		return override
	}
	home, err := os.UserHomeDir()
	if err != nil || strings.TrimSpace(home) == "" {
		t.Fatalf("resolve host user home directory for dreamina credentials: %v", err)
	}
	return home
}
