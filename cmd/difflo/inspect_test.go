package main

import (
	"crypto/rand"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

func checkInspect(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestInspectionCommandsLeavePreparingJobsAlone(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	dir := t.TempDir()
	ctx := t.Context()
	cfg := config.Config{DataDir: dir, Accounts: []config.AccountConfig{{
		ID: "studio", Provider: kling.ProviderName, Enabled: true, Region: "cn",
		Buckets: []config.BucketConfig{{Kind: domain.BucketMonthlySub, Remaining: 10003, KnownExact: true}},
	}}}
	data, err := json.Marshal(cfg)
	checkInspect(t, err)
	path := filepath.Join(dir, "difflo.json")
	checkInspect(t, os.WriteFile(path, data, 0o600))
	rt, err := app.BuildFromConfig(ctx, cfg, app.BuildOptions{})
	checkInspect(t, err)
	defer rt.Close(ctx)
	runInspections(t, rt, path)
}

func runInspections(t *testing.T, rt *app.Runtime, path string) {
	ctx := t.Context()
	res, err := rt.Ledger.AcquireSlot(ctx, "studio", domain.BucketMonthlySub, 1, time.Hour)
	checkInspect(t, err)
	jobs, err := engine.NewSQLiteJobStore(rt.DBPath)
	checkInspect(t, err)
	defer jobs.Close()
	now := time.Now().UTC()
	j := engine.Job{
		ID: rand.Text(), Provider: kling.ProviderName, AccountID: res.AccountID, ReservationID: res.ID,
		SubmitAttempted: true, Phase: domain.PhasePreparing, CreatedAt: now, UpdatedAt: now,
		BucketKind: res.BucketKind, Spec: domain.JobSpec{Kind: domain.MediaVideo, IdempotencyKey: rand.Text()},
	}
	checkInspect(t, jobs.Save(ctx, j))
	args := []string{"--db", rt.DBPath, "--config", path}
	if runQuota(ctx, append(args, "--sync=false"), io.Discard, io.Discard) != 0 ||
		runDoctor(ctx, args, io.Discard, io.Discard) != 0 {
		t.Fatal("服务运行时无法查账或诊断")
	}
	current, err := jobs.Get(ctx, j.ID)
	checkInspect(t, err)
	rows, err := rt.Ledger.Snapshot(ctx)
	checkInspect(t, err)
	if current.Phase != j.Phase || !current.UpdatedAt.Equal(now) || rows[0].ActiveSlots != 1 ||
		rows[0].Buckets[0].Remaining != 10002 {
		t.Fatal("查账或诊断改变了在途任务或冻结余额")
	}
	checkInspect(t, rt.Ledger.Commit(ctx, res.ID, 24))
}
