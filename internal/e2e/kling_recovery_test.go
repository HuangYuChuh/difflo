package e2e

import (
	"context"
	"crypto/rand"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/config"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

// 真实提交日志在收到回执前关闭。恢复任务必须保留原请求并拒绝再次扣费。
func TestKlingRestartWithoutReceipt(t *testing.T) {
	t.Setenv(config.MasterKeyEnvVar, "")
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	dir := t.TempDir()
	db := filepath.Join(dir, config.LedgerDBFileName)
	account := t.Name()
	spec := domain.JobSpec{
		Kind: domain.MediaImage, Model: "kling-image-v4_0",
		IdempotencyKey: rand.Text(), Prompt: "日出时分的海边灯塔",
	}
	journal, err := kling.OpenSubmitJournal(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	s, err := journal.RecordInFlight(ctx, kling.RegionCN, account, spec.IdempotencyKey, "text_to_image", spec.Model)
	if err := errors.Join(err, journal.Close()); err != nil {
		t.Fatal(err)
	}
	jobs, err := engine.NewSQLiteJobStore(db)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	job := engine.Job{
		ID: rand.Text(), Spec: spec, AccountID: account, Provider: kling.ProviderName,
		SubmitAttempted: true, Phase: domain.PhasePreparing,
		BucketKind: domain.BucketMonthlySub, CreatedAt: now, UpdatedAt: now,
	}
	if err := errors.Join(jobs.Save(ctx, job), jobs.Close()); err != nil {
		t.Fatal(err)
	}
	cfg := config.Config{
		DataDir: dir, ListenAddr: "127.0.0.1:0",
		Accounts: []config.AccountConfig{{ID: account, Provider: kling.ProviderName, Enabled: true}},
	}
	rt, err := app.BuildFromConfig(ctx, cfg, app.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	registerRuntimeCleanup(t, rt)
	network := newTestNetwork(t, 10*time.Second)
	base := network.startRuntimeServer(ctx, t, rt)
	events, err := readJobSSEStream(ctx, network.client, base, job.ID, make(chan struct{}))
	if err != nil || len(events) == 0 {
		t.Fatal("没有收到恢复事件", err)
	}
	last := events[len(events)-1]
	if last.Phase != domain.PhaseFailed || last.Error == nil || last.Error.Code != "submit_uncertain" || last.Error.Retryable {
		t.Fatal("无回执的任务不应建议客户端重试", last)
	}
	replay := submitRESTImageJob(ctx, t, network.client, base, map[string]any{
		"kind": spec.Kind, "model": spec.Model, "prompt": spec.Prompt, "idempotency_key": spec.IdempotencyKey,
	})
	if replay.JobID != job.ID || replay.Error == nil || replay.Error.Retryable {
		t.Fatal("相同请求未返回原任务")
	}
	for _, accounting := range []*domain.CreditAccounting{last.Accounting, replay.Accounting} {
		if accounting == nil || accounting.Status != domain.CreditPendingReview || accounting.Amount != nil ||
			accounting.Reason != "submit_uncertain" {
			t.Fatal("缺失回执时，事件与重复请求应一致显示待核对")
		}
	}
	reopened, err := kling.OpenSubmitJournal(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	record, err := reopened.Lookup(ctx, kling.RegionCN, account, spec.IdempotencyKey)
	if err := errors.Join(err, reopened.Close()); err != nil || record.TaskTraceID != s.TaskTraceID() {
		t.Fatal("恢复期间提交记录被替换", err)
	}
}
