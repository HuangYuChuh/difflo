package engine

import (
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

func checkRecovery(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type recoveryCase struct {
	path  string
	l     *ledger.SQLiteLedger
	store *SQLiteJobStore
	p     *kling.Provider
	job   Job
	res   ledger.Reservation
}

func journalCase(t *testing.T) recoveryCase {
	t.Helper()
	paid := 24.0
	return journalCaseWithCost(t, &paid)
}

func journalCaseWithCost(t *testing.T, cost *float64) recoveryCase {
	t.Helper()
	return journalCaseWithState(t, kling.JournalSubmitted, cost)
}

func journalCaseWithState(t *testing.T, state kling.JournalState, cost *float64) recoveryCase {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kling.db")
	ctx := t.Context()
	l, err := ledger.NewSQLiteLedger(path, ledger.WithPendingChargeReview(kling.ProviderName))
	checkRecovery(t, err)
	t.Cleanup(func() { checkRecovery(t, l.Close()) })
	const account = "studio"
	checkRecovery(t, l.UpsertAccount(ctx, domain.AccountState{
		ID: account, Provider: kling.ProviderName, Enabled: true, MaxConcurrency: 1,
		Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 10003, KnownExact: true}},
	}))
	res, err := l.AcquireSlot(ctx, account, domain.BucketMonthlySub, 1, time.Hour)
	checkRecovery(t, err)
	now := time.Now().UTC()
	job := Job{
		ID: rand.Text(), AccountID: account, Provider: kling.ProviderName, ReservationID: res.ID,
		BucketKind: res.BucketKind, CreatedAt: now, UpdatedAt: now, SubmitAttempted: true,
		Phase: domain.PhasePreparing, Spec: domain.JobSpec{
			IdempotencyKey: rand.Text(), Kind: domain.MediaVideo, Model: "kling-video-v3_0_turbo", Prompt: "海边日出",
		},
	}
	journal, err := kling.OpenSubmitJournal(ctx, path)
	checkRecovery(t, err)
	s, err := journal.RecordInFlight(ctx, kling.RegionCN, job.AccountID, job.Spec.IdempotencyKey, "image_to_video", job.Spec.Model)
	checkRecovery(t, err)
	switch state {
	case kling.JournalSubmitted:
		checkRecovery(t, s.MarkSubmitted(ctx, s.TaskTraceID().String(), cost))
	case kling.JournalUncertainLocked:
		checkRecovery(t, s.MarkUncertain(ctx))
	default:
		t.Fatal("未知的测试提交状态")
	}
	checkRecovery(t, journal.Close())
	store, err := NewSQLiteJobStore(path)
	checkRecovery(t, err)
	t.Cleanup(func() { checkRecovery(t, store.Close()) })
	checkRecovery(t, store.Save(ctx, job))
	key := make([]byte, vault.AES256KeySize)
	_, err = rand.Read(key)
	checkRecovery(t, err)
	v, err := vault.NewMemoryVault(key)
	clear(key)
	checkRecovery(t, err)
	p, err := kling.NewProvider(ctx, kling.Config{
		Accounts: map[string]kling.AccountConfig{job.AccountID: {Region: kling.RegionCN}}, Vault: v, JournalPath: path,
	})
	checkRecovery(t, err)
	t.Cleanup(func() { checkRecovery(t, p.Close()) })
	return recoveryCase{path, l, store, p, job, res}
}

func (c recoveryCase) engine() *Engine {
	return New(c.l, map[string]adapter.ProviderAdapter{kling.ProviderName: c.p}, Config{Store: c.store})
}

func (c recoveryCase) pending(t *testing.T, e *Engine) Job {
	t.Helper()
	checkRecovery(t, e.Recover(t.Context()))
	e.wg.Wait()
	list, err := c.store.ListNonTerminal(t.Context())
	checkRecovery(t, err)
	if len(list) != 1 {
		t.Fatalf("需要恢复一个任务，实际 %d", len(list))
	}
	j := list[0]
	if j.Phase != domain.PhaseReconciling || j.ErrorCode != "identity_pending" || j.Receipt == nil ||
		!j.Receipt.CreditCostKnown || j.Receipt.CreditCost != 24 || len(j.Attempts) != 1 || j.ID != c.job.ID {
		t.Fatalf("未保存原任务回执，阶段 %s，错误 %s", j.Phase, j.ErrorCode)
	}
	return j
}

func TestKlingPollSchedule(t *testing.T) {
	c := journalCase(t)
	e := c.engine()
	defer e.Close(t.Context())
	for kind, minimum := range map[domain.MediaKind]time.Duration{
		domain.MediaVideo: 15 * time.Second,
		domain.MediaAudio: 5 * time.Second,
		domain.MediaImage: 5 * time.Second,
	} {
		if got := e.pollIntervalFor(c.p, kind); got != minimum {
			t.Fatalf("%s 查询间隔 %v，应为 %v", kind, got, minimum)
		}
	}
	e.cfg.PollInterval = time.Minute
	if got := e.pollIntervalFor(c.p, domain.MediaAudio); got != time.Minute {
		t.Fatal("用户配置更长间隔时不得提高查询频率")
	}
}

func TestCancelKlingRecoveryBeforeFirstQuery(t *testing.T) {
	c := journalCase(t)
	e := c.engine()
	defer e.Close(t.Context())
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	checkRecovery(t, e.Recover(ctx))
	checkRecovery(t, e.Cancel(ctx, c.job.ID))
	j, err := e.Get(c.job.ID)
	checkRecovery(t, err)
	if j.Phase != domain.PhaseCanceled || j.Receipt == nil || j.Receipt.CreditCost != 24 || !j.Receipt.CreditCostKnown {
		t.Fatal("等待首次查询时取消应立即终止并保留原回执和费用")
	}
}

func TestReceiptWithoutLoginWaitsForAuthorization(t *testing.T) {
	ctx := t.Context()
	c := journalCase(t)
	r, err := c.p.RestoreReceipt(ctx, c.job.AccountID, c.job.Spec.IdempotencyKey, nil)
	checkRecovery(t, err)
	key := make([]byte, vault.AES256KeySize)
	_, err = rand.Read(key)
	checkRecovery(t, err)
	v, err := vault.NewMemoryVault(key)
	clear(key)
	checkRecovery(t, err)
	r.BindingID = v.BindingID(kling.TokenPrefix+"cn/", vault.NewSecretString(rand.Text()))
	c.job.Receipt = &r
	c.job.Spec.IdempotencyKey = ""
	checkRecovery(t, c.store.Save(ctx, c.job))
	e := c.engine()
	checkRecovery(t, e.Recover(ctx))
	e.wg.Wait()
	j, err := e.Get(c.job.ID)
	checkRecovery(t, err)
	if j.Phase != domain.PhaseReconciling || j.ErrorCode != "authorization_pending" {
		t.Fatalf("原账号尚未登录，任务应待授权，实际为 %s %s", j.Phase, j.ErrorCode)
	}
	checkRecovery(t, e.Cancel(ctx, c.job.ID))
	checkRecovery(t, e.Close(ctx))
}

func TestMissingJournalProviderKeepsOriginalRequest(t *testing.T) {
	c := journalCase(t)
	ctx := t.Context()
	e := New(c.l, nil, Config{Store: c.store, JournalProviders: map[string]bool{kling.ProviderName: true}})
	checkRecovery(t, e.Recover(ctx))
	e.wg.Wait()
	pending, err := c.store.ListNonTerminal(ctx)
	checkRecovery(t, err)
	if len(pending) != 1 || pending[0].ErrorCode != "adapter_pending" {
		t.Fatal("暂时移除渠道配置不应终止含提交日志的任务")
	}
	checkRecovery(t, e.Close(ctx))
	reopened := c.engine()
	c.pending(t, reopened)
	checkRecovery(t, reopened.Close(ctx))
}

func TestCancelBeforeRecoverRecordsJournalDebit(t *testing.T) {
	c := journalCase(t)
	e := c.engine()
	ctx := t.Context()
	checkRecovery(t, e.Cancel(ctx, c.job.ID))
	checkRecovery(t, e.Close(ctx))
	job, err := c.store.Get(ctx, c.job.ID)
	checkRecovery(t, err)
	rows, err := c.l.Snapshot(ctx)
	checkRecovery(t, err)
	if job.Phase != domain.PhaseCanceled || job.Receipt == nil || job.CreditCost != 24 ||
		rows[0].ActiveSlots != 0 || rows[0].Buckets[0].Remaining != 9979 {
		t.Fatal("未加载的任务取消后仍须保留原始扣款")
	}
}

func saveLocalWork(ctx context.Context, _ domain.MediaKind, paths []string) ([]string, error) {
	store := staging.NewMemoryAssetStore()
	var ids []string
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, err
		}
		meta, err := store.Save(ctx, filepath.Base(path), "", data)
		if err != nil {
			return nil, err
		}
		ids = append(ids, meta.AssetID)
	}
	return ids, nil
}

func TestSettledMediaRemainsRecoverable(t *testing.T) {
	c := journalCase(t)
	ctx := t.Context()
	e := c.engine()
	e.cfg.MediaPersister = saveLocalWork
	job := c.job
	r, err := c.p.RestoreReceipt(ctx, job.AccountID, job.Spec.IdempotencyKey, nil)
	checkRecovery(t, err)
	job.Receipt = &r
	entry := newJobEntry(job, time.Now(), 2, nil)
	absent := filepath.Join(t.TempDir(), "output.mp4")
	status := adapter.UpstreamStatus{
		Phase: domain.PhaseSucceeded, Progress: 100, MediaURLs: []string{absent}, CreditCostKnown: true, CreditCost: 24,
	}
	for range 2 {
		s := newRecoveredReservationSettler(c.l, c.res, time.Second)
		s.markSubmitted(r.CreditCost, r.CreditCostKnown)
		e.settleIfTerminal(entry, -1, job.CreatedAt, status, s)
	}
	pending, err := c.store.Get(ctx, job.ID)
	checkRecovery(t, err)
	if pending.ErrorCode != "media_pending" || pending.Phase != domain.PhaseReconciling || len(pending.MediaURLs) != 0 {
		t.Fatal("下载失败后应仅保留原回执")
	}
	c.pending(t, e)
	checkRecovery(t, e.Close(ctx))
	accounts, err := c.l.Snapshot(ctx)
	checkRecovery(t, err)
	if b := accounts[0].Buckets[0]; b.Remaining != 9979 || b.DailyUsed != 1 || accounts[0].ActiveSlots != 0 {
		t.Fatal("取回作品时重复结算")
	}
}

func TestUnknownCostSettlesAgainstSyncedBalance(t *testing.T) {
	c := journalCase(t)
	ctx := t.Context()
	s := newReservationSettler(c.l, c.res, time.Second)
	s.markSubmitted(0, false)
	rows, epochs, err := c.l.QuotaSnapshot(ctx)
	checkRecovery(t, err)
	if rows[0].Buckets[0].KnownExact {
		t.Fatal("费用待确认不能标为精确余额")
	}
	rows[0].Buckets[0].Remaining = 9979
	rows[0].Buckets[0].KnownExact = true
	applied, err := c.l.UpsertAccountIfEpoch(ctx, rows[0], epochs[rows[0].ID])
	checkRecovery(t, err)
	checkRecovery(t, s.Commit(24))
	rows, err = c.l.Snapshot(ctx)
	checkRecovery(t, err)
	if !applied || rows[0].Buckets[0].Remaining != 9979 || rows[0].ActiveSlots != 0 {
		t.Fatal("费用后到时重复扣减了同步余额")
	}
}

func TestJournalReceiptWaitsForOriginalAccount(t *testing.T) {
	ctx := t.Context()
	c := journalCase(t)
	e := c.engine()
	original := c.pending(t, e)
	reused, err := e.Submit(ctx, c.job.Spec)
	checkRecovery(t, err)
	if reused.ID != original.ID {
		t.Fatal("相同请求没有沿用原任务")
	}
	next := c.engine()
	if err := next.Recover(ctx); !errors.Is(err, ErrExecutionClaimed) {
		t.Fatalf("另一个引擎不应接管执行权 %v", err)
	}
	checkRecovery(t, e.Close(ctx))
	for range 2 {
		if j := c.pending(t, next); *j.Receipt != *original.Receipt {
			t.Fatal("重新查询时改变了回执")
		}
	}
	checkRecovery(t, next.Cancel(ctx, c.job.ID))
	checkRecovery(t, next.Close(ctx))
	state, err := c.l.Snapshot(ctx)
	checkRecovery(t, err)
	if state[0].Buckets[0].Remaining != 9979 || state[0].ActiveSlots != 0 {
		t.Fatalf("取消本地任务后余额或名额错误 %v", state)
	}
}
