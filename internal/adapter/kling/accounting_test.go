package kling

import (
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func claimWithBalanceForTest(t *testing.T, j *SubmitJournal, account, binding, key string, before *float64) *Submission {
	t.Helper()
	trace, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	obs, err := j.observe(t.Context(), RegionCN, account, binding)
	if err != nil {
		t.Fatal(err)
	}
	obs.balance = before
	s, err := j.claimWithBalance(t.Context(), RegionCN, account, key, "text_to_image", "kling-image-v3_0_omni", trace, binding, obs)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestAccountingOfficialPriorityIncludingZero(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	j := openTestJournal(t, filepath.Join(t.TempDir(), "difflo.db"))

	for _, tc := range []struct {
		name string
		cost float64
	}{
		{"positive_one", 1},
		{"positive_twenty_four", 24},
		{"explicit_zero", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := 100.0
			key := rand.Text()
			s := claimWithBalanceForTest(t, j, "studio", "bind-a", key, &before)
			cost := tc.cost
			if err := s.MarkSubmitted(ctx, rand.Text(), &cost); err != nil {
				t.Fatal(err)
			}
			// 即使之后发生并发或余额差额不一致，官方明确金额（含 0）仍必须优先。
			otherKey := rand.Text()
			_ = claimWithBalanceForTest(t, j, "studio", "bind-a", otherKey, &before)
			acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 50)
			if err != nil {
				t.Fatal(err)
			}
			if acc.Status != domain.CreditOfficial || acc.Amount == nil || *acc.Amount != tc.cost || acc.Source != "receipt_credits_consumed" {
				t.Fatalf("官方金额应优先保留: got %+v, want amount=%v", acc, tc.cost)
			}
			rec, err := j.Lookup(ctx, RegionCN, "studio", key)
			if err != nil {
				t.Fatal(err)
			}
			loaded := rec.Accounting()
			if loaded.Status != domain.CreditOfficial || loaded.Amount == nil || *loaded.Amount != tc.cost {
				t.Fatalf("持久化后官方金额丢失: %+v", loaded)
			}
		})
	}
}

func TestAccountingSingleTaskBalanceDeltaEstimate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	j := openTestJournal(t, filepath.Join(t.TempDir(), "difflo.db"))

	before := 9979.0
	key := rand.Text()
	s := claimWithBalanceForTest(t, j, "studio", "bind-single", key, &before)
	if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 9978)
	if err != nil {
		t.Fatal(err)
	}
	if acc.Status != domain.CreditEstimated || acc.Amount == nil || *acc.Amount != 1 || acc.Source != accountingSourceBalanceDelta {
		t.Fatalf("单任务窗口净减 1 应记为估算: %+v", acc)
	}
	rec, err := j.Lookup(ctx, RegionCN, "studio", key)
	if err != nil || rec.balanceBefore == nil || *rec.balanceBefore != before || rec.balanceAfter == nil || *rec.balanceAfter != 9978 {
		t.Fatal("提交日志应保留前后余额", err)
	}
	// 重复记录后置余额必须保持幂等，不覆盖首次观测结论。
	again, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 50)
	if err != nil {
		t.Fatal(err)
	}
	if again.Status != domain.CreditEstimated || again.Amount == nil || *again.Amount != 1 {
		t.Fatalf("后置余额写入未保持幂等: %+v", again)
	}
}

func TestAccountingPendingReviewReasons(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	j := openTestJournal(t, filepath.Join(t.TempDir(), "difflo.db"))

	t.Run("balance_not_decreased", func(t *testing.T) {
		before := 100.0
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "bind-eq", key, &before)
		if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
			t.Fatal(err)
		}
		acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 100)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonNotDecreased {
			t.Fatalf("余额未减少不得记为免费: %+v", acc)
		}
	})

	t.Run("balance_increased", func(t *testing.T) {
		before := 100.0
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "bind-inc", key, &before)
		if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
			t.Fatal(err)
		}
		acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 105)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonIncreased {
			t.Fatalf("余额回升应记为待核对: %+v", acc)
		}
	})

	t.Run("missing_balance_before", func(t *testing.T) {
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "bind-nobefore", key, nil)
		if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
			t.Fatal(err)
		}
		acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 99)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonMissingBefore {
			t.Fatalf("缺少前置余额应记为待核对: %+v", acc)
		}
	})

	t.Run("balance_query_failed", func(t *testing.T) {
		before := 100.0
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "bind-fail", key, &before)
		if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := j.completeObservation(ctx, RegionCN, "studio", s.TaskTraceID().String(), nil, accountingReasonQueryFailed); err != nil {
			t.Fatal(err)
		}
		rec, err := j.Lookup(ctx, RegionCN, "studio", key)
		if err != nil {
			t.Fatal(err)
		}
		acc := rec.Accounting()
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonQueryFailed {
			t.Fatalf("后置余额查询失败应记为待核对: %+v", acc)
		}
	})

	t.Run("conflicting_evidence", func(t *testing.T) {
		before := 100.0
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "bind-conflict", key, &before)
		if err := s.markSubmitted(ctx, rand.Text(), nil, true, time.Now()); err != nil {
			t.Fatal(err)
		}
		acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 99)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonConflict {
			t.Fatalf("冲突证据不得被余额差额覆盖: %+v", acc)
		}
	})

	t.Run("identity_unverified", func(t *testing.T) {
		before := 100.0
		key := rand.Text()
		s := claimWithBalanceForTest(t, j, "studio", "", key, &before)
		if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
			t.Fatal(err)
		}
		acc, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), 99)
		if err != nil {
			t.Fatal(err)
		}
		if acc.Status != domain.CreditPendingReview || acc.Amount != nil || acc.Reason != accountingReasonIdentity {
			t.Fatalf("未绑定身份不得生成估算: %+v", acc)
		}
	})
}

func TestAccountingConcurrentWindowIsolation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	j := openTestJournal(t, filepath.Join(t.TempDir(), "difflo.db"))

	// 1. 同身份两个并发任务重叠：双方都必须记 pending_review，不得平摊。
	before := 100.0
	k1, k2 := rand.Text(), rand.Text()
	s1 := claimWithBalanceForTest(t, j, "studio", "bind-conc", k1, &before)
	s2 := claimWithBalanceForTest(t, j, "studio", "bind-conc", k2, &before)
	if err := s1.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	if err := s2.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	a1, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s1.TaskTraceID().String(), 99)
	if err != nil {
		t.Fatal(err)
	}
	a2, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", s2.TaskTraceID().String(), 97)
	if err != nil {
		t.Fatal(err)
	}
	if a1.Status != domain.CreditPendingReview || a1.Amount != nil || a1.Reason != accountingReasonConcurrent {
		t.Fatalf("并发任务 1 应记待核对: %+v", a1)
	}
	if a2.Status != domain.CreditPendingReview || a2.Amount != nil || a2.Reason != accountingReasonConcurrent {
		t.Fatalf("并发任务 2 应记待核对: %+v", a2)
	}

	// 2. 同身份但严格顺序不重叠：各自单任务窗口可独立估算。
	seqBefore1 := 97.0
	seq1 := claimWithBalanceForTest(t, j, "studio", "bind-seq", rand.Text(), &seqBefore1)
	if err := seq1.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	seqAcc1, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", seq1.TaskTraceID().String(), 96)
	if err != nil {
		t.Fatal(err)
	}
	seqBefore2 := 96.0
	seq2 := claimWithBalanceForTest(t, j, "studio", "bind-seq", rand.Text(), &seqBefore2)
	if err := seq2.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	seqAcc2, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", seq2.TaskTraceID().String(), 95)
	if err != nil {
		t.Fatal(err)
	}
	if seqAcc1.Status != domain.CreditEstimated || *seqAcc1.Amount != 1 || seqAcc2.Status != domain.CreditEstimated || *seqAcc2.Amount != 1 {
		t.Fatalf("顺序非重叠任务应各自估算 1: %+v / %+v", seqAcc1, seqAcc2)
	}

	// 3. 不同身份同时并发：互不污染。
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for _, item := range []struct {
		account string
		binding string
		before  float64
		after   float64
		want    float64
	}{
		{"acc-a", "bind-iso-a", 50, 49, 1},
		{"acc-b", "bind-iso-b", 80, 77, 3},
	} {
		s := claimWithBalanceForTest(t, j, item.account, item.binding, rand.Text(), &item.before)
		wg.Go(func() {
			if err := s.MarkSubmitted(ctx, rand.Text(), nil); err != nil {
				errs <- err
				return
			}
			acc, err := j.RecordBalanceAfter(ctx, RegionCN, item.account, s.TaskTraceID().String(), item.after)
			if err != nil {
				errs <- err
				return
			}
			if acc.Status != domain.CreditEstimated || acc.Amount == nil || *acc.Amount != item.want {
				errs <- errors.New("different identity should remain isolated")
			}
		})
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestAccountingSimultaneousWriters(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "shared.db")
	binding := rand.Text()
	before := 9979.0
	var wg sync.WaitGroup
	var requests [2]*Submission
	var failures [2]error
	start := make(chan struct{})
	for i, account := range []string{"studio", "alias"} {
		j := openTestJournal(t, path)
		window, err := j.observe(ctx, RegionCN, account, binding)
		checkBinding(t, err)
		window.balance = &before
		trace, err := uuid.NewV7()
		checkBinding(t, err)
		wg.Go(func() {
			<-start
			requests[i], failures[i] = j.claimWithBalance(ctx, RegionCN, account, rand.Text(),
				"text_to_image", "kling-image-v3_0_omni", trace, binding, window)
		})
	}
	close(start)
	wg.Wait()
	for i, s := range requests {
		checkBinding(t, failures[i])
		trace := s.TaskTraceID().String()
		checkBinding(t, s.MarkSubmitted(ctx, trace, nil))
		got, err := s.journal.RecordBalanceAfter(ctx, s.region, s.account, trace, 9978)
		checkBinding(t, err)
		if got.Status != domain.CreditPendingReview || got.Amount != nil || got.Reason != accountingReasonConcurrent {
			t.Fatal("同时写入同一身份的两个任务都应待核对")
		}
	}
}

func TestAccountingLegacyMigrationAndRestart(t *testing.T) {
	if path := os.Getenv("DIFFLO_TEST_ACCOUNTING_RESTART_PATH"); path != "" {
		j := openTestJournal(t, path)
		key := os.Getenv("DIFFLO_TEST_ACCOUNTING_KEY")
		before := 9979.0
		s := claimWithBalanceForTest(t, j, "studio", "bind-restart", key, &before)
		if err := s.MarkSubmitted(t.Context(), s.TaskTraceID().String(), nil); err != nil {
			t.Fatal(err)
		}
		if _, err := j.RecordBalanceAfter(t.Context(), RegionCN, "studio", s.TaskTraceID().String(), 9978); err != nil {
			t.Fatal(err)
		}
		os.Exit(43)
	}

	path := filepath.Join(t.TempDir(), "legacy.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.Exec(journalSchema)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	// 验证子进程异常退出后，估算证据可通过 WAL 恢复。
	key := rand.Text()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestAccountingLegacyMigrationAndRestart$")
	child.Env = append(os.Environ(), "DIFFLO_TEST_ACCOUNTING_RESTART_PATH="+path, "DIFFLO_TEST_ACCOUNTING_KEY="+key)
	var exit *exec.ExitError
	if err := child.Run(); !errors.As(err, &exit) || exit.ExitCode() != 43 {
		t.Fatal("子进程退出异常", err)
	}
	j := openTestJournal(t, path)
	rec, err := j.Lookup(t.Context(), RegionCN, "studio", key)
	if err != nil {
		t.Fatal(err)
	}
	acc := rec.Accounting()
	if acc.Status != domain.CreditEstimated || acc.Amount == nil || *acc.Amount != 1 || acc.Source != accountingSourceBalanceDelta {
		t.Fatalf("重启后估算证据丢失: %+v", acc)
	}
}

func TestAccountingFixtureShapes(t *testing.T) {
	t.Parallel()
	var submitDoc map[string]any
	fixture(t, RegionCN, "submit_image_to_image", &submitDoc)
	if submitDoc["creditsConsumed"] != "float64" || submitDoc["credits_consumed"] != "float64" {
		t.Fatalf("图生图提交样本缺少扣费字段类型: %+v", submitDoc)
	}
	var creditsDoc map[string]any
	fixture(t, RegionCN, "query_membership_and_credits", &creditsDoc)
	if creditsDoc["availableRemainCredits"] != "float64" || creditsDoc["userId"] != "float64" {
		t.Fatalf("余额查询样本字段异常: %+v", creditsDoc)
	}
	var queryDoc queryResponse
	fixture(t, RegionCN, "query_image_to_image_completed", &queryDoc)
	if queryDoc.Status != "COMPLETED" || len(queryDoc.Works) != 1 {
		t.Fatalf("完成回执样本解析异常: %+v", queryDoc)
	}
}

func TestAccountingOverlapDuringPreparation(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "overlap.db")
	j, peer := openTestJournal(t, path), openTestJournal(t, path)
	ctx := t.Context()
	binding := rand.Text()
	before := 10003.0
	prepared, err := j.observe(ctx, RegionCN, "studio", binding)
	checkBinding(t, err)
	prepared.balance = &before
	// 同一身份的另一个本地账号在上传素材期间完成一笔有明确金额的任务。
	other := claimWithBalanceForTest(t, peer, "other", binding, rand.Text(), &before)
	cost := 24.0
	checkBinding(t, other.MarkSubmitted(ctx, other.TaskTraceID().String(), &cost))
	during, err := j.observe(ctx, RegionCN, "studio", binding)
	checkBinding(t, err)
	if !during.busy {
		t.Fatal("已有明确金额的在途任务也占用观测窗口")
	}
	known, err := peer.RecordBalanceAfter(ctx, RegionCN, "other", other.TaskTraceID().String(), before-cost)
	checkBinding(t, err)
	if known.Status != domain.CreditOfficial || *known.Amount != cost {
		t.Fatal("官方金额丢失")
	}
	during.balance = &before
	for _, snapshot := range []balanceObservation{prepared, during} {
		trace, err := uuid.NewV7()
		checkBinding(t, err)
		s, err := j.claimWithBalance(ctx, RegionCN, "studio", rand.Text(), "text_to_image",
			"kling-image-v3_0_omni", trace, binding, snapshot)
		checkBinding(t, err)
		checkBinding(t, s.MarkSubmitted(ctx, trace.String(), nil))
		got, err := j.RecordBalanceAfter(ctx, RegionCN, "studio", trace.String(), before-cost-1)
		checkBinding(t, err)
		if got.Reason != accountingReasonConcurrent || got.Amount != nil || got.Status != domain.CreditPendingReview {
			t.Fatal("上传期间的其他扣费不得算到当前任务")
		}
	}
}

func TestAccountingUnconfirmedSubmissionClosesOnce(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p, err := NewProvider(ctx, Config{
		Accounts: map[string]AccountConfig{"studio": {Region: RegionCN}, "alias": {Region: RegionCN}},
		Vault:    newTestStore(t), JournalPath: filepath.Join(t.TempDir(), "unconfirmed.db"),
	})
	checkBinding(t, err)
	t.Cleanup(func() { checkBinding(t, p.Close()) })
	binding := rand.Text()
	before := 9979.0
	for _, state := range []JournalState{JournalUncertainLocked, JournalInFlight} {
		key := rand.Text()
		s := claimWithBalanceForTest(t, p.journal, "studio", binding, key, &before)
		if state == JournalUncertainLocked {
			checkBinding(t, s.MarkUncertain(ctx))
		}
		checkBinding(t, p.RecoverAccounting(ctx, []string{key}))
		active, err := p.journal.observe(ctx, RegionCN, "alias", binding)
		checkBinding(t, err)
		if !active.busy {
			t.Fatal("引擎仍在跟踪时不得提前关闭观测")
		}
		if err := p.CloseAccounting(ctx, "alias", key, nil); !errors.Is(err, ErrJournalAffinity) {
			t.Fatal("另一个账号不能替原账号结束观测")
		}
		if state == JournalUncertainLocked {
			checkBinding(t, p.CloseAccounting(ctx, "studio", key, nil))
		} else {
			checkBinding(t, p.RecoverAccounting(ctx, nil))
		}
		rec, err := p.journal.Lookup(ctx, RegionCN, "studio", key)
		checkBinding(t, err)
		if rec.State != state || !rec.closed || rec.Accounting().Reason != accountingReasonUncertain || rec.Accounting().Amount != nil {
			t.Fatal("关闭观测不能改变未确认的提交或推断费用")
		}
		_, err = p.journal.RecordInFlight(ctx, RegionCN, "studio", key, rec.ToolName, rec.Model)
		if !errors.Is(err, ErrAlreadyRecorded) {
			t.Fatal("关闭观测后仍应禁止重发")
		}
		next := claimWithBalanceForTest(t, p.journal, "alias", binding, rand.Text(), &before)
		checkBinding(t, next.MarkSubmitted(ctx, next.TaskTraceID().String(), nil))
		result, err := p.journal.RecordBalanceAfter(ctx, RegionCN, "alias", next.TaskTraceID().String(), 9978)
		checkBinding(t, err)
		if result.Status != domain.CreditEstimated || result.Amount == nil || *result.Amount != 1 {
			t.Fatal("已终止的观测不应永久影响新任务")
		}
		cost := 24.0
		checkBinding(t, s.MarkSubmitted(ctx, s.TaskTraceID().String(), &cost))
		late, err := p.journal.Lookup(ctx, RegionCN, "studio", key)
		checkBinding(t, err)
		got := late.Accounting()
		if !late.closed || got.Status != domain.CreditOfficial || got.Amount == nil || *got.Amount != cost {
			t.Fatal("迟到的官方金额应保留，但不能重开已经结束的观测")
		}
	}
}

func TestAccountingWindowClosesWithoutEstimate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	p, err := NewProvider(ctx, Config{
		Accounts: map[string]AccountConfig{"studio": {Region: RegionCN}},
		Vault:    newTestStore(t), JournalPath: filepath.Join(t.TempDir(), "close.db"),
	})
	checkBinding(t, err)
	t.Cleanup(func() { checkBinding(t, p.Close()) })
	binding := rand.Text()
	before := 9979.0
	for _, phase := range []domain.JobPhase{domain.PhaseFailed, domain.PhaseCanceled, domain.PhaseSucceeded} {
		key := rand.Text()
		s := claimWithBalanceForTest(t, p.journal, "studio", binding, key, &before)
		checkBinding(t, s.MarkSubmitted(ctx, s.TaskTraceID().String(), nil))
		r, err := p.RestoreReceipt(ctx, "studio", key, nil)
		checkBinding(t, err)
		got, err := p.finishAccounting(ctx, RegionCN, r, phase)
		checkBinding(t, err)
		want := accountingReasonInterrupted
		if phase == domain.PhaseSucceeded {
			// 独立空凭据库无法查余额。
			want = accountingReasonQueryFailed
		}
		if got.Status != domain.CreditPendingReview || got.Amount != nil || got.Reason != want {
			t.Fatalf("应记录无法核算的原因 %s，实际 %v", want, got)
		}
		again, err := p.journal.RecordBalanceAfter(ctx, RegionCN, "studio", s.TaskTraceID().String(), before-1)
		checkBinding(t, err)
		if again.Reason != want || again.Amount != nil {
			t.Fatal("更晚的余额不能覆盖已经关闭的观测")
		}
		checkBinding(t, p.CloseAccounting(ctx, "studio", key, &r))
	}
	next := claimWithBalanceForTest(t, p.journal, "studio", binding, rand.Text(), &before)
	checkBinding(t, next.MarkSubmitted(ctx, next.TaskTraceID().String(), nil))
	acc, err := p.journal.RecordBalanceAfter(ctx, RegionCN, "studio", next.TaskTraceID().String(), before-1)
	checkBinding(t, err)
	if acc.Status != domain.CreditEstimated || acc.Amount == nil || *acc.Amount != 1 {
		t.Fatal("上一笔缺失后置余额不应阻止新任务独立估算")
	}
}

func TestAccountingRecoverySeparatesActiveAndFinished(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "recover.db")
	j := openTestJournal(t, path)
	binding, key := rand.Text(), rand.Text()
	before := 9979.0
	current := claimWithBalanceForTest(t, j, "studio", binding, key, &before)
	checkBinding(t, current.MarkSubmitted(ctx, current.TaskTraceID().String(), nil))
	// 删除新增的观测表，保留原提交日志，以升级前的结构重新打开。
	_, err := j.db.ExecContext(ctx, "DROP TABLE kling_credit_observations")
	checkBinding(t, err)
	checkBinding(t, j.Close())
	p, err := NewProvider(ctx, Config{
		Accounts: map[string]AccountConfig{"studio": {Region: RegionCN}},
		Vault:    newTestStore(t), JournalPath: path,
	})
	checkBinding(t, err)
	t.Cleanup(func() { checkBinding(t, p.Close()) })
	checkBinding(t, p.RecoverAccounting(ctx, []string{key}))
	rec, err := p.journal.Lookup(ctx, RegionCN, "studio", key)
	checkBinding(t, err)
	if rec.closed || rec.Accounting().Reason != accountingReasonLegacy {
		t.Fatal("升级前在途的未知费用必须阻止同身份的新估算")
	}
	next := claimWithBalanceForTest(t, p.journal, "alias", binding, rand.Text(), &before)
	checkBinding(t, next.MarkSubmitted(ctx, next.TaskTraceID().String(), nil))
	got, err := p.journal.RecordBalanceAfter(ctx, RegionCN, "alias", next.TaskTraceID().String(), before-1)
	checkBinding(t, err)
	if got.Reason != accountingReasonConcurrent || got.Amount != nil {
		t.Fatal("旧任务仍在运行，另一别名不能把同一笔余额下降记在自己名下")
	}
	checkBinding(t, p.RecoverAccounting(ctx, nil))
	checkBinding(t, p.RecoverAccounting(ctx, nil))
	currentWindow, err := p.journal.observe(ctx, RegionCN, "studio", binding)
	checkBinding(t, err)
	if currentWindow.busy {
		t.Fatal("已结束的任务不应影响后续窗口")
	}
}
