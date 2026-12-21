package engine

import (
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/kling"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/router"
)

func TestCancelBeforeRecoverWithPendingCharge(t *testing.T) {
	ctx := t.Context()
	c := journalCaseWithCost(t, nil)
	e := c.engine()
	checkRecovery(t, e.Cancel(ctx, c.job.ID))
	checkRecovery(t, e.Close(ctx))
	job, err := c.store.Get(ctx, c.job.ID)
	checkRecovery(t, err)
	acc := job.ReportedAccounting()
	if job.Phase != domain.PhaseCanceled || acc == nil || acc.Status != domain.CreditPendingReview ||
		acc.Reason != "task_interrupted" || acc.Amount != nil {
		t.Fatal("缺少官方金额的取消任务须保留为待核对")
	}
	rows, err := c.l.Snapshot(ctx)
	checkRecovery(t, err)
	if b := rows[0].Buckets[0]; rows[0].ActiveSlots != 0 || b.Remaining != 10003 || b.KnownExact || b.DailyUsed != 0 {
		t.Fatalf("取消未恢复任务后，账本状态不符：%+v", b)
	}
}

func TestUnconfirmedSubmissionKeepsBalanceUnverified(t *testing.T) {
	ctx := t.Context()
	for _, mode := range []string{"recover", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			c := journalCaseWithState(t, kling.JournalUncertainLocked, nil)
			e := c.engine()
			if mode == "recover" {
				checkRecovery(t, e.Recover(ctx))
				e.wg.Wait()
			} else {
				checkRecovery(t, e.Cancel(ctx, c.job.ID))
			}
			reused, err := e.Submit(ctx, c.job.Spec)
			checkRecovery(t, err)
			checkRecovery(t, e.Close(ctx))
			a := reused.ReportedAccounting()
			if reused.ID != c.job.ID || a == nil || a.Reason != "submit_uncertain" || a.Amount != nil {
				t.Fatal("提交未确认时只能返回原任务，不能推断扣费")
			}
			rows, err := c.l.Snapshot(ctx)
			checkRecovery(t, err)
			if b := rows[0].Buckets[0]; rows[0].ActiveSlots != 0 || b.Remaining != 10003 || b.KnownExact || b.DailyUsed != 0 {
				t.Fatal("提交未确认，释放名额后仍需核对余额")
			}
		})
	}
}

func TestLegacyAccountingPreservesExplicitZero(t *testing.T) {
	ctx := t.Context()
	zero := 0.0
	for _, cost := range []*float64{&zero, nil} {
		c := journalCaseWithCost(t, cost)
		job := c.job
		r, err := c.p.RestoreReceipt(ctx, job.AccountID, job.Spec.IdempotencyKey, nil)
		checkRecovery(t, err)
		job.Phase, job.Receipt = domain.PhaseSucceeded, &r
		checkRecovery(t, c.store.Save(ctx, job))
		_, err = c.store.db.ExecContext(ctx, "ALTER TABLE engine_jobs DROP COLUMN accounting_json")
		checkRecovery(t, err)
		checkRecovery(t, c.store.Close())
		db, err := NewSQLiteJobStore(c.path)
		checkRecovery(t, err)
		t.Cleanup(func() { checkRecovery(t, db.Close()) })
		legacy, err := db.Get(ctx, job.ID)
		checkRecovery(t, err)
		if legacy.Accounting != nil || legacy.Receipt == nil || *legacy.Receipt != r {
			t.Fatal("升级不能覆盖旧回执或补写核算证据")
		}
		if cost == nil {
			if legacy.ReportedAccounting() != nil {
				t.Fatal("缺少费用的旧任务不能从账本的零值推断为免费")
			}
			continue
		}
		if a := legacy.ReportedAccounting(); !reflect.DeepEqual(a, domain.OfficialCredits(0)) {
			t.Fatal("旧回执明确的零积分丢失")
		}
		delta := 9979.0 - 9978.0
		legacy.Accounting = &domain.CreditAccounting{Status: domain.CreditEstimated, Amount: &delta, Source: "balance_delta_single_task"}
		checkRecovery(t, db.Save(ctx, legacy))
		again, err := db.Get(ctx, job.ID)
		checkRecovery(t, err)
		if !reflect.DeepEqual(again.ReportedAccounting(), domain.OfficialCredits(0)) {
			t.Fatal("估算不能覆盖官方明确的零积分")
		}
	}
}

func TestEstimatedAccountingDisplayOnlyAndSurvivesRestart(t *testing.T) {
	ctx := t.Context()
	// 两次结算均没有官方扣费值，第二次附带已核验的文生图余额差额。
	delta := 9979.0 - 9978.0
	var baseline []domain.RouteDecision
	for _, accounting := range []*domain.CreditAccounting{
		{Status: domain.CreditPendingReview, Reason: "missing_balance_after"},
		{Status: domain.CreditEstimated, Amount: &delta, Source: "balance_delta_single_task"},
	} {
		c := journalCaseWithCost(t, nil)
		e := c.engine()
		job := c.job
		r, err := c.p.RestoreReceipt(ctx, job.AccountID, job.Spec.IdempotencyKey, nil)
		checkRecovery(t, err)
		entry := newJobEntry(job, job.CreatedAt, 4, nil)
		entry.markCommitted(-1, r, job.CreatedAt)
		s := newRecoveredReservationSettler(c.l, c.res, time.Second)
		s.markSubmitted(r.CreditCost, r.CreditCostKnown)
		status := adapter.UpstreamStatus{Phase: domain.PhaseSucceeded, Accounting: accounting}
		if !e.settleIfTerminal(entry, -1, job.CreatedAt, status, s) {
			t.Fatal("未能完成结算")
		}
		checkRecovery(t, e.Close(ctx))
		checkRecovery(t, c.store.Close())
		c.store, err = NewSQLiteJobStore(c.path)
		checkRecovery(t, err)
		t.Cleanup(func() { checkRecovery(t, c.store.Close()) })
		reopened := c.engine()
		checkRecovery(t, reopened.Recover(ctx))
		saved, err := reopened.Get(job.ID)
		checkRecovery(t, err)
		ch, unsub, err := reopened.Subscribe(job.ID)
		checkRecovery(t, err)
		event := <-ch
		unsub()
		reused, err := reopened.Submit(ctx, job.Spec)
		checkRecovery(t, err)
		checkRecovery(t, reopened.Close(ctx))
		if saved.Phase != domain.PhaseSucceeded || saved.Receipt == nil || *saved.Receipt != r ||
			saved.CreditCost != 0 || reused.ID != saved.ID || reused.CreditCost != 0 || event.CreditCost != 0 {
			t.Fatal("重启和相同请求不得改变回执、实扣或任务编号")
		}
		for _, a := range []*domain.CreditAccounting{saved.ReportedAccounting(), reused.ReportedAccounting(), event.Accounting} {
			if !reflect.DeepEqual(a, accounting) {
				t.Fatalf("恢复的核算结果不符：%+v", a)
			}
		}
		rows, err := c.l.Snapshot(ctx)
		checkRecovery(t, err)
		if b := rows[0].Buckets[0]; rows[0].ActiveSlots != 0 || b.Remaining != 10003 || b.KnownExact || b.DailyUsed != 1 {
			t.Fatalf("估算不得影响账本或重复结算：%+v", b)
		}
		plan := router.Plan(job.CreatedAt, job.Spec, rows, nil)
		if len(plan) != 1 {
			t.Fatal("核算前后应保留可用账号")
		}
		if baseline == nil {
			baseline = plan
		} else if !slices.Equal(baseline, plan) {
			t.Fatal("估算影响了路由")
		}
	}
}
