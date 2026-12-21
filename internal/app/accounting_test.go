package app

import (
	"testing"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

func TestJobToRecordAndEventPropagateAccounting(t *testing.T) {
	t.Parallel()
	amt := 1.0
	est := &domain.CreditAccounting{
		Status: domain.CreditEstimated,
		Amount: &amt,
		Source: "balance_delta_single_task",
	}
	job := engine.Job{
		ID:         "job-1",
		Provider:   "kling",
		Phase:      domain.PhaseSucceeded,
		Accounting: est,
	}
	rec := jobToRecord(job)
	if rec.Accounting == nil || rec.Accounting.Status != domain.CreditEstimated || rec.Accounting.Amount == nil || *rec.Accounting.Amount != 1 {
		t.Fatalf("REST 记录未透传估算核算: %+v", rec.Accounting)
	}
	ev := eventToJobEvent(1, job.Spec, engine.Event{
		JobID:      job.ID,
		Provider:   job.Provider,
		Phase:      job.Phase,
		Accounting: est,
	})
	if ev.Accounting == nil || ev.Accounting.Status != domain.CreditEstimated || *ev.Accounting.Amount != 1 {
		t.Fatalf("SSE 事件未透传估算核算: %+v", ev.Accounting)
	}

	// 旧数据缺少核算证据时，可灵成功任务返回 legacy_missing_evidence；其他渠道保持 nil。
	legacyKling := jobToRecord(engine.Job{ID: "old-kling", Provider: "kling", Phase: domain.PhaseSucceeded})
	if legacyKling.Accounting == nil || legacyKling.Accounting.Status != domain.CreditPendingReview || legacyKling.Accounting.Reason != "legacy_missing_evidence" {
		t.Fatalf("可灵旧任务应保留未知待核对状态: %+v", legacyKling.Accounting)
	}
	otherProv := jobToRecord(engine.Job{ID: "old-dreamina", Provider: "dreamina", Phase: domain.PhaseSucceeded})
	if otherProv.Accounting != nil {
		t.Fatalf("非可灵渠道不应改变核算行为: %+v", otherProv.Accounting)
	}
}
