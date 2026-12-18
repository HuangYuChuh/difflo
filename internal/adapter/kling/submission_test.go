package kling

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"testing"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/mcpclient"
)

func TestOfficialCreditRejectionReleasesOnlyUnacceptedRequest(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	_, err := s.Finish(t.Context(), nil, &mcpclient.RPCError{IsTool: true, Message: "TASK.PointNotEnough"})
	if !errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) || !errors.Is(err, adapter.ErrCandidateIneligible) {
		t.Fatal("明确未建单的余额拒绝应允许切换账号", err)
	}
	retry := beginImage(t, j, key)
	if retry.TaskTraceID() == s.TaskTraceID() {
		t.Fatal("新尝试必须独立记录")
	}
	if err := s.MarkUncertain(t.Context()); !errors.Is(err, ErrJournalConflict) {
		t.Fatal("过期提交不能锁定新的尝试", err)
	}
}

func TestInterruptedSubmissionBlocksFurtherAttempts(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	_, err := s.Finish(t.Context(), nil, context.DeadlineExceeded)
	if !errors.Is(err, ErrSubmitUncertain) || errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
		t.Fatal("超时不得释放提交记录")
	}
	rec, err := j.Lookup(t.Context(), RegionCN, t.Name(), key)
	if err != nil || rec.State != JournalUncertainLocked {
		t.Fatal("超时后没有锁定提交", err)
	}
}

func TestRejectionCannotOverrideReceipt(t *testing.T) {
	t.Parallel()
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	id := s.TaskTraceID().String()
	raw, err := json.Marshal(submitResponse{GenerationID: id, Code: insufficientCredits})
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := s.Finish(t.Context(), raw, nil)
	if err != nil || receipt.UpstreamJobID != "cn:"+id || receipt.AccountID != t.Name() || receipt.CreditCostKnown {
		t.Fatal("有编号时必须绑定原账号，没有费用字段时不得猜测扣费", err)
	}
	rec, err := j.Lookup(t.Context(), RegionCN, t.Name(), key)
	if err != nil || rec.GenerationID != id || rec.TaskTraceID.String() != receipt.TaskTraceID {
		t.Fatal("原始回执未持久化", err)
	}
}
