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

func TestConflictingToolEvidencePreservesReceipt(t *testing.T) {
	j := openTestJournal(t, ":memory:")
	key := rand.Text()
	s := beginImage(t, j, key)
	id := s.TaskTraceID().String()
	raw, err := json.Marshal(submitResponse{GenerationID: id, Cost: json.RawMessage("24")})
	if err != nil {
		t.Fatal(err)
	}
	rejection := &mcpclient.RPCError{IsTool: true, Message: insufficientCredits, StructuredContent: raw}
	r, err := s.Finish(t.Context(), nil, rejection)
	if err != nil || r.UpstreamJobID != "cn:"+id || !r.CreditCostKnown || r.CreditCost != 24 {
		t.Fatal("结构化回执必须优先于文本拒绝", err)
	}
	if _, err := j.RecordInFlight(t.Context(), RegionCN, "other", key, "text_to_image", "kling-image-v4_0"); !errors.Is(err, ErrAlreadyRecorded) {
		t.Fatal("冲突不得释放提交权", err)
	}
}

func TestChargeOrConflictingIDsPreventFailover(t *testing.T) {
	j := openTestJournal(t, ":memory:")
	for _, evidence := range []submitResponse{
		{Cost: json.RawMessage("24")},
		{Status: "QUEUING"},
		{GenerationID: rand.Text(), LegacyID: rand.Text()},
	} {
		key := rand.Text()
		s := beginImage(t, j, key)
		raw, err := json.Marshal(evidence)
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Finish(t.Context(), nil, &mcpclient.RPCError{
			Message: insufficientCredits, IsTool: true, StructuredContent: raw,
		})
		if !errors.Is(err, ErrSubmitUncertain) || errors.Is(err, adapter.ErrSubmitRejectedBeforeCommit) {
			t.Fatal("扣费、排队或冲突编号必须阻止换号", err)
		}
	}
}
