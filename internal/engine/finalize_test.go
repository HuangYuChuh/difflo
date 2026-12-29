package engine

import (
	"crypto/rand"
	"errors"
	"path/filepath"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestFinalRequestIdentitySurvivesRestart(t *testing.T) {
	ctx := t.Context()
	db := filepath.Join(t.TempDir(), "jobs.db")
	open := func() *Engine {
		t.Helper()
		store, err := NewSQLiteJobStore(db)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		})
		return New(ledger.NewMemoryLedger(), nil, Config{Store: store})
	}
	e := open()
	trace, err := uuid.NewV7()
	if err != nil {
		t.Fatal(err)
	}
	source := &domain.DraftSource{JobID: generateUniqueID("job"), AccountID: t.Name(), TraceID: trace.String()}
	spec := domain.JobSpec{
		Kind: domain.MediaVideo, Model: "kling-video-v4_5_preview",
		Draft: source, IdempotencyKey: source.FinalKey(),
	}
	job, err := e.Submit(ctx, spec)
	if err != nil {
		t.Fatal(err)
	}
	job.Spec.Draft.AccountID = rand.Text()
	saved, err := e.Get(job.ID)
	if err != nil || saved.Spec.Draft.AccountID != t.Name() {
		t.Fatal("返回的快照可变更原账号", err)
	}
	if err := errors.Join(e.Close(ctx), e.cfg.Store.Close()); err != nil {
		t.Fatal(err)
	}
	next := open()
	defer next.Close(ctx)
	replay, err := next.Submit(ctx, spec)
	if err != nil || replay.ID != job.ID || replay.Spec.Draft == nil || *replay.Spec.Draft != *source {
		t.Fatal("重复确认必须返回原成片任务", err)
	}
	spec.Draft = nil
	spec.Prompt = "日出"
	if _, err := next.Submit(ctx, spec); !errors.Is(err, ErrInvalidJobSpec) {
		t.Fatal("普通任务不能占用成片幂等键")
	}
}
