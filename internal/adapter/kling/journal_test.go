package kling

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

func openTestJournal(t *testing.T, path string) *SubmitJournal {
	t.Helper()
	j, err := OpenSubmitJournal(t.Context(), path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := j.Close(); err != nil {
			t.Error(err)
		}
	})
	return j
}

func beginImage(t *testing.T, j *SubmitJournal, key string) *Submission {
	t.Helper()
	s, err := j.RecordInFlight(t.Context(), RegionCN, t.Name(), key, "text_to_image", "kling-image-v4_0")
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestJournalConcurrentWriters(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "difflo.db")
	dbs := []*SubmitJournal{openTestJournal(t, path), openTestJournal(t, path)}
	var writers atomic.Int32
	var wg sync.WaitGroup
	key := rand.Text()
	for i := range 32 {
		wg.Go(func() {
			j := dbs[i%2]
			s, err := j.RecordInFlight(t.Context(), RegionCN, rand.Text(), key, "text_to_image", "kling-image-v4_0")
			if err == nil {
				writers.Add(1)
				if s.TaskTraceID().Version() != 7 || s.TaskTraceID().Variant() != uuid.RFC4122 {
					t.Error("任务追踪号必须为 UUIDv7")
				}
			} else if !errors.Is(err, ErrAlreadyRecorded) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if writers.Load() != 1 {
		t.Fatalf("同一请求获得写入权的次数 %d", writers.Load())
	}
}

func TestJournalUnknownResultAndRejection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	key := rand.Text()
	j := openTestJournal(t, ":memory:")
	s := beginImage(t, j, key)
	if !errors.Is(s.ReleaseRejected(ctx, context.DeadlineExceeded), ErrJournalConflict) {
		t.Fatal("超时不可视为未建单")
	}
	if err := s.ReleaseRejected(ctx, adapter.ErrSubmitRejectedBeforeCommit); err != nil {
		t.Fatal(err)
	}
	if _, err := j.Lookup(ctx, RegionCN, t.Name(), key); !errors.Is(err, sql.ErrNoRows) {
		t.Fatal("明确未建单后应该可以重选账号")
	}
	next := beginImage(t, j, key)
	if !errors.Is(s.MarkUncertain(ctx), ErrJournalConflict) {
		t.Fatal("旧提交不能更改新记录")
	}
	expired, cancel := context.WithCancel(ctx)
	cancel()
	if err := next.MarkUncertain(expired); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(next.ReleaseRejected(ctx, adapter.ErrSubmitRejectedBeforeCommit), ErrJournalConflict) {
		t.Fatal("不确定的提交必须保留")
	}
	for _, cost := range []float64{-1, math.NaN(), math.Inf(1)} {
		if next.MarkSubmitted(ctx, rand.Text(), &cost) == nil {
			t.Fatal("接受了无效费用")
		}
	}
	if err := next.MarkSubmitted(expired, rand.Text(), nil); err != nil {
		t.Fatal(err)
	}
	rec, err := j.Lookup(ctx, RegionCN, t.Name(), key)
	if err != nil || rec.Credits != nil || rec.State != JournalSubmitted {
		t.Fatal("未保留迟到回执或未知费用", err)
	}
	if !errors.Is(next.MarkUncertain(ctx), ErrJournalConflict) || !errors.Is(next.MarkSubmitted(ctx, rand.Text(), nil), ErrJournalConflict) {
		t.Fatal("已提交的回执不能被替换")
	}
}

func TestJournalProcessRestart(t *testing.T) {
	if path := os.Getenv("DIFFLO_TEST_JOURNAL_PATH"); path != "" {
		j := openTestJournal(t, path)
		key := os.Getenv("DIFFLO_TEST_JOURNAL_KEY")
		beginImage(t, j, key+"-sending")
		if err := beginImage(t, j, key+"-lost").MarkUncertain(t.Context()); err != nil {
			t.Fatal(err)
		}
		cost := 0.0
		if err := beginImage(t, j, key).MarkSubmitted(t.Context(), os.Getenv("DIFFLO_TEST_JOURNAL_ID"), &cost); err != nil {
			t.Fatal(err)
		}
		// 进程直接终止，不调用 Close，验证 WAL 恢复。
		os.Exit(42)
	}
	path := filepath.Join(t.TempDir(), "difflo.db")
	key, id := rand.Text(), rand.Text()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestJournalProcessRestart$")
	child.Env = append(os.Environ(), "DIFFLO_TEST_JOURNAL_PATH="+path, "DIFFLO_TEST_JOURNAL_KEY="+key, "DIFFLO_TEST_JOURNAL_ID="+id)
	var exit *exec.ExitError
	if err := child.Run(); !errors.As(err, &exit) || exit.ExitCode() != 42 {
		t.Fatal("写入进程未按预期退出", err)
	}
	ctx := t.Context()
	j := openTestJournal(t, path)
	for suffix, want := range map[string]JournalState{"-sending": JournalInFlight, "-lost": JournalUncertainLocked, "": JournalSubmitted} {
		rec, err := j.Lookup(ctx, RegionCN, t.Name(), key+suffix)
		if err != nil || rec.State != want || rec.UpdatedAt.Before(rec.CreatedAt) {
			t.Fatal("提交记录恢复失败", err)
		}
		args, err := rec.QueryArgs()
		if want == JournalSubmitted {
			if err != nil || args["generationId"] != id || rec.Credits == nil || *rec.Credits != 0 {
				t.Fatal("未能还原原始回执或零积分", err)
			}
		} else if !errors.Is(err, ErrSubmitUncertain) || args != nil {
			t.Fatal("无回执时不能发起查询")
		}
		_, err = j.RecordInFlight(ctx, RegionGlobal, rand.Text(), key+suffix, rec.ToolName, rec.Model)
		if !errors.Is(err, ErrAlreadyRecorded) {
			t.Fatal("重启后不得跨区重发", err)
		}
		if _, err := j.Lookup(ctx, RegionCN, rand.Text(), key+suffix); !errors.Is(err, ErrJournalAffinity) {
			t.Fatal("其他账号不得认领回执", err)
		}
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(path)
	if err != nil || bytes.Contains(raw, []byte(key)) || !bytes.Contains(raw, []byte(id)) {
		t.Fatal("提交日志持久化或幂等键脱敏失败", err)
	}
}
