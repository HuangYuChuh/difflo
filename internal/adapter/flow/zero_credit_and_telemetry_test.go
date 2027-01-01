package flow

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func TestFlowRequestLogCaptchaRetriesMigrationAndClamping(t *testing.T) {
	t.Parallel()

	dbPath := filepath.Join(t.TempDir(), "legacy_flow.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open legacy sqlite: %v", err)
	}
	_, err = db.Exec(`
		CREATE TABLE flow_request_logs (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			model TEXT NOT NULL,
			account TEXT NOT NULL,
			status TEXT NOT NULL,
			duration_ms INTEGER NOT NULL,
			error TEXT NOT NULL DEFAULT '',
			kind TEXT NOT NULL DEFAULT '',
			source TEXT NOT NULL DEFAULT '',
			created_ms INTEGER NOT NULL
		);
		INSERT INTO flow_request_logs (model, account, status, duration_ms, error, kind, source, created_ms)
		VALUES ('gemini-3.1-flash-image', 'legacy@example.com', 'succeeded', 150, '', 'image', 'adapter', 1700000000000);
	`)
	if err != nil {
		_ = db.Close()
		t.Fatalf("seed legacy table: %v", err)
	}
	_ = db.Close()

	j, err := OpenJournal(context.Background(), dbPath)
	if err != nil {
		t.Fatalf("OpenJournal migration failed: %v", err)
	}
	defer func() { _ = j.Close() }()

	if _, err := j.RecordRequestLog(context.Background(), RequestLogEntry{
		Model:          "gemini-3.1-flash-image",
		Account:        "new@example.com",
		Status:         "succeeded",
		DurationMS:     250,
		Kind:           "image",
		Source:         "adapter",
		CaptchaRetries: 3,
		CreatedAt:      time.UnixMilli(1700000001000).UTC(),
	}); err != nil {
		t.Fatalf("RecordRequestLog non-zero failed: %v", err)
	}
	if _, err := j.RecordRequestLog(context.Background(), RequestLogEntry{
		Model:          "gemini-3.1-flash-image",
		Account:        "neg@example.com",
		Status:         "failed",
		DurationMS:     50,
		Kind:           "image",
		Source:         "adapter",
		CaptchaRetries: -4,
		CreatedAt:      time.UnixMilli(1700000002000).UTC(),
	}); err != nil {
		t.Fatalf("RecordRequestLog negative clamp failed: %v", err)
	}

	logs, total, err := j.ListRequestLogs(context.Background(), RequestLogFilter{Limit: 10})
	if err != nil {
		t.Fatalf("ListRequestLogs failed: %v", err)
	}
	if total != 3 || len(logs) != 3 {
		t.Fatalf("expected 3 logs, got total=%d len=%d", total, len(logs))
	}
	if logs[0].Account != "neg@example.com" || logs[0].CaptchaRetries != 0 {
		t.Fatalf("expected negative retries clamped to 0, got %+v", logs[0])
	}
	if logs[1].Account != "new@example.com" || logs[1].CaptchaRetries != 3 {
		t.Fatalf("expected new row retries=3, got %+v", logs[1])
	}
	if logs[2].Account != "legacy@example.com" || logs[2].CaptchaRetries != 0 {
		t.Fatalf("expected legacy row retries=0, got %+v", logs[2])
	}
}

func TestFlowZeroCreditStatusFromJournalRecord(t *testing.T) {
	t.Parallel()

	imgRec := JournalRecord{
		Model:     "gemini-3.1-flash-image-4k",
		State:     JournalCompleted,
		MediaURLs: []string{"https://example.com/img.png"},
	}
	vidRec := JournalRecord{
		Model:     "veo-3.1-lite",
		State:     JournalCompleted,
		MediaURLs: []string{"https://example.com/vid.mp4"},
	}

	st, err := statusFromJournalRecord(imgRec, domain.FlowTierUlt)
	if err != nil || !st.CreditCostKnown || st.CreditCost != 0 {
		t.Fatalf("expected Ult image status CreditCost=0 known=true, got %+v err=%v", st, err)
	}
	st, err = statusFromJournalRecord(imgRec, domain.FlowTierUltra)
	if err != nil || !st.CreditCostKnown || st.CreditCost != 0 {
		t.Fatalf("expected Ultra image status CreditCost=0 known=true, got %+v err=%v", st, err)
	}
	st, err = statusFromJournalRecord(imgRec, domain.FlowTierPlus)
	if err != nil || st.CreditCostKnown {
		t.Fatalf("expected Plus image status CreditCostKnown=false, got %+v err=%v", st, err)
	}
	st, err = statusFromJournalRecord(vidRec, domain.FlowTierUltra)
	if err != nil || st.CreditCostKnown {
		t.Fatalf("expected Ultra video status CreditCostKnown=false, got %+v err=%v", st, err)
	}
}

func TestFlowCaptchaRetryCounterAtomicConcurrency(t *testing.T) {
	t.Parallel()

	ctx := WithCaptchaRetryCounter(context.Background())
	// Calling again must reuse the existing counter.
	ctx = WithCaptchaRetryCounter(ctx)

	var wg sync.WaitGroup
	solver := CaptchaSolverFunc(func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
		return CaptchaSolution{Token: "tok-fresh"}, nil
	})
	for range 6 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			calls := 0
			var mu sync.Mutex
			var secrets []string
			_, err := retryOnCaptchaRejection(ctx, solver, CaptchaRequest{}, &mu, &secrets, func(CaptchaSolution) (string, error) {
				calls++
				if calls == 1 {
					return "", newUnusualActivityAPIError(400, unusualActivityErrorCode, true)
				}
				return "ok", nil
			})
			if err != nil {
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	// Non-retryable error must not increment counter.
	var mu sync.Mutex
	var secrets []string
	_, _ = retryOnCaptchaRejection(ctx, solver, CaptchaRequest{}, &mu, &secrets, func(CaptchaSolution) (string, error) {
		return "", errors.New("other upstream failure")
	})
	wg.Wait()

	if got := CaptchaRetriesFromContext(ctx); got != 6 {
		t.Fatalf("CaptchaRetriesFromContext = %d, want 6", got)
	}
}

type CaptchaSolverFunc func(context.Context, CaptchaRequest) (CaptchaSolution, error)

func (f CaptchaSolverFunc) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	return f(ctx, req)
}
