package engine_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

func TestSQLiteJobStore_CRUDIdempotencyListNonTerminalRedactionAndReopen(t *testing.T) {
	t.Parallel()

	for _, badDSN := range []string{"", "   ", "file:", "file:?cache=shared", "?mode=memory"} {
		if _, err := engine.NewSQLiteJobStore(badDSN); !errors.Is(err, engine.ErrInvalidJobStoreDSN) {
			t.Fatalf("NewSQLiteJobStore(%q) err = %v, want ErrInvalidJobStoreDSN", badDSN, err)
		}
	}

	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "nested dir", "difflo.db")

	store, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteJobStore: %v", err)
	}

	mode, err := store.JournalMode(ctx)
	if err != nil || mode != "wal" {
		t.Fatalf("JournalMode = (%q, %v), want (\"wal\", nil)", mode, err)
	}
	busyTimeout, err := store.BusyTimeoutMS(ctx)
	if err != nil || busyTimeout != 5000 {
		t.Fatalf("BusyTimeoutMS = (%d, %v), want (5000, nil)", busyTimeout, err)
	}

	if _, err := store.Get(ctx, "missing"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Get(missing) err = %v, want ErrJobNotFound", err)
	}
	if _, err := store.Get(ctx, "   "); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Get(empty) err = %v, want ErrJobNotFound", err)
	}
	if _, err := store.GetByIdempotencyKey(ctx, "missing-idem"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("GetByIdempotencyKey(missing) err = %v, want ErrJobNotFound", err)
	}
	if _, err := store.GetByIdempotencyKey(ctx, "  "); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("GetByIdempotencyKey(empty) err = %v, want ErrJobNotFound", err)
	}
	if err := store.Save(ctx, engine.Job{}); !errors.Is(err, engine.ErrInvalidJobID) {
		t.Fatalf("Save(empty ID) err = %v, want ErrInvalidJobID", err)
	}

	baseTime := time.Date(2026, 12, 17, 5, 0, 0, 123456789, time.UTC)

	job1 := engine.Job{
		ID: "job-1",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-1",
			Kind:           domain.MediaVideo,
			Model:          "seedance-2",
			Prompt:         "misty peaks at dawn",
			AspectRatio:    "16:9",
			Resolution:     "1280x720",
			DurationSec:    5,
			ReferenceIDs:   []string{"asset-a", "asset-b"},
			RouteMode:      domain.RouteSmartFast,
			AllowRelax:     true,
			Extra:          map[string]string{"seed": "42"},
		},
		Phase:           domain.PhaseQueued,
		CreatedAt:       baseTime,
		UpdatedAt:       baseTime,
		SubmitAttempted: false,
	}

	if err := store.Save(ctx, job1); err != nil {
		t.Fatalf("Save initial job1: %v", err)
	}

	got1, err := store.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("Get(job-1): %v", err)
	}
	if !reflect.DeepEqual(got1, job1) {
		t.Fatalf("Get(job-1) mismatch:\ngot:  %#v\nwant: %#v", got1, job1)
	}

	// Upsert same job ID through PhaseCommitted -> PhaseRunning with Receipt & SubmitAttempted.
	job1.Phase = domain.PhaseRunning
	job1.Provider = "dreamina"
	job1.AccountID = "acc-dreamina-1"
	job1.BucketKind = domain.BucketMonthlySub
	job1.ReservationID = "res-001"
	job1.SubmitAttempted = true
	job1.Receipt = &adapter.UpstreamReceipt{
		Provider:      "dreamina",
		AccountID:     "acc-dreamina-1",
		UpstreamJobID: "up-dreamina-99",
	}
	job1.Progress = 65
	job1.Attempts = []engine.Attempt{
		{
			Provider:      "dreamina",
			AccountID:     "acc-dreamina-1",
			BucketKind:    domain.BucketMonthlySub,
			ReservationID: "res-001",
			Stage:         "running",
			StartedAt:     baseTime.Add(10 * time.Millisecond),
		},
	}
	job1.UpdatedAt = baseTime.Add(2 * time.Second)

	if err := store.Save(ctx, job1); err != nil {
		t.Fatalf("Save updated job1: %v", err)
	}

	byIdem, err := store.GetByIdempotencyKey(ctx, "idem-1")
	if err != nil {
		t.Fatalf("GetByIdempotencyKey(idem-1): %v", err)
	}
	if !reflect.DeepEqual(byIdem, job1) {
		t.Fatalf("GetByIdempotencyKey(idem-1) mismatch:\ngot:  %#v\nwant: %#v", byIdem, job1)
	}

	// Secret redaction check on ErrorCode, ErrorText, and Attempt.Error, verified on disk!
	rawBearer := "secretLiveBearerToken778899"
	rawAPIKey := "sk-live- rawSecretOpenAIKey123456"
	rawQueryToken := "ya29.a0AfH6SMB_RAW_OAUTH_SECRET"

	jobFailed := engine.Job{
		ID: "job-failed-secret",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-failed",
			Kind:           domain.MediaImage,
			Prompt:         "redaction test",
		},
		Phase:     domain.PhaseFailed,
		ErrorCode: "auth_error token=" + rawQueryToken,
		ErrorText: "upstream 401 Authorization: Bearer " + rawBearer + " key=sk-proj-SuperSecretKey987654321",
		Attempts: []engine.Attempt{
			{
				Provider:   "libtv",
				AccountID:  "acc-lib",
				BucketKind: domain.BucketDailyFree,
				Stage:      "prepare",
				Error:      `{"access_token":"` + rawQueryToken + `","api_key":"` + rawAPIKey + `"}`,
				StartedAt:  baseTime.Add(time.Second),
				FinishedAt: baseTime.Add(2 * time.Second),
			},
		},
		CreatedAt: baseTime.Add(time.Second),
		UpdatedAt: baseTime.Add(2 * time.Second),
	}
	if err := store.Save(ctx, jobFailed); err != nil {
		t.Fatalf("Save jobFailed: %v", err)
	}

	jobSucceeded := engine.Job{
		ID: "job-succeeded",
		Spec: domain.JobSpec{
			IdempotencyKey: "idem-succeeded",
			Kind:           domain.MediaImage,
			Prompt:         "lotus pond",
		},
		Phase:           domain.PhaseSucceeded,
		Provider:        "payg",
		AccountID:       "acc-payg",
		BucketKind:      domain.BucketPaygCash,
		SubmitAttempted: true,
		Progress:        100,
		MediaURLs:       []string{"/v1/media/assets/sha256_abc.png"},
		CreditCost:      2.5,
		CreatedAt:       baseTime.Add(500 * time.Millisecond),
		UpdatedAt:       baseTime.Add(3 * time.Second),
	}
	if err := store.Save(ctx, jobSucceeded); err != nil {
		t.Fatalf("Save jobSucceeded: %v", err)
	}

	jobCanceled := engine.Job{
		ID: "job-canceled",
		Spec: domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "empty idem key allowed multiple times",
		},
		Phase:     domain.PhaseCanceled,
		ErrorCode: "job_canceled",
		ErrorText: "job canceled",
		CreatedAt: baseTime.Add(600 * time.Millisecond),
		UpdatedAt: baseTime.Add(700 * time.Millisecond),
	}
	if err := store.Save(ctx, jobCanceled); err != nil {
		t.Fatalf("Save jobCanceled: %v", err)
	}

	jobPreparingEarly := engine.Job{
		ID: "job-preparing-early",
		Spec: domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "second empty idem key",
		},
		Phase:           domain.PhasePreparing,
		Provider:        "dreamina",
		AccountID:       "acc-dreamina-2",
		ReservationID:   "res-early",
		SubmitAttempted: false,
		CreatedAt:       baseTime.Add(-1 * time.Second),
		UpdatedAt:       baseTime,
	}
	if err := store.Save(ctx, jobPreparingEarly); err != nil {
		t.Fatalf("Save jobPreparingEarly: %v", err)
	}

	nonTerm, err := store.ListNonTerminal(ctx)
	if err != nil {
		t.Fatalf("ListNonTerminal: %v", err)
	}
	if len(nonTerm) != 2 || nonTerm[0].ID != "job-preparing-early" || nonTerm[1].ID != "job-1" {
		t.Fatalf("ListNonTerminal got %d jobs (%v), want [job-preparing-early, job-1]", len(nonTerm), []string{
			func() string {
				if len(nonTerm) > 0 {
					return nonTerm[0].ID
				}
				return ""
			}(),
			func() string {
				if len(nonTerm) > 1 {
					return nonTerm[1].ID
				}
				return ""
			}(),
		})
	}

	if err := store.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("Idempotent second Close: %v", err)
	}
	if _, err := store.Get(ctx, "job-1"); !errors.Is(err, engine.ErrJobStoreClosed) {
		t.Fatalf("Get after Close err = %v, want ErrJobStoreClosed", err)
	}

	// Verify raw SQLite bytes on disk contain zero plaintext secrets.
	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open raw sqlite: %v", err)
	}
	var rawCode, rawText, rawAttempts string
	if err := rawDB.QueryRowContext(ctx, `SELECT error_code, error_text, attempts_json FROM engine_jobs WHERE id = ?`, "job-failed-secret").
		Scan(&rawCode, &rawText, &rawAttempts); err != nil {
		_ = rawDB.Close()
		t.Fatalf("query raw engine_jobs row: %v", err)
	}
	_ = rawDB.Close()

	combinedDisk := rawCode + "\n" + rawText + "\n" + rawAttempts
	for _, secret := range []string{rawBearer, "SuperSecretKey987654321", rawQueryToken, "rawSecretOpenAIKey123456"} {
		if strings.Contains(combinedDisk, secret) {
			t.Fatalf("raw secret %q persisted to SQLite engine_jobs table: %s", secret, combinedDisk)
		}
	}
	for _, fName := range []string{dbPath, dbPath + "-wal"} {
		if data, readErr := os.ReadFile(fName); readErr == nil {
			text := string(data)
			for _, secret := range []string{rawBearer, "SuperSecretKey987654321", rawQueryToken, "rawSecretOpenAIKey123456"} {
				if strings.Contains(text, secret) {
					t.Fatalf("raw secret %q found in SQLite file %s", secret, fName)
				}
			}
		}
	}

	// Reopen SQLiteJobStore and verify full durability + coexistence with SQLiteLedger on same difflo.db.
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger on shared dbPath: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()

	reopened, err := engine.NewSQLiteJobStore(dbPath)
	if err != nil {
		t.Fatalf("reopen NewSQLiteJobStore: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	reopenedJob1, err := reopened.Get(ctx, "job-1")
	if err != nil {
		t.Fatalf("reopened Get(job-1): %v", err)
	}
	if !reflect.DeepEqual(reopenedJob1, job1) {
		t.Fatalf("reopened job1 mismatch:\ngot:  %#v\nwant: %#v", reopenedJob1, job1)
	}

	reopenedSucceeded, err := reopened.GetByIdempotencyKey(ctx, "idem-succeeded")
	if err != nil {
		t.Fatalf("reopened GetByIdempotencyKey(idem-succeeded): %v", err)
	}
	if !reflect.DeepEqual(reopenedSucceeded, jobSucceeded) {
		t.Fatalf("reopened jobSucceeded mismatch:\ngot:  %#v\nwant: %#v", reopenedSucceeded, jobSucceeded)
	}

	// Concurrent writes to SQLiteLedger and SQLiteJobStore sharing the same difflo.db file.
	if err := sqlLedger.UpsertAccount(ctx, makeTestAccount("acc-shared", "dreamina", 1, domain.BucketMonthlySub, 500)); err != nil {
		t.Fatalf("sqlLedger.UpsertAccount: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(2)
		go func(idx int) {
			defer wg.Done()
			res, acqErr := sqlLedger.AcquireSlot(ctx, "acc-shared", domain.BucketMonthlySub, 1, time.Minute)
			if acqErr == nil {
				_ = sqlLedger.Commit(ctx, res.ID, 1)
			}
		}(i)
		go func(idx int) {
			defer wg.Done()
			id := "job-conc-" + string(rune('a'+idx))
			if sErr := reopened.Save(ctx, engine.Job{
				ID:        id,
				Spec:      domain.JobSpec{IdempotencyKey: "idem-conc-" + id, Kind: domain.MediaImage, Prompt: "coexist"},
				Phase:     domain.PhaseSucceeded,
				Progress:  100,
				CreatedAt: baseTime,
				UpdatedAt: baseTime,
			}); sErr != nil {
				t.Errorf("concurrent Save(%s) failed: %v", id, sErr)
			}
		}(i)
	}
	wg.Wait()
}
