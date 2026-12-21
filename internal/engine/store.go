package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	_ "modernc.org/sqlite"
)

const sqliteBusyTimeoutMS = 5000

const sqliteJobsSchemaDDL = `
CREATE TABLE IF NOT EXISTS engine_jobs (
	id TEXT PRIMARY KEY,
	idempotency_key TEXT NOT NULL,
	spec_json TEXT NOT NULL,
	phase TEXT NOT NULL,
	provider TEXT NOT NULL,
	account_id TEXT NOT NULL,
	bucket_kind TEXT NOT NULL,
	reservation_id TEXT NOT NULL,
	submit_attempted INTEGER NOT NULL DEFAULT 0,
	receipt_json TEXT,
	progress INTEGER NOT NULL,
	media_urls_json TEXT NOT NULL,
	error_code TEXT NOT NULL,
	error_text TEXT NOT NULL,
	credit_cost REAL NOT NULL,
	accounting_json TEXT,
	attempts_json TEXT NOT NULL,
	created_at_sec INTEGER,
	created_at_nsec INTEGER,
	updated_at_sec INTEGER,
	updated_at_nsec INTEGER
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_engine_jobs_idempotency_key
	ON engine_jobs(idempotency_key) WHERE idempotency_key <> '';

CREATE INDEX IF NOT EXISTS idx_engine_jobs_phase_created
	ON engine_jobs(phase, created_at_sec, created_at_nsec, id);
`

type JobStore interface {
	Save(ctx context.Context, job Job) error
	Get(ctx context.Context, jobID string) (Job, error)
	GetByIdempotencyKey(ctx context.Context, key string) (Job, error)
	ListNonTerminal(ctx context.Context) ([]Job, error)
	Close() error
}

type SQLiteJobStore struct {
	mu     sync.Mutex
	db     *sql.DB
	closed bool
}

func NewSQLiteJobStore(pathOrDSN string) (*SQLiteJobStore, error) {
	dsn, err := prepareSQLiteJobStoreDSN(pathOrDSN)
	if err != nil {
		return nil, err
	}

	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("engine: open sqlite job store: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	s := &SQLiteJobStore{db: db}
	if err := s.initialize(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func prepareSQLiteJobStoreDSN(raw string) (string, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", fmt.Errorf("%w: path or DSN must not be empty", ErrInvalidJobStoreDSN)
	}

	pragmaQuery := fmt.Sprintf(
		"_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)",
		sqliteBusyTimeoutMS,
	)

	if cleaned == ":memory:" {
		return ":memory:?" + pragmaQuery, nil
	}

	if strings.HasPrefix(cleaned, "file:") {
		target := strings.TrimPrefix(cleaned, "file:")
		if idx := strings.IndexByte(target, '?'); idx >= 0 {
			target = target[:idx]
		}
		if strings.TrimSpace(target) == "" {
			return "", fmt.Errorf("%w: file URI path must not be empty", ErrInvalidJobStoreDSN)
		}
		sep := "?"
		if strings.Contains(cleaned, "?") {
			sep = "&"
		}
		return cleaned + sep + pragmaQuery, nil
	}

	basePath := cleaned
	queryPart := ""
	if idx := strings.IndexByte(cleaned, '?'); idx >= 0 {
		basePath = cleaned[:idx]
		queryPart = cleaned[idx+1:]
	}
	if strings.TrimSpace(basePath) == "" {
		return "", fmt.Errorf("%w: file path must not be empty", ErrInvalidJobStoreDSN)
	}
	absPath, err := filepath.Abs(basePath)
	if err != nil {
		return "", fmt.Errorf("engine: resolve sqlite path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return "", fmt.Errorf("engine: create sqlite directory: %w", err)
	}
	if queryPart != "" {
		return absPath + "?" + queryPart + "&" + pragmaQuery, nil
	}
	return absPath + "?" + pragmaQuery, nil
}

func (s *SQLiteJobStore) initialize(ctx context.Context) error {
	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d;", sqliteBusyTimeoutMS),
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
	}
	for _, stmt := range pragmas {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("engine: apply sqlite pragma %q: %w", stmt, err)
		}
	}
	if _, err := s.db.ExecContext(ctx, sqliteJobsSchemaDDL); err != nil {
		return fmt.Errorf("engine: migrate engine_jobs schema: %w", err)
	}
	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var exists bool
		if err := conn.QueryRowContext(ctx, `SELECT EXISTS(
			SELECT 1 FROM pragma_table_info('engine_jobs') WHERE name='accounting_json')`).Scan(&exists); err != nil {
			return fmt.Errorf("engine: inspect accounting_json: %w", err)
		}
		if exists {
			return nil
		}
		if _, err := conn.ExecContext(ctx, `ALTER TABLE engine_jobs ADD COLUMN accounting_json TEXT`); err != nil {
			return fmt.Errorf("engine: add accounting_json column: %w", err)
		}
		return nil
	})
}

func (s *SQLiteJobStore) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.db.Close()
}

func (s *SQLiteJobStore) JournalMode(ctx context.Context) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", ErrJobStoreClosed
	}
	var mode string
	if err := s.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&mode); err != nil {
		return "", err
	}
	return strings.ToLower(mode), nil
}

func (s *SQLiteJobStore) BusyTimeoutMS(ctx context.Context) (int, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return 0, ErrJobStoreClosed
	}
	var timeout int
	if err := s.db.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&timeout); err != nil {
		return 0, err
	}
	return timeout, nil
}

func (s *SQLiteJobStore) Save(ctx context.Context, job Job) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if s == nil {
		return ErrJobStoreClosed
	}

	jobID := strings.TrimSpace(job.ID)
	if jobID == "" {
		return ErrInvalidJobID
	}

	sanitized := sanitizeJobForStorage(job)
	sanitized.ID = jobID
	idemKey := strings.TrimSpace(sanitized.Spec.IdempotencyKey)
	sanitized.Spec.IdempotencyKey = idemKey

	specBytes, err := json.Marshal(sanitized.Spec)
	if err != nil {
		return fmt.Errorf("engine: marshal job spec: %w", err)
	}

	var receiptJSON sql.NullString
	if sanitized.Receipt != nil {
		rawReceipt, mErr := json.Marshal(sanitized.Receipt)
		if mErr != nil {
			return fmt.Errorf("engine: marshal receipt: %w", mErr)
		}
		receiptJSON = sql.NullString{String: string(rawReceipt), Valid: true}
	}

	var accountingJSON sql.NullString
	if sanitized.Accounting != nil {
		rawAccounting, mErr := json.Marshal(sanitized.Accounting)
		if mErr != nil {
			return fmt.Errorf("engine: marshal accounting: %w", mErr)
		}
		accountingJSON = sql.NullString{String: string(rawAccounting), Valid: true}
	}

	mediaURLs := sanitized.MediaURLs
	if mediaURLs == nil {
		mediaURLs = []string{}
	}
	mediaBytes, err := json.Marshal(mediaURLs)
	if err != nil {
		return fmt.Errorf("engine: marshal media_urls: %w", err)
	}

	attempts := sanitized.Attempts
	if attempts == nil {
		attempts = []Attempt{}
	}
	attemptsBytes, err := json.Marshal(attempts)
	if err != nil {
		return fmt.Errorf("engine: marshal attempts: %w", err)
	}

	createdSec, createdNsec := encodeNullableTime(sanitized.CreatedAt)
	updatedSec, updatedNsec := encodeNullableTime(sanitized.UpdatedAt)
	submitAttempted := 0
	if sanitized.SubmitAttempted {
		submitAttempted = 1
	}

	return s.withImmediateTx(ctx, func(conn *sql.Conn) error {
		_, execErr := conn.ExecContext(
			ctx,
			`INSERT INTO engine_jobs (
				id, idempotency_key, spec_json, phase, provider, account_id, bucket_kind,
				reservation_id, submit_attempted, receipt_json, progress, media_urls_json,
				error_code, error_text, credit_cost, accounting_json, attempts_json,
				created_at_sec, created_at_nsec, updated_at_sec, updated_at_nsec
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				idempotency_key = excluded.idempotency_key,
				spec_json = excluded.spec_json,
				phase = excluded.phase,
				provider = excluded.provider,
				account_id = excluded.account_id,
				bucket_kind = excluded.bucket_kind,
				reservation_id = excluded.reservation_id,
				submit_attempted = excluded.submit_attempted,
				receipt_json = excluded.receipt_json,
				progress = excluded.progress,
				media_urls_json = excluded.media_urls_json,
				error_code = excluded.error_code,
				error_text = excluded.error_text,
				credit_cost = excluded.credit_cost,
				accounting_json = excluded.accounting_json,
				attempts_json = excluded.attempts_json,
				created_at_sec = excluded.created_at_sec,
				created_at_nsec = excluded.created_at_nsec,
				updated_at_sec = excluded.updated_at_sec,
				updated_at_nsec = excluded.updated_at_nsec`,
			sanitized.ID,
			idemKey,
			string(specBytes),
			string(sanitized.Phase),
			sanitized.Provider,
			sanitized.AccountID,
			string(sanitized.BucketKind),
			sanitized.ReservationID,
			submitAttempted,
			receiptJSON,
			clampProgress(sanitized.Progress),
			string(mediaBytes),
			sanitized.ErrorCode,
			sanitized.ErrorText,
			sanitized.CreditCost,
			accountingJSON,
			string(attemptsBytes),
			createdSec,
			createdNsec,
			updatedSec,
			updatedNsec,
		)
		if execErr != nil {
			return fmt.Errorf("engine: upsert job %q: %w", sanitized.ID, execErr)
		}
		return nil
	})
}

func (s *SQLiteJobStore) Get(ctx context.Context, jobID string) (Job, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if s == nil {
		return Job{}, ErrJobStoreClosed
	}
	trimmed := strings.TrimSpace(jobID)
	if trimmed == "" {
		return Job{}, ErrJobNotFound
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Job{}, ErrJobStoreClosed
	}

	row := s.db.QueryRowContext(ctx, selectEngineJobColumns+` WHERE id = ?`, trimmed)
	job, err := scanEngineJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, ErrJobNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("engine: get job %q: %w", trimmed, err)
	}
	return job, nil
}

func (s *SQLiteJobStore) GetByIdempotencyKey(ctx context.Context, key string) (Job, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return Job{}, err
	}
	if s == nil {
		return Job{}, ErrJobStoreClosed
	}
	trimmed := strings.TrimSpace(key)
	if trimmed == "" {
		return Job{}, ErrJobNotFound
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return Job{}, ErrJobStoreClosed
	}

	row := s.db.QueryRowContext(ctx, selectEngineJobColumns+` WHERE idempotency_key = ?`, trimmed)
	job, err := scanEngineJob(row)
	if errors.Is(err, sql.ErrNoRows) {
		return Job{}, ErrJobNotFound
	}
	if err != nil {
		return Job{}, fmt.Errorf("engine: get job by idempotency key: %w", err)
	}
	return job, nil
}

func (s *SQLiteJobStore) ListNonTerminal(ctx context.Context) ([]Job, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s == nil {
		return nil, ErrJobStoreClosed
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrJobStoreClosed
	}

	rows, err := s.db.QueryContext(
		ctx,
		selectEngineJobColumns+`
		 WHERE phase NOT IN (?, ?, ?)
		 ORDER BY created_at_sec ASC, created_at_nsec ASC, id ASC`,
		string(domain.PhaseSucceeded),
		string(domain.PhaseFailed),
		string(domain.PhaseCanceled),
	)
	if err != nil {
		return nil, fmt.Errorf("engine: list non-terminal jobs: %w", err)
	}
	defer func() {
		_ = rows.Close()
	}()

	var jobs []Job
	for rows.Next() {
		job, scanErr := scanEngineJob(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("engine: scan non-terminal job: %w", scanErr)
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("engine: iterate non-terminal jobs: %w", err)
	}
	return jobs, nil
}

func (s *SQLiteJobStore) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrJobStoreClosed
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("engine: acquire sqlite conn: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("engine: begin immediate transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			if _, rbErr := conn.ExecContext(context.Background(), "ROLLBACK"); rbErr != nil {
				_ = conn.Raw(func(any) error { return driver.ErrBadConn })
			}
		}
	}()

	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("engine: commit transaction: %w", err)
	}
	committed = true
	return nil
}

const selectEngineJobColumns = `
SELECT id, idempotency_key, spec_json, phase, provider, account_id, bucket_kind,
       reservation_id, submit_attempted, receipt_json, progress, media_urls_json,
       error_code, error_text, credit_cost, accounting_json, attempts_json,
       created_at_sec, created_at_nsec, updated_at_sec, updated_at_nsec
FROM engine_jobs`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanEngineJob(scanner rowScanner) (Job, error) {
	var (
		job             Job
		idemKey         string
		specJSON        string
		phaseStr        string
		bucketKindStr   string
		submitAttempted int
		receiptJSON     sql.NullString
		accountingJSON  sql.NullString
		mediaURLsJSON   string
		attemptsJSON    string
		createdSec      sql.NullInt64
		createdNsec     sql.NullInt64
		updatedSec      sql.NullInt64
		updatedNsec     sql.NullInt64
	)

	err := scanner.Scan(
		&job.ID,
		&idemKey,
		&specJSON,
		&phaseStr,
		&job.Provider,
		&job.AccountID,
		&bucketKindStr,
		&job.ReservationID,
		&submitAttempted,
		&receiptJSON,
		&job.Progress,
		&mediaURLsJSON,
		&job.ErrorCode,
		&job.ErrorText,
		&job.CreditCost,
		&accountingJSON,
		&attemptsJSON,
		&createdSec,
		&createdNsec,
		&updatedSec,
		&updatedNsec,
	)
	if err != nil {
		return Job{}, err
	}

	if err := json.Unmarshal([]byte(specJSON), &job.Spec); err != nil {
		return Job{}, fmt.Errorf("unmarshal spec_json: %w", err)
	}
	if idemKey != "" && job.Spec.IdempotencyKey == "" {
		job.Spec.IdempotencyKey = idemKey
	}
	job.Phase = domain.JobPhase(phaseStr)
	job.BucketKind = domain.BucketKind(bucketKindStr)
	job.SubmitAttempted = submitAttempted != 0

	if receiptJSON.Valid && strings.TrimSpace(receiptJSON.String) != "" {
		var receipt adapter.UpstreamReceipt
		if err := json.Unmarshal([]byte(receiptJSON.String), &receipt); err != nil {
			return Job{}, fmt.Errorf("unmarshal receipt_json: %w", err)
		}
		job.Receipt = &receipt
	}

	if accountingJSON.Valid && strings.TrimSpace(accountingJSON.String) != "" {
		var accounting domain.CreditAccounting
		if err := json.Unmarshal([]byte(accountingJSON.String), &accounting); err != nil {
			return Job{}, fmt.Errorf("unmarshal accounting_json: %w", err)
		}
		job.Accounting = &accounting
	}

	if strings.TrimSpace(mediaURLsJSON) != "" {
		var urls []string
		if err := json.Unmarshal([]byte(mediaURLsJSON), &urls); err != nil {
			return Job{}, fmt.Errorf("unmarshal media_urls_json: %w", err)
		}
		if len(urls) > 0 {
			job.MediaURLs = urls
		}
	}

	if strings.TrimSpace(attemptsJSON) != "" {
		var attempts []Attempt
		if err := json.Unmarshal([]byte(attemptsJSON), &attempts); err != nil {
			return Job{}, fmt.Errorf("unmarshal attempts_json: %w", err)
		}
		if len(attempts) > 0 {
			job.Attempts = attempts
		}
	}

	job.CreatedAt = decodeNullableTime(createdSec, createdNsec)
	job.UpdatedAt = decodeNullableTime(updatedSec, updatedNsec)
	job.ErrorCode = sanitizeErrorText(job.ErrorCode)
	job.ErrorText = sanitizeErrorText(job.ErrorText)
	for i := range job.Attempts {
		job.Attempts[i].Error = sanitizeErrorText(job.Attempts[i].Error)
	}
	return cloneJob(job), nil
}

func sanitizeJobForStorage(src Job) Job {
	dst := cloneJob(src)
	dst.ErrorCode = sanitizeErrorText(dst.ErrorCode)
	dst.ErrorText = sanitizeErrorText(dst.ErrorText)
	for i := range dst.Attempts {
		dst.Attempts[i].Error = sanitizeErrorText(dst.Attempts[i].Error)
	}
	return dst
}

func encodeNullableTime(t time.Time) (sql.NullInt64, sql.NullInt64) {
	if t.IsZero() {
		return sql.NullInt64{}, sql.NullInt64{}
	}
	utc := t.UTC()
	return sql.NullInt64{Int64: utc.Unix(), Valid: true},
		sql.NullInt64{Int64: int64(utc.Nanosecond()), Valid: true}
}

func decodeNullableTime(sec, nsec sql.NullInt64) time.Time {
	if !sec.Valid {
		return time.Time{}
	}
	return time.Unix(sec.Int64, nsec.Int64).UTC()
}

var _ JobStore = (*SQLiteJobStore)(nil)
