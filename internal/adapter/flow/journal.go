package flow

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

// JournalState 表示单次 Flow 提交日志的状态。
type JournalState string

const (
	JournalInFlight  JournalState = "in_flight"
	JournalCompleted JournalState = "completed"
	JournalFailed    JournalState = "failed"
	JournalUncertain JournalState = "uncertain"

	journalWriteTimeout = 5 * time.Second
)

var (
	ErrAlreadyRecorded = errors.New("flow: submission already recorded, reconcile on original account")
	ErrJournalAffinity = fmt.Errorf("flow: submission belongs to another account: %w", adapter.ErrReceiptIdentity)
	ErrJournalNotFound = errors.New("flow: submission record not found")
	ErrJournalConflict = errors.New("flow: invalid or stale submission transition")
)

const flowProjectsSchema = `
CREATE TABLE IF NOT EXISTS flow_projects (
	account_id TEXT PRIMARY KEY,
	project_id TEXT NOT NULL,
	created_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL
) WITHOUT ROWID`

const flowSubmitJournalSchema = `
CREATE TABLE IF NOT EXISTS flow_submit_journal (
	idem_hash BLOB PRIMARY KEY CHECK(length(idem_hash) = 32),
	account_id TEXT NOT NULL,
	idempotency_key TEXT NOT NULL,
	job_id TEXT NOT NULL UNIQUE,
	project_id TEXT NOT NULL DEFAULT '',
	model TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('in_flight', 'completed', 'failed', 'uncertain')),
	media_urls_json TEXT NOT NULL DEFAULT '[]',
	error_code TEXT NOT NULL DEFAULT '',
	error_text TEXT NOT NULL DEFAULT '',
	created_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL
) WITHOUT ROWID`

const flowRefMediaCacheSchema = `
CREATE TABLE IF NOT EXISTS flow_ref_media_cache (
	account_id TEXT NOT NULL,
	project_id TEXT NOT NULL,
	asset_sha256 TEXT NOT NULL,
	media_id TEXT NOT NULL,
	created_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL,
	PRIMARY KEY (account_id, project_id, asset_sha256)
) WITHOUT ROWID`

// JournalRecord 保存单条 Flow 提交日志记录。
type JournalRecord struct {
	AccountID      string
	IdempotencyKey string
	JobID          string
	ProjectID      string
	Model          string
	State          JournalState
	MediaURLs      []string
	ErrorCode      string
	ErrorText      string
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// Journal 负责 Flow 账号项目映射与提交日志的 SQLite 持久化。
type Journal struct {
	db *sql.DB
}

// OpenJournal 打开共享 SQLite 数据库并初始化 flow_projects 与 flow_submit_journal 表。
func OpenJournal(ctx context.Context, path string) (*Journal, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("flow: missing journal path")
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	dsn := path + sep + "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("flow: open journal db: %w", err)
	}
	db.SetMaxOpenConns(1)

	if err := migrateFlowJournal(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("flow: migrate journal: %w", err), db.Close())
	}
	return &Journal{db: db}, nil
}

func migrateFlowJournal(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx, flowProjectsSchema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, flowSubmitJournalSchema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, flowRequestLogsSchema); err != nil {
		return err
	}
	if err := ensureFlowRequestLogCaptchaRetriesColumn(ctx, tx); err != nil {
		return err
	}
	if err := ensureFlowRequestLogColumn(ctx, tx, "provider", "TEXT NOT NULL DEFAULT 'flow'"); err != nil {
		return err
	}
	if err := ensureFlowRequestLogColumn(ctx, tx, "region", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, flowRequestLogsIndexSchema); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, flowRefMediaCacheSchema); err != nil {
		return err
	}
	return tx.Commit()
}

func ensureFlowRequestLogCaptchaRetriesColumn(ctx context.Context, tx *sql.Tx) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(flow_request_logs)`)
	if err != nil {
		return err
	}
	hasColumn := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if scanErr := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); scanErr != nil {
			_ = rows.Close()
			return scanErr
		}
		if strings.EqualFold(strings.TrimSpace(name), "captcha_retries") {
			hasColumn = true
			break
		}
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if hasColumn {
		return nil
	}
	_, err = tx.ExecContext(ctx, `ALTER TABLE flow_request_logs ADD COLUMN captcha_retries INTEGER NOT NULL DEFAULT 0`)
	return err
}

// Close 关闭 SQLite 数据库连接。
func (j *Journal) Close() error {
	if j == nil || j.db == nil {
		return nil
	}
	return j.db.Close()
}

// GetProjectID 读取指定 Flow 账号已持久化的默认项目编号。
func (j *Journal) GetProjectID(ctx context.Context, accountID string) (string, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	if cleanAccount == "" {
		return "", false, fmt.Errorf("%w: account_id must not be empty", ErrInvalidParameter)
	}
	var projectID string
	err := j.db.QueryRowContext(ctx, `SELECT project_id FROM flow_projects WHERE account_id=?`, cleanAccount).Scan(&projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	return projectID, true, nil
}

// SaveProjectID 幂等保存账号的单个 Flow 项目编号：若已存在则保留原值，并返回最终持久化的项目编号。
func (j *Journal) SaveProjectID(ctx context.Context, accountID, projectID string) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanProject := strings.TrimSpace(projectID)
	if cleanAccount == "" || cleanProject == "" {
		return "", fmt.Errorf("%w: account_id and project_id must not be empty", ErrInvalidParameter)
	}

	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	now := time.Now().UnixMilli()
	tx, err := j.db.BeginTx(writeCtx, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(writeCtx, `
		INSERT INTO flow_projects (account_id, project_id, created_ms, updated_ms)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(account_id) DO NOTHING`,
		cleanAccount, cleanProject, now, now); err != nil {
		return "", err
	}

	var persisted string
	if err := tx.QueryRowContext(writeCtx, `SELECT project_id FROM flow_projects WHERE account_id=?`, cleanAccount).Scan(&persisted); err != nil {
		return "", err
	}
	if err := tx.Commit(); err != nil {
		return "", err
	}
	return persisted, nil
}

// ClaimInFlight 在发送生图 RPC 之前以幂等键独占提交日志记录；若已存在则返回 ErrAlreadyRecorded。
func (j *Journal) ClaimInFlight(ctx context.Context, accountID, idemKey, jobID, projectID, model string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanIdem := strings.TrimSpace(idemKey)
	cleanJob := strings.TrimSpace(jobID)
	cleanProject := strings.TrimSpace(projectID)
	cleanModel := strings.TrimSpace(model)
	if cleanAccount == "" || cleanIdem == "" || cleanJob == "" || cleanModel == "" {
		return fmt.Errorf("%w: account_id, idempotency_key, job_id, and model are required", ErrInvalidParameter)
	}

	hash := idemKeyHash(cleanIdem)
	now := time.Now().UnixMilli()

	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, `
		INSERT INTO flow_submit_journal
			(idem_hash, account_id, idempotency_key, job_id, project_id, model, state, created_ms, updated_ms)
		VALUES (?, ?, ?, ?, ?, ?, 'in_flight', ?, ?)
		ON CONFLICT(idem_hash) DO NOTHING`,
		hash[:], cleanAccount, cleanIdem, cleanJob, cleanProject, cleanModel, now, now)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrAlreadyRecorded
	}
	return tx.Commit()
}

// MarkCompleted 将已出图的提交记录原子更新为 completed，不受调用方取消影响。
func (j *Journal) MarkCompleted(ctx context.Context, idemKey, jobID string, mediaURLs []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanIdem := strings.TrimSpace(idemKey)
	cleanJob := strings.TrimSpace(jobID)
	if cleanIdem == "" || cleanJob == "" {
		return fmt.Errorf("%w: idempotency_key and job_id are required", ErrInvalidParameter)
	}

	urls := slices.Clone(mediaURLs)
	if urls == nil {
		urls = []string{}
	}
	encodedURLs, err := json.Marshal(urls)
	if err != nil {
		return fmt.Errorf("flow: encode media urls: %w", err)
	}

	hash := idemKeyHash(cleanIdem)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	return j.execTransition(writeCtx, `
		UPDATE flow_submit_journal
		SET state='completed', media_urls_json=?, error_code='', error_text='', updated_ms=?
		WHERE idem_hash=? AND job_id=? AND state IN ('in_flight', 'uncertain')`,
		string(encodedURLs), time.Now().UnixMilli(), hash[:], cleanJob)
}

// MarkFailed 将上游明确拒绝的提交记录原子更新为 failed，不受调用方取消影响。
func (j *Journal) MarkFailed(ctx context.Context, idemKey, jobID, errCode, errText string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanIdem := strings.TrimSpace(idemKey)
	cleanJob := strings.TrimSpace(jobID)
	if cleanIdem == "" || cleanJob == "" {
		return fmt.Errorf("%w: idempotency_key and job_id are required", ErrInvalidParameter)
	}

	hash := idemKeyHash(cleanIdem)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	return j.execTransition(writeCtx, `
		UPDATE flow_submit_journal
		SET state='failed', error_code=?, error_text=?, updated_ms=?
		WHERE idem_hash=? AND job_id=? AND state IN ('in_flight', 'uncertain')`,
		strings.TrimSpace(errCode), strings.TrimSpace(errText), time.Now().UnixMilli(), hash[:], cleanJob)
}

// MarkUncertain 将发包后超时或状态不明的提交记录原子更新为 uncertain，不受调用方取消影响。
func (j *Journal) MarkUncertain(ctx context.Context, idemKey, jobID, errText string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanIdem := strings.TrimSpace(idemKey)
	cleanJob := strings.TrimSpace(jobID)
	if cleanIdem == "" || cleanJob == "" {
		return fmt.Errorf("%w: idempotency_key and job_id are required", ErrInvalidParameter)
	}

	hash := idemKeyHash(cleanIdem)
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), journalWriteTimeout)
	defer cancel()

	return j.execTransition(writeCtx, `
		UPDATE flow_submit_journal
		SET state='uncertain', error_code='submit_uncertain', error_text=?, updated_ms=?
		WHERE idem_hash=? AND job_id=? AND state='in_flight'`,
		strings.TrimSpace(errText), time.Now().UnixMilli(), hash[:], cleanJob)
}

func (j *Journal) execTransition(ctx context.Context, query string, args ...any) error {
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return ErrJournalConflict
	}
	return tx.Commit()
}

// LookupByIdempotencyKey 按幂等键查询提交日志并校验账号归属。
func (j *Journal) LookupByIdempotencyKey(ctx context.Context, accountID, idemKey string) (JournalRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanIdem := strings.TrimSpace(idemKey)
	if cleanAccount == "" || cleanIdem == "" {
		return JournalRecord{}, fmt.Errorf("%w: account_id and idempotency_key are required", ErrInvalidParameter)
	}
	hash := idemKeyHash(cleanIdem)
	return j.scanRecord(j.db.QueryRowContext(ctx, journalSelectColumns+` WHERE idem_hash=?`, hash[:]), cleanAccount)
}

// LookupByJobID 按本地任务编号查询提交日志并校验账号归属。
func (j *Journal) LookupByJobID(ctx context.Context, accountID, jobID string) (JournalRecord, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cleanAccount := strings.TrimSpace(accountID)
	cleanJob := strings.TrimSpace(jobID)
	if cleanAccount == "" || cleanJob == "" {
		return JournalRecord{}, fmt.Errorf("%w: account_id and job_id are required", ErrInvalidParameter)
	}
	return j.scanRecord(j.db.QueryRowContext(ctx, journalSelectColumns+` WHERE job_id=?`, cleanJob), cleanAccount)
}

const journalSelectColumns = `
SELECT account_id, idempotency_key, job_id, project_id, model, state,
       media_urls_json, error_code, error_text, created_ms, updated_ms
FROM flow_submit_journal`

func (j *Journal) scanRecord(row *sql.Row, expectedAccount string) (JournalRecord, error) {
	var (
		rec           JournalRecord
		mediaURLsJSON string
		createdMS     int64
		updatedMS     int64
	)
	err := row.Scan(
		&rec.AccountID,
		&rec.IdempotencyKey,
		&rec.JobID,
		&rec.ProjectID,
		&rec.Model,
		&rec.State,
		&mediaURLsJSON,
		&rec.ErrorCode,
		&rec.ErrorText,
		&createdMS,
		&updatedMS,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return JournalRecord{}, ErrJournalNotFound
	}
	if err != nil {
		return JournalRecord{}, err
	}
	if rec.AccountID != expectedAccount {
		return JournalRecord{}, ErrJournalAffinity
	}
	if mediaURLsJSON != "" {
		if err := json.Unmarshal([]byte(mediaURLsJSON), &rec.MediaURLs); err != nil {
			return JournalRecord{}, fmt.Errorf("flow: decode journal media urls: %w", err)
		}
	}
	rec.CreatedAt = time.UnixMilli(createdMS).UTC()
	rec.UpdatedAt = time.UnixMilli(updatedMS).UTC()
	return rec, nil
}

func idemKeyHash(idemKey string) [sha256.Size]byte {
	return sha256.Sum256([]byte(strings.TrimSpace(idemKey)))
}

func ensureFlowRequestLogColumn(ctx context.Context, tx *sql.Tx, column, decl string) error {
	rows, err := tx.QueryContext(ctx, `PRAGMA table_info(flow_request_logs)`)
	if err != nil {
		return err
	}
	hasColumn := false
	for rows.Next() {
		var (
			cid       int
			name      string
			colType   string
			notNull   int
			dfltValue sql.NullString
			pk        int
		)
		if err := rows.Scan(&cid, &name, &colType, &notNull, &dfltValue, &pk); err != nil {
			_ = rows.Close()
			return err
		}
		if name == column {
			hasColumn = true
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if hasColumn {
		return nil
	}
	_, err = tx.ExecContext(ctx, fmt.Sprintf("ALTER TABLE flow_request_logs ADD COLUMN %s %s", column, decl))
	return err
}
