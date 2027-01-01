package kling

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/google/uuid"
	_ "modernc.org/sqlite"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

type JournalState string

const (
	JournalInFlight        JournalState = "in_flight"
	JournalSubmitted       JournalState = "submitted"
	JournalUncertainLocked JournalState = "uncertain_locked"
)

var (
	ErrAlreadyRecorded = errors.New("kling: submission already recorded, reconcile on original account")
	ErrJournalAffinity = fmt.Errorf("kling: submission belongs to another region or account: %w", adapter.ErrReceiptIdentity)
	ErrJournalConflict = errors.New("kling: invalid or stale submission transition")
	ErrSubmitUncertain = fmt.Errorf("kling_submit_uncertain_no_receipt: %w", adapter.ErrSubmitUncertain)
)

type SubmitJournal struct {
	db *sql.DB
}

type JournalRecord struct {
	creditObservation
	BindingID    string
	State        JournalState
	TaskTraceID  uuid.UUID
	ToolName     string
	Model        string
	GenerationID string
	Credits      *float64
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// 仅首次写入者持有修改权。按幂等键跨账号去重，重启后通过原账号查询。
type Submission struct {
	journal      *SubmitJournal
	tool         string
	region       Region
	account      string
	binding      string
	hash         [sha256.Size]byte
	trace        uuid.UUID
	onInvalidate func()
}

func (s *Submission) TaskTraceID() uuid.UUID { return s.trace }

const journalSchema = `
CREATE TABLE IF NOT EXISTS kling_submit_journal (
	idem_hash BLOB PRIMARY KEY CHECK(length(idem_hash) = 32),
	region TEXT NOT NULL CHECK(region IN ('cn','global')),
	account_id TEXT NOT NULL,
	binding_id TEXT NOT NULL DEFAULT '',
	trace_id TEXT NOT NULL UNIQUE,
	tool TEXT NOT NULL,
	model TEXT NOT NULL,
	state TEXT NOT NULL CHECK(state IN ('in_flight','submitted','uncertain_locked')),
	generation_id TEXT NOT NULL DEFAULT '',
	credits REAL CHECK(credits >= 0),
	created_ms INTEGER NOT NULL,
	updated_ms INTEGER NOT NULL,
	CHECK ((state = 'submitted') = (generation_id <> '')),
	CHECK (credits IS NULL OR state = 'submitted')
) WITHOUT ROWID`

func OpenSubmitJournal(ctx context.Context, path string) (*SubmitJournal, error) {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil, errors.New("kling: missing journal path")
	}
	sep := "?"
	if strings.Contains(path, "?") {
		sep = "&"
	}
	// 每次重新建立数据库连接也必须保证提交回执写入磁盘。
	dsn := path + sep + "_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := migrateJournal(ctx, db); err != nil {
		return nil, errors.Join(fmt.Errorf("kling: open submit journal: %w", err), db.Close())
	}
	return &SubmitJournal{db: db}, nil
}

func migrateJournal(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, journalSchema); err != nil {
		return err
	}
	var bound bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM pragma_table_info('kling_submit_journal') WHERE name='binding_id')`).Scan(&bound); err != nil {
		return err
	}
	if !bound {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE kling_submit_journal ADD COLUMN binding_id TEXT NOT NULL DEFAULT ''`); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, observationSchema); err != nil {
		return err
	}
	return tx.Commit()
}

func (j *SubmitJournal) Close() error { return j.db.Close() }

func journalKey(region Region, account, key string) ([sha256.Size]byte, error) {
	if err := region.ValidateAccount(account); err != nil {
		return [sha256.Size]byte{}, err
	}
	return journalDigest(key)
}

func journalDigest(key string) ([sha256.Size]byte, error) {
	clean := strings.TrimSpace(key)
	if clean == "" {
		return [sha256.Size]byte{}, errors.New("kling: missing idempotency key")
	}
	return sha256.Sum256([]byte(clean)), nil
}

// RecordInFlight 在提交前独占本次请求。没有获得写入权的调用方只能查询原记录。
func (j *SubmitJournal) RecordInFlight(ctx context.Context, region Region, account, key, tool, model string) (*Submission, error) {
	trace, err := uuid.NewV7()
	if err != nil {
		return nil, err
	}
	return j.claim(ctx, region, account, key, tool, model, trace, "")
}

func (j *SubmitJournal) claim(ctx context.Context, region Region, account, key, tool, model string, trace uuid.UUID, binding string) (*Submission, error) {
	return j.claimWithBalance(ctx, region, account, key, tool, model, trace, binding, balanceObservation{})
}

func (j *SubmitJournal) claimWithBalance(ctx context.Context, region Region, account, key, tool, model string, trace uuid.UUID, binding string, before balanceObservation) (*Submission, error) {
	hash, err := journalKey(region, account, key)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(tool) == "" || strings.TrimSpace(model) == "" {
		return nil, errors.New("kling: missing tool or model")
	}
	if trace.Version() != 7 || trace.Variant() != uuid.RFC4122 {
		return nil, ErrJournalConflict
	}
	now := time.Now().UnixMilli()
	tx, err := j.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `
		INSERT INTO kling_submit_journal
			(idem_hash, region, account_id, binding_id, trace_id, tool, model, state, created_ms, updated_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, 'in_flight', ?, ?)
		ON CONFLICT(idem_hash) DO NOTHING`,
		hash[:], region, account, binding, trace.String(), tool, model, now, now)
	if err != nil {
		return nil, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, err
	}
	if n != 1 {
		return nil, ErrAlreadyRecorded
	}
	if err := startObservation(ctx, tx, region, account, binding, trace.String(), before); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &Submission{journal: j, hash: hash, trace: trace, region: region, account: account, binding: binding, tool: tool}, nil
}

func (s *Submission) transition(ctx context.Context, conflict bool, query string, args ...any) error {
	// 上游超时或用户取消时仍要保存已收到的回执，避免重启后丢失任务编号。
	writeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	tx, err := s.journal.db.BeginTx(writeCtx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(writeCtx, query, append(args, s.hash[:], s.trace.String())...)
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
	if conflict {
		if _, err := tx.ExecContext(writeCtx, "UPDATE kling_credit_observations SET reason=? WHERE trace_id=?", accountingReasonConflict, s.trace.String()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Submission) MarkUncertain(ctx context.Context) error {
	return s.transition(ctx, false, `
		UPDATE kling_submit_journal SET state='uncertain_locked', updated_ms=?
		WHERE idem_hash=? AND trace_id=? AND state='in_flight'`, time.Now().UnixMilli())
}

// 允许同一次提交迟到的回执解除不确定态。nil 表示费用未知，零表示确认免费。
func (s *Submission) MarkSubmitted(ctx context.Context, generationID string, credits *float64) error {
	return s.markSubmitted(ctx, generationID, credits, false, time.Now())
}

func (s *Submission) markSubmitted(ctx context.Context, generationID string, credits *float64, conflict bool, submittedAt time.Time) error {
	if strings.TrimSpace(generationID) == "" || strings.TrimSpace(generationID) != generationID {
		return errors.New("kling: invalid generation ID")
	}
	if credits != nil && (*credits < 0 || math.IsNaN(*credits) || math.IsInf(*credits, 0)) {
		return errors.New("kling: invalid credits")
	}
	return s.transition(ctx, conflict, `
		UPDATE kling_submit_journal SET state='submitted', generation_id=?, credits=?, updated_ms=?
		WHERE idem_hash=? AND trace_id=? AND state IN ('in_flight','uncertain_locked')`,
		generationID, credits, submittedAt.UnixMilli())
}

// 上游明确拒绝建单时才允许释放，过期写入者无法删除后续尝试。
func (s *Submission) ReleaseRejected(ctx context.Context, reason error) error {
	if !errors.Is(reason, adapter.ErrSubmitRejectedBeforeCommit) {
		return ErrJournalConflict
	}
	return s.transition(ctx, false, `
		DELETE FROM kling_submit_journal WHERE idem_hash=? AND trace_id=? AND state='in_flight'`)
}

func (j *SubmitJournal) Lookup(ctx context.Context, region Region, account, key string) (JournalRecord, error) {
	hash, err := journalKey(region, account, key)
	if err != nil {
		return JournalRecord{}, err
	}
	return readRecord(j.db.QueryRowContext(ctx, journalSelect+" WHERE j.idem_hash=?", hash[:]), region, account)
}

const journalSelect = `SELECT j.region, j.account_id, j.binding_id, j.trace_id, j.tool, j.model,
	j.state, j.generation_id, j.credits, j.created_ms, j.updated_ms,
	o.balance_before, o.balance_after, coalesce(o.concurrent, 0), coalesce(o.closed, 1),
	coalesce(o.reason, 'legacy_missing_evidence')
	FROM kling_submit_journal j LEFT JOIN kling_credit_observations o ON j.trace_id=o.trace_id`

func readRecord(row *sql.Row, region Region, account string) (JournalRecord, error) {
	var record JournalRecord
	var owner string
	var site Region
	var created, updated int64
	err := row.Scan(
		&site, &owner, &record.BindingID, &record.TaskTraceID, &record.ToolName, &record.Model,
		&record.State, &record.GenerationID, &record.Credits, &created, &updated,
		&record.balanceBefore, &record.balanceAfter, &record.concurrent, &record.closed, &record.reason)
	if err != nil {
		return JournalRecord{}, err
	}
	if site != region || owner != account {
		return JournalRecord{}, ErrJournalAffinity
	}
	record.CreatedAt = time.UnixMilli(created).UTC()
	record.UpdatedAt = time.UnixMilli(updated).UTC()
	return record, nil
}

// 仅凭原账号的正式回执恢复查询，未收到任务编号时禁止推断匹配。
func (r JournalRecord) QueryArgs() (map[string]any, error) {
	if r.State != JournalSubmitted || r.GenerationID == "" {
		return nil, ErrSubmitUncertain
	}
	return map[string]any{"generationId": r.GenerationID, "taskTraceId": r.TaskTraceID.String()}, nil
}
