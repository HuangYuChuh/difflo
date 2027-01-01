package ledger

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "modernc.org/sqlite"
)

const sqliteBusyTimeoutMS = 5000

const sqliteSchemaDDL = `
CREATE TABLE IF NOT EXISTS accounts (
	id TEXT PRIMARY KEY,
	binding_id TEXT NOT NULL DEFAULT '',
	provider TEXT NOT NULL,
	alias TEXT NOT NULL,
	email TEXT NOT NULL DEFAULT '',
	channel TEXT NOT NULL,
	tier TEXT NOT NULL DEFAULT '',
	proxy_url TEXT NOT NULL DEFAULT '',
	enabled INTEGER NOT NULL,
	disabled_reason TEXT NOT NULL DEFAULT '',
	consecutive_failures INTEGER NOT NULL DEFAULT 0,
	priority INTEGER NOT NULL,
	active_slots INTEGER NOT NULL,
	max_concurrency INTEGER NOT NULL,
	image_concurrency INTEGER NOT NULL DEFAULT 0,
	video_concurrency INTEGER NOT NULL DEFAULT 0,
	active_image_slots INTEGER NOT NULL DEFAULT 0,
	active_video_slots INTEGER NOT NULL DEFAULT 0,
	capabilities_json TEXT NOT NULL,
	success_rate REAL NOT NULL,
	ewma_latency_ns INTEGER NOT NULL,
	queue_depth INTEGER NOT NULL,
	cooldown_until_sec INTEGER,
	cooldown_until_nsec INTEGER,
	requires_probe INTEGER NOT NULL,
	cooldown_reason TEXT NOT NULL DEFAULT '',
	health_samples INTEGER NOT NULL DEFAULT 0,
	mutation_epoch INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS account_buckets (
	account_id TEXT NOT NULL,
	position INTEGER NOT NULL,
	kind TEXT NOT NULL,
	remaining REAL NOT NULL,
	known_exact INTEGER NOT NULL,
	daily_soft_limit INTEGER NOT NULL,
	daily_used INTEGER NOT NULL,
	resets_at_sec INTEGER,
	resets_at_nsec INTEGER,
	PRIMARY KEY (account_id, kind),
	FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS reservations (
	id TEXT PRIMARY KEY,
	account_id TEXT NOT NULL,
	bucket_kind TEXT NOT NULL,
	media_kind TEXT NOT NULL DEFAULT '',
	estimated REAL NOT NULL,
	pre_deducted REAL NOT NULL,
	submitted INTEGER NOT NULL DEFAULT 0,
	upstream_deducted REAL NOT NULL DEFAULT 0,
	charge_pending INTEGER NOT NULL DEFAULT 0,
	observed_debit REAL NOT NULL DEFAULT 0,
	actual_cost REAL,
	status TEXT NOT NULL,
	reserved_at_sec INTEGER NOT NULL,
	reserved_at_nsec INTEGER NOT NULL,
	expires_at_sec INTEGER NOT NULL,
	expires_at_nsec INTEGER NOT NULL,
	settled_at_sec INTEGER,
	settled_at_nsec INTEGER
);

CREATE INDEX IF NOT EXISTS idx_reservations_status_expires ON reservations(status, expires_at_sec, expires_at_nsec);
CREATE INDEX IF NOT EXISTS idx_reservations_account_status ON reservations(account_id, status);
`

// SQLiteLedger 提供基于纯 Go SQLite 驱动（modernc.org/sqlite，WAL 模式）的持久化影子积分账本。
type SQLiteLedger struct {
	reviewCharges chargeReview
	mu            sync.Mutex
	db            *sql.DB
	clock         func() time.Time
	closed        bool
}

// NewSQLiteLedger 打开或创建 SQLite 账本数据库，启用 WAL 模式与 busy_timeout 并完成建表迁移。
func NewSQLiteLedger(pathOrDSN string, opts ...Option) (*SQLiteLedger, error) {
	dsn, err := prepareSQLiteDSN(pathOrDSN)
	if err != nil {
		return nil, err
	}

	cfg := resolveConfig(opts)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("ledger: open sqlite: %w", err)
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)

	l := &SQLiteLedger{
		reviewCharges: cfg.reviewCharges,
		db:            db,
		clock:         cfg.clock,
	}
	if err := l.initialize(context.Background()); err != nil {
		_ = db.Close()
		return nil, err
	}
	return l, nil
}

func prepareSQLiteDSN(raw string) (string, error) {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return "", fmt.Errorf("%w: sqlite path or DSN must not be empty", ErrInvalidArgument)
	}

	pragmaQuery := fmt.Sprintf(
		"_pragma=busy_timeout(%d)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)",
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
			return "", fmt.Errorf("%w: sqlite file URI path must not be empty", ErrInvalidArgument)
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
		return "", fmt.Errorf("%w: sqlite file path must not be empty", ErrInvalidArgument)
	}
	absPath, err := filepath.Abs(basePath)
	if err != nil {
		return "", fmt.Errorf("ledger: resolve sqlite path: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(absPath), 0o700); err != nil {
		return "", fmt.Errorf("ledger: create sqlite directory: %w", err)
	}
	if queryPart != "" {
		return absPath + "?" + queryPart + "&" + pragmaQuery, nil
	}
	return absPath + "?" + pragmaQuery, nil
}

func (l *SQLiteLedger) initialize(ctx context.Context) error {
	pragmas := []string{
		fmt.Sprintf("PRAGMA busy_timeout = %d;", sqliteBusyTimeoutMS),
		"PRAGMA journal_mode = WAL;",
		"PRAGMA synchronous = NORMAL;",
		"PRAGMA foreign_keys = ON;",
	}
	for _, stmt := range pragmas {
		if _, err := l.db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("ledger: apply sqlite pragma %q: %w", stmt, err)
		}
	}
	if _, err := l.db.ExecContext(ctx, sqliteSchemaDDL); err != nil {
		return fmt.Errorf("ledger: migrate sqlite schema: %w", err)
	}
	if err := l.ensureIncrementalColumns(ctx); err != nil {
		return err
	}
	return nil
}

func (l *SQLiteLedger) ensureIncrementalColumns(ctx context.Context) error {
	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		accCols, err := inspectTableColumns(ctx, conn, "accounts")
		if err != nil {
			return err
		}
		accountAdditions := []struct {
			col string
			ddl string
		}{
			{"binding_id", "ALTER TABLE accounts ADD COLUMN binding_id TEXT NOT NULL DEFAULT ''"},
			{"email", "ALTER TABLE accounts ADD COLUMN email TEXT NOT NULL DEFAULT ''"},
			{"tier", "ALTER TABLE accounts ADD COLUMN tier TEXT NOT NULL DEFAULT ''"},
			{"proxy_url", "ALTER TABLE accounts ADD COLUMN proxy_url TEXT NOT NULL DEFAULT ''"},
			{"disabled_reason", "ALTER TABLE accounts ADD COLUMN disabled_reason TEXT NOT NULL DEFAULT ''"},
			{"consecutive_failures", "ALTER TABLE accounts ADD COLUMN consecutive_failures INTEGER NOT NULL DEFAULT 0"},
			{"image_concurrency", "ALTER TABLE accounts ADD COLUMN image_concurrency INTEGER NOT NULL DEFAULT 0"},
			{"video_concurrency", "ALTER TABLE accounts ADD COLUMN video_concurrency INTEGER NOT NULL DEFAULT 0"},
			{"active_image_slots", "ALTER TABLE accounts ADD COLUMN active_image_slots INTEGER NOT NULL DEFAULT 0"},
			{"active_video_slots", "ALTER TABLE accounts ADD COLUMN active_video_slots INTEGER NOT NULL DEFAULT 0"},
		}
		for _, item := range accountAdditions {
			if accCols[item.col] {
				continue
			}
			if _, err := conn.ExecContext(ctx, item.ddl); err != nil {
				return fmt.Errorf("ledger: migrate accounts.%s: %w", item.col, err)
			}
		}
		if !accCols["health_samples"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE accounts ADD COLUMN health_samples INTEGER NOT NULL DEFAULT 0;"); err != nil {
				return fmt.Errorf("ledger: migrate accounts.health_samples column: %w", err)
			}
			if _, err := conn.ExecContext(
				ctx,
				"UPDATE accounts SET health_samples = 1 WHERE health_samples = 0 AND (success_rate > 0 OR ewma_latency_ns > 0);",
			); err != nil {
				return fmt.Errorf("ledger: backfill accounts.health_samples: %w", err)
			}
		}
		if !accCols["mutation_epoch"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE accounts ADD COLUMN mutation_epoch INTEGER NOT NULL DEFAULT 0;"); err != nil {
				return fmt.Errorf("ledger: migrate accounts.mutation_epoch column: %w", err)
			}
			if _, err := conn.ExecContext(ctx, "UPDATE accounts SET mutation_epoch = 1 WHERE mutation_epoch = 0;"); err != nil {
				return fmt.Errorf("ledger: backfill accounts.mutation_epoch: %w", err)
			}
		}

		resCols, err := inspectTableColumns(ctx, conn, "reservations")
		if err != nil {
			return err
		}
		if !resCols["media_kind"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE reservations ADD COLUMN media_kind TEXT NOT NULL DEFAULT '';"); err != nil {
				return fmt.Errorf("ledger: migrate reservations.media_kind column: %w", err)
			}
		}
		if !resCols["submitted"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE reservations ADD COLUMN submitted INTEGER NOT NULL DEFAULT 0;"); err != nil {
				return fmt.Errorf("ledger: migrate reservations.submitted column: %w", err)
			}
		}
		if !resCols["upstream_deducted"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE reservations ADD COLUMN upstream_deducted REAL NOT NULL DEFAULT 0;"); err != nil {
				return fmt.Errorf("ledger: migrate reservations.upstream_deducted column: %w", err)
			}
		}
		if !resCols["charge_pending"] {
			if _, err := conn.ExecContext(ctx, `
				ALTER TABLE reservations ADD COLUMN charge_pending INTEGER NOT NULL DEFAULT 0;
				UPDATE reservations SET pre_deducted = 0 WHERE submitted != 0`); err != nil {
				return fmt.Errorf("ledger: separate submitted charges: %w", err)
			}
		}
		if !resCols["observed_debit"] {
			if _, err := conn.ExecContext(ctx, "ALTER TABLE reservations ADD COLUMN observed_debit REAL NOT NULL DEFAULT 0"); err != nil {
				return fmt.Errorf("ledger: migrate reservations.observed_debit: %w", err)
			}
		}
		return nil
	})
}

func inspectTableColumns(ctx context.Context, conn *sql.Conn, table string) (map[string]bool, error) {
	rows, err := conn.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s);", table))
	if err != nil {
		return nil, fmt.Errorf("ledger: inspect %s table columns: %w", table, err)
	}
	cols := make(map[string]bool)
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
			return nil, fmt.Errorf("ledger: scan %s table_info: %w", table, err)
		}
		cols[name] = true
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("ledger: iterate %s table_info: %w", table, err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("ledger: close %s table_info cursor: %w", table, err)
	}
	return cols, nil
}

// Close 关闭底层 SQLite 数据库连接池。
func (l *SQLiteLedger) Close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return nil
	}
	l.closed = true
	return l.db.Close()
}

// JournalMode 查询当前 SQLite 连接生效的 journal_mode（文件模式下为 "wal"）。
func (l *SQLiteLedger) JournalMode(ctx context.Context) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return "", errors.New("ledger: sqlite ledger is closed")
	}
	var mode string
	if err := l.db.QueryRowContext(ctx, "PRAGMA journal_mode;").Scan(&mode); err != nil {
		return "", err
	}
	return strings.ToLower(mode), nil
}

// BusyTimeoutMS 查询当前 SQLite 连接生效的 busy_timeout（毫秒）。
func (l *SQLiteLedger) BusyTimeoutMS(ctx context.Context) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return 0, errors.New("ledger: sqlite ledger is closed")
	}
	var timeout int
	if err := l.db.QueryRowContext(ctx, "PRAGMA busy_timeout;").Scan(&timeout); err != nil {
		return 0, err
	}
	return timeout, nil
}

func (l *SQLiteLedger) withImmediateTx(ctx context.Context, fn func(conn *sql.Conn) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.closed {
		return errors.New("ledger: sqlite ledger is closed")
	}

	conn, err := l.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("ledger: acquire sqlite conn: %w", err)
	}
	defer func() {
		_ = conn.Close()
	}()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("ledger: begin immediate transaction: %w", err)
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
		return fmt.Errorf("ledger: commit transaction: %w", err)
	}
	committed = true
	return nil
}

func boolToInt(v bool) int {
	if v {
		return 1
	}
	return 0
}

var (
	_ Ledger               = (*SQLiteLedger)(nil)
	_ MediaSlotAcquirer    = (*SQLiteLedger)(nil)
	_ AccountStatusManager = (*SQLiteLedger)(nil)
	_ HealthRecorder       = (*SQLiteLedger)(nil)
	_ SubmittedHoldMarker  = (*SQLiteLedger)(nil)
)
