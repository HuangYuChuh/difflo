package ledger

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
	_ "modernc.org/sqlite"
)

const sqliteBusyTimeoutMS = 5000

const sqliteSchemaDDL = `
CREATE TABLE IF NOT EXISTS accounts (
	id TEXT PRIMARY KEY,
	provider TEXT NOT NULL,
	alias TEXT NOT NULL,
	channel TEXT NOT NULL,
	enabled INTEGER NOT NULL,
	priority INTEGER NOT NULL,
	active_slots INTEGER NOT NULL,
	max_concurrency INTEGER NOT NULL,
	capabilities_json TEXT NOT NULL,
	success_rate REAL NOT NULL,
	ewma_latency_ns INTEGER NOT NULL,
	queue_depth INTEGER NOT NULL,
	cooldown_until_sec INTEGER,
	cooldown_until_nsec INTEGER,
	requires_probe INTEGER NOT NULL,
	cooldown_reason TEXT NOT NULL DEFAULT ''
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
	estimated REAL NOT NULL,
	pre_deducted REAL NOT NULL,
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
	mu     sync.Mutex
	db     *sql.DB
	clock  func() time.Time
	closed bool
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
		db:    db,
		clock: cfg.clock,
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
	return nil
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

// UpsertAccount 注册或更新持久化账号状态（自动对齐在途活跃槽位计数与预扣影子余额）。
func (l *SQLiteLedger) UpsertAccount(ctx context.Context, state domain.AccountState) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateAccountState(state); err != nil {
		return err
	}

	cloned := cloneAccountState(state)
	capJSON, err := json.Marshal(cloned.Capabilities)
	if err != nil {
		return fmt.Errorf("ledger: marshal capabilities: %w", err)
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		type activeHold struct {
			id         string
			bucketKind domain.BucketKind
			estimated  float64
		}

		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, bucket_kind, estimated
			 FROM reservations
			 WHERE account_id = ? AND status = ?
			 ORDER BY reserved_at_sec ASC, reserved_at_nsec ASC, id ASC`,
			cloned.ID,
			string(statusActive),
		)
		if err != nil {
			return fmt.Errorf("ledger: query active reservations on upsert: %w", err)
		}

		var holds []activeHold
		for rows.Next() {
			var h activeHold
			var kindStr string
			if err := rows.Scan(&h.id, &kindStr, &h.estimated); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: scan active reservation on upsert: %w", err)
			}
			h.bucketKind = domain.BucketKind(kindStr)
			holds = append(holds, h)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("ledger: iterate active reservations on upsert: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("ledger: close active reservations cursor: %w", err)
		}

		cloned.ActiveSlots = len(holds)

		bucketIdxByKind := make(map[domain.BucketKind]int, len(cloned.Buckets))
		for i := range cloned.Buckets {
			bucketIdxByKind[cloned.Buckets[i].Kind] = i
		}

		for _, h := range holds {
			idx, ok := bucketIdxByKind[h.bucketKind]
			newPreDeducted := 0.0
			if ok {
				avail := cloned.Buckets[idx].Remaining
				newPreDeducted = math.Min(h.estimated, avail)
				cloned.Buckets[idx].Remaining = sanitizeBalance(avail - newPreDeducted)
			}
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE reservations SET pre_deducted = ? WHERE id = ?`,
				newPreDeducted,
				h.id,
			); err != nil {
				return fmt.Errorf("ledger: sync reservation %q pre_deducted: %w", h.id, err)
			}
		}

		reason := ""
		if cloned.Health.RequiresProbe || cloned.Health.CooldownUntil != nil {
			var existingReason string
			err := conn.QueryRowContext(ctx, `SELECT cooldown_reason FROM accounts WHERE id = ?`, cloned.ID).Scan(&existingReason)
			if err == nil {
				reason = existingReason
			} else if !errors.Is(err, sql.ErrNoRows) {
				return fmt.Errorf("ledger: query existing cooldown reason: %w", err)
			}
		}

		var cooldownSec, cooldownNsec sql.NullInt64
		if cloned.Health.CooldownUntil != nil {
			cooldownSec = sql.NullInt64{Int64: cloned.Health.CooldownUntil.Unix(), Valid: true}
			cooldownNsec = sql.NullInt64{Int64: int64(cloned.Health.CooldownUntil.Nanosecond()), Valid: true}
		}

		if _, err := conn.ExecContext(
			ctx,
			`INSERT INTO accounts (
				id, provider, alias, channel, enabled, priority,
				active_slots, max_concurrency, capabilities_json,
				success_rate, ewma_latency_ns, queue_depth,
				cooldown_until_sec, cooldown_until_nsec, requires_probe, cooldown_reason
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(id) DO UPDATE SET
				provider = excluded.provider,
				alias = excluded.alias,
				channel = excluded.channel,
				enabled = excluded.enabled,
				priority = excluded.priority,
				active_slots = excluded.active_slots,
				max_concurrency = excluded.max_concurrency,
				capabilities_json = excluded.capabilities_json,
				success_rate = excluded.success_rate,
				ewma_latency_ns = excluded.ewma_latency_ns,
				queue_depth = excluded.queue_depth,
				cooldown_until_sec = excluded.cooldown_until_sec,
				cooldown_until_nsec = excluded.cooldown_until_nsec,
				requires_probe = excluded.requires_probe,
				cooldown_reason = excluded.cooldown_reason`,
			cloned.ID,
			cloned.Provider,
			cloned.Alias,
			string(cloned.Channel),
			boolToInt(cloned.Enabled),
			cloned.Priority,
			cloned.ActiveSlots,
			cloned.MaxConcurrency,
			string(capJSON),
			cloned.Health.SuccessRate,
			int64(cloned.Health.EWMALatency),
			cloned.Health.QueueDepth,
			cooldownSec,
			cooldownNsec,
			boolToInt(cloned.Health.RequiresProbe),
			reason,
		); err != nil {
			return fmt.Errorf("ledger: upsert account row: %w", err)
		}

		if _, err := conn.ExecContext(ctx, `DELETE FROM account_buckets WHERE account_id = ?`, cloned.ID); err != nil {
			return fmt.Errorf("ledger: replace account buckets: %w", err)
		}

		for idx, b := range cloned.Buckets {
			var resetsSec, resetsNsec sql.NullInt64
			if b.ResetsAt != nil {
				resetsSec = sql.NullInt64{Int64: b.ResetsAt.Unix(), Valid: true}
				resetsNsec = sql.NullInt64{Int64: int64(b.ResetsAt.Nanosecond()), Valid: true}
			}
			if _, err := conn.ExecContext(
				ctx,
				`INSERT INTO account_buckets (
					account_id, position, kind, remaining, known_exact,
					daily_soft_limit, daily_used, resets_at_sec, resets_at_nsec
				) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				cloned.ID,
				idx,
				string(b.Kind),
				b.Remaining,
				boolToInt(b.KnownExact),
				b.DailySoftLimit,
				b.DailyUsed,
				resetsSec,
				resetsNsec,
			); err != nil {
				return fmt.Errorf("ledger: insert bucket %q: %w", b.Kind, err)
			}
		}
		return nil
	})
}

// CooldownReason 查询指定账号当前保存的冷却原因元数据。
func (l *SQLiteLedger) CooldownReason(ctx context.Context, accountID string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if strings.TrimSpace(accountID) == "" {
		return "", fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return "", errors.New("ledger: sqlite ledger is closed")
	}

	var reason string
	err := l.db.QueryRowContext(ctx, `SELECT cooldown_reason FROM accounts WHERE id = ?`, accountID).Scan(&reason)
	if errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
	}
	if err != nil {
		return "", fmt.Errorf("ledger: query cooldown reason: %w", err)
	}
	return reason, nil
}

// AcquireSlot 在单次 BEGIN IMMEDIATE 事务中完成可用性校验、并发锁获取与影子余额预扣。
func (l *SQLiteLedger) AcquireSlot(
	ctx context.Context,
	accountID string,
	bucket domain.BucketKind,
	estimatedCost float64,
	leaseTTL time.Duration,
) (Reservation, error) {
	if err := ctx.Err(); err != nil {
		return Reservation{}, err
	}
	if err := validateAcquireArgs(accountID, bucket, estimatedCost, leaseTTL); err != nil {
		return Reservation{}, err
	}

	resID, err := newReservationID()
	if err != nil {
		return Reservation{}, err
	}

	var out Reservation
	err = l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			enabledInt   int
			activeSlots  int
			maxConc      int
			cooldownSec  sql.NullInt64
			cooldownNsec sql.NullInt64
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT enabled, active_slots, max_concurrency, cooldown_until_sec, cooldown_until_nsec
			 FROM accounts WHERE id = ?`,
			accountID,
		).Scan(&enabledInt, &activeSlots, &maxConc, &cooldownSec, &cooldownNsec)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		if err != nil {
			return fmt.Errorf("ledger: select account: %w", err)
		}

		if enabledInt == 0 {
			return fmt.Errorf("%w: %q", ErrAccountDisabled, accountID)
		}

		now := normalizeTime(l.clock())
		if cooldownSec.Valid {
			cdTime := time.Unix(cooldownSec.Int64, cooldownNsec.Int64).UTC()
			if now.Before(cdTime) {
				return fmt.Errorf("%w: account %q until %s", ErrAccountInCooldown, accountID, cdTime.Format(time.RFC3339Nano))
			}
		}

		if maxConc > 0 && activeSlots >= maxConc {
			return fmt.Errorf("%w: account %q (%d/%d)", ErrConcurrencyLimitReached, accountID, activeSlots, maxConc)
		}

		var (
			remaining      float64
			dailySoftLimit int
			dailyUsed      int
		)
		err = conn.QueryRowContext(
			ctx,
			`SELECT remaining, daily_soft_limit, daily_used
			 FROM account_buckets WHERE account_id = ? AND kind = ?`,
			accountID,
			string(bucket),
		).Scan(&remaining, &dailySoftLimit, &dailyUsed)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: account %q bucket %q", ErrBucketNotFound, accountID, bucket)
		}
		if err != nil {
			return fmt.Errorf("ledger: select bucket: %w", err)
		}

		if estimatedCost > 0 && !hasSufficientBalance(remaining, estimatedCost) {
			return fmt.Errorf("%w: account %q bucket %q remaining %.4f < estimated %.4f", ErrInsufficientBalance, accountID, bucket, remaining, estimatedCost)
		}

		if dailySoftLimit > 0 {
			var inFlightBucket int
			if err := conn.QueryRowContext(
				ctx,
				`SELECT COUNT(*) FROM reservations
				 WHERE account_id = ? AND bucket_kind = ? AND status = ?`,
				accountID,
				string(bucket),
				string(statusActive),
			).Scan(&inFlightBucket); err != nil {
				return fmt.Errorf("ledger: count active bucket reservations: %w", err)
			}
			if dailyUsed+inFlightBucket >= dailySoftLimit {
				return fmt.Errorf("%w: account %q bucket %q (%d+%d/%d)", ErrDailySoftLimitReached, accountID, bucket, dailyUsed, inFlightBucket, dailySoftLimit)
			}
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts SET active_slots = active_slots + 1 WHERE id = ?`,
			accountID,
		); err != nil {
			return fmt.Errorf("ledger: increment active_slots: %w", err)
		}

		preDeducted := 0.0
		if estimatedCost > 0 {
			preDeducted = math.Min(estimatedCost, remaining)
			nextRemaining := sanitizeBalance(remaining - preDeducted)
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE account_buckets SET remaining = ? WHERE account_id = ? AND kind = ?`,
				nextRemaining,
				accountID,
				string(bucket),
			); err != nil {
				return fmt.Errorf("ledger: pre-deduct bucket remaining: %w", err)
			}
		}

		expiresAt := now.Add(leaseTTL)
		if _, err := conn.ExecContext(
			ctx,
			`INSERT INTO reservations (
				id, account_id, bucket_kind, estimated, pre_deducted, status,
				reserved_at_sec, reserved_at_nsec, expires_at_sec, expires_at_nsec
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			resID,
			accountID,
			string(bucket),
			estimatedCost,
			preDeducted,
			string(statusActive),
			now.Unix(),
			int64(now.Nanosecond()),
			expiresAt.Unix(),
			int64(expiresAt.Nanosecond()),
		); err != nil {
			return fmt.Errorf("ledger: insert reservation: %w", err)
		}

		out = Reservation{
			ID:         resID,
			AccountID:  accountID,
			BucketKind: bucket,
			Estimated:  estimatedCost,
			ReservedAt: now,
			ExpiresAt:  expiresAt,
		}
		return nil
	})
	if err != nil {
		return Reservation{}, err
	}
	return out, nil
}

// Commit 幂等结算预占租约，更新最终影子余额与日消耗计数，并在半开探针成功后清除探针标记。
func (l *SQLiteLedger) Commit(ctx context.Context, reservationID string, actualCost float64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateActualCost(reservationID, actualCost); err != nil {
		return err
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			accountID   string
			bucketKind  string
			preDeducted float64
			statusStr   string
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT account_id, bucket_kind, pre_deducted, status FROM reservations WHERE id = ?`,
			reservationID,
		).Scan(&accountID, &bucketKind, &preDeducted, &statusStr)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrReservationNotFound, reservationID)
		}
		if err != nil {
			return fmt.Errorf("ledger: select reservation: %w", err)
		}

		switch reservationStatus(statusStr) {
		case statusCommitted:
			return nil
		case statusReleased:
			return fmt.Errorf("%w: %q", ErrReservationAlreadyReleased, reservationID)
		case statusExpired:
			return fmt.Errorf("%w: %q", ErrReservationExpired, reservationID)
		case statusActive:
		default:
			return fmt.Errorf("ledger: unknown reservation status %q", statusStr)
		}

		now := normalizeTime(l.clock())

		var (
			activeSlots   int
			requiresProbe int
			cooldownSec   sql.NullInt64
			cooldownNsec  sql.NullInt64
		)
		accErr := conn.QueryRowContext(
			ctx,
			`SELECT active_slots, requires_probe, cooldown_until_sec, cooldown_until_nsec
			 FROM accounts WHERE id = ?`,
			accountID,
		).Scan(&activeSlots, &requiresProbe, &cooldownSec, &cooldownNsec)
		if accErr == nil {
			nextSlots := max(0, activeSlots-1)
			cooldownEnded := true
			if cooldownSec.Valid {
				cdTime := time.Unix(cooldownSec.Int64, cooldownNsec.Int64).UTC()
				cooldownEnded = !now.Before(cdTime)
			}
			if requiresProbe != 0 && cooldownEnded {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE accounts
					 SET active_slots = ?, requires_probe = 0,
					     cooldown_until_sec = NULL, cooldown_until_nsec = NULL, cooldown_reason = ''
					 WHERE id = ?`,
					nextSlots,
					accountID,
				); err != nil {
					return fmt.Errorf("ledger: update account on commit with probe clear: %w", err)
				}
			} else {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE accounts SET active_slots = ? WHERE id = ?`,
					nextSlots,
					accountID,
				); err != nil {
					return fmt.Errorf("ledger: update account slots on commit: %w", err)
				}
			}

			var remaining float64
			bErr := conn.QueryRowContext(
				ctx,
				`SELECT remaining FROM account_buckets WHERE account_id = ? AND kind = ?`,
				accountID,
				bucketKind,
			).Scan(&remaining)
			if bErr == nil {
				settled := sanitizeBalance(math.Max(0, remaining+preDeducted-actualCost))
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE account_buckets
					 SET remaining = ?, daily_used = daily_used + 1
					 WHERE account_id = ? AND kind = ?`,
					settled,
					accountID,
					bucketKind,
				); err != nil {
					return fmt.Errorf("ledger: settle bucket on commit: %w", err)
				}
			} else if !errors.Is(bErr, sql.ErrNoRows) {
				return fmt.Errorf("ledger: query bucket on commit: %w", bErr)
			}
		} else if !errors.Is(accErr, sql.ErrNoRows) {
			return fmt.Errorf("ledger: query account on commit: %w", accErr)
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE reservations
			 SET status = ?, actual_cost = ?, settled_at_sec = ?, settled_at_nsec = ?
			 WHERE id = ?`,
			string(statusCommitted),
			actualCost,
			now.Unix(),
			int64(now.Nanosecond()),
			reservationID,
		); err != nil {
			return fmt.Errorf("ledger: mark reservation committed: %w", err)
		}
		return nil
	})
}

// Release 幂等释放预占租约，归还预扣影子额度并递减活跃槽位。
func (l *SQLiteLedger) Release(ctx context.Context, reservationID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if strings.TrimSpace(reservationID) == "" {
		return fmt.Errorf("%w: reservationID must not be empty", ErrInvalidArgument)
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			accountID   string
			bucketKind  string
			preDeducted float64
			statusStr   string
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT account_id, bucket_kind, pre_deducted, status FROM reservations WHERE id = ?`,
			reservationID,
		).Scan(&accountID, &bucketKind, &preDeducted, &statusStr)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrReservationNotFound, reservationID)
		}
		if err != nil {
			return fmt.Errorf("ledger: select reservation: %w", err)
		}

		switch reservationStatus(statusStr) {
		case statusReleased:
			return nil
		case statusCommitted:
			return fmt.Errorf("%w: %q", ErrReservationAlreadyCommitted, reservationID)
		case statusExpired:
			return fmt.Errorf("%w: %q", ErrReservationExpired, reservationID)
		case statusActive:
		default:
			return fmt.Errorf("ledger: unknown reservation status %q", statusStr)
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END
			 WHERE id = ?`,
			accountID,
		); err != nil {
			return fmt.Errorf("ledger: decrement active_slots on release: %w", err)
		}

		if preDeducted > 0 {
			var remaining float64
			bErr := conn.QueryRowContext(
				ctx,
				`SELECT remaining FROM account_buckets WHERE account_id = ? AND kind = ?`,
				accountID,
				bucketKind,
			).Scan(&remaining)
			if bErr == nil {
				refunded := sanitizeBalance(remaining + preDeducted)
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE account_buckets SET remaining = ? WHERE account_id = ? AND kind = ?`,
					refunded,
					accountID,
					bucketKind,
				); err != nil {
					return fmt.Errorf("ledger: refund bucket on release: %w", err)
				}
			} else if !errors.Is(bErr, sql.ErrNoRows) {
				return fmt.Errorf("ledger: query bucket on release: %w", bErr)
			}
		}

		now := normalizeTime(l.clock())
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE reservations
			 SET status = ?, settled_at_sec = ?, settled_at_nsec = ?
			 WHERE id = ?`,
			string(statusReleased),
			now.Unix(),
			int64(now.Nanosecond()),
			reservationID,
		); err != nil {
			return fmt.Errorf("ledger: mark reservation released: %w", err)
		}
		return nil
	})
}

// ReclaimExpired 原子回收所有 ExpiresAt <= now 的活跃租约，归还预占额度并标记为已过期。
func (l *SQLiteLedger) ReclaimExpired(ctx context.Context, now time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}

	cutoff := normalizeTime(now)
	cutoffSec := cutoff.Unix()
	cutoffNsec := int64(cutoff.Nanosecond())
	reclaimed := 0

	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		type expiredItem struct {
			id          string
			accountID   string
			bucketKind  string
			preDeducted float64
		}

		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, account_id, bucket_kind, pre_deducted
			 FROM reservations
			 WHERE status = ?
			   AND (expires_at_sec < ? OR (expires_at_sec = ? AND expires_at_nsec <= ?))`,
			string(statusActive),
			cutoffSec,
			cutoffSec,
			cutoffNsec,
		)
		if err != nil {
			return fmt.Errorf("ledger: query expired reservations: %w", err)
		}

		var expired []expiredItem
		for rows.Next() {
			var item expiredItem
			if err := rows.Scan(&item.id, &item.accountID, &item.bucketKind, &item.preDeducted); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: scan expired reservation: %w", err)
			}
			expired = append(expired, item)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("ledger: iterate expired reservations: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("ledger: close expired cursor: %w", err)
		}

		for _, item := range expired {
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE accounts
				 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END
				 WHERE id = ?`,
				item.accountID,
			); err != nil {
				return fmt.Errorf("ledger: reclaim account slot %q: %w", item.accountID, err)
			}
			if item.preDeducted > 0 {
				var remaining float64
				bErr := conn.QueryRowContext(
					ctx,
					`SELECT remaining FROM account_buckets WHERE account_id = ? AND kind = ?`,
					item.accountID,
					item.bucketKind,
				).Scan(&remaining)
				if bErr == nil {
					refunded := sanitizeBalance(remaining + item.preDeducted)
					if _, err := conn.ExecContext(
						ctx,
						`UPDATE account_buckets SET remaining = ? WHERE account_id = ? AND kind = ?`,
						refunded,
						item.accountID,
						item.bucketKind,
					); err != nil {
						return fmt.Errorf("ledger: reclaim bucket balance %q/%q: %w", item.accountID, item.bucketKind, err)
					}
				} else if !errors.Is(bErr, sql.ErrNoRows) {
					return fmt.Errorf("ledger: query bucket on reclaim: %w", bErr)
				}
			}
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE reservations
				 SET status = ?, settled_at_sec = ?, settled_at_nsec = ?
				 WHERE id = ?`,
				string(statusExpired),
				cutoffSec,
				cutoffNsec,
				item.id,
			); err != nil {
				return fmt.Errorf("ledger: mark reservation %q expired: %w", item.id, err)
			}
		}

		reclaimed = len(expired)
		return nil
	})
	if err != nil {
		return 0, err
	}
	return reclaimed, nil
}

// MarkCooldown 设置账号冷却截止时间并置 Health.RequiresProbe = true，同时持久化冷却原因。
func (l *SQLiteLedger) MarkCooldown(ctx context.Context, accountID string, duration time.Duration, reason string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateCooldownArgs(accountID, duration); err != nil {
		return err
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		until := normalizeTime(l.clock()).Add(duration)
		res, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET cooldown_until_sec = ?, cooldown_until_nsec = ?, requires_probe = 1, cooldown_reason = ?
			 WHERE id = ?`,
			until.Unix(),
			int64(until.Nanosecond()),
			reason,
			accountID,
		)
		if err != nil {
			return fmt.Errorf("ledger: update account cooldown: %w", err)
		}
		affected, err := res.RowsAffected()
		if err != nil {
			return fmt.Errorf("ledger: check cooldown rows affected: %w", err)
		}
		if affected == 0 {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		return nil
	})
}

// Snapshot 返回按账号 ID 排序的全部账号深拷贝快照。
func (l *SQLiteLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out []domain.AccountState
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, provider, alias, channel, enabled, priority,
			        active_slots, max_concurrency, capabilities_json,
			        success_rate, ewma_latency_ns, queue_depth,
			        cooldown_until_sec, cooldown_until_nsec, requires_probe
			 FROM accounts
			 ORDER BY id ASC`,
		)
		if err != nil {
			return fmt.Errorf("ledger: query accounts snapshot: %w", err)
		}

		accounts := make([]domain.AccountState, 0)
		indexByID := make(map[string]int)
		for rows.Next() {
			var (
				acc           domain.AccountState
				channelStr    string
				enabledInt    int
				capJSON       string
				ewmaNS        int64
				cooldownSec   sql.NullInt64
				cooldownNsec  sql.NullInt64
				requiresProbe int
			)
			if err := rows.Scan(
				&acc.ID,
				&acc.Provider,
				&acc.Alias,
				&channelStr,
				&enabledInt,
				&acc.Priority,
				&acc.ActiveSlots,
				&acc.MaxConcurrency,
				&capJSON,
				&acc.Health.SuccessRate,
				&ewmaNS,
				&acc.Health.QueueDepth,
				&cooldownSec,
				&cooldownNsec,
				&requiresProbe,
			); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: scan account snapshot: %w", err)
			}
			acc.Channel = domain.ChannelKind(channelStr)
			acc.Enabled = enabledInt != 0
			acc.Health.EWMALatency = time.Duration(ewmaNS)
			acc.Health.RequiresProbe = requiresProbe != 0
			if cooldownSec.Valid {
				cd := time.Unix(cooldownSec.Int64, cooldownNsec.Int64).UTC()
				acc.Health.CooldownUntil = &cd
			}
			if err := json.Unmarshal([]byte(capJSON), &acc.Capabilities); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: unmarshal account %q capabilities: %w", acc.ID, err)
			}
			indexByID[acc.ID] = len(accounts)
			accounts = append(accounts, acc)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return fmt.Errorf("ledger: iterate accounts snapshot: %w", err)
		}
		if err := rows.Close(); err != nil {
			return fmt.Errorf("ledger: close accounts cursor: %w", err)
		}

		bRows, err := conn.QueryContext(
			ctx,
			`SELECT account_id, kind, remaining, known_exact, daily_soft_limit, daily_used,
			        resets_at_sec, resets_at_nsec
			 FROM account_buckets
			 ORDER BY account_id ASC, position ASC`,
		)
		if err != nil {
			return fmt.Errorf("ledger: query account buckets snapshot: %w", err)
		}
		for bRows.Next() {
			var (
				accountID  string
				kindStr    string
				bucket     domain.CreditBucket
				knownExact int
				resetsSec  sql.NullInt64
				resetsNsec sql.NullInt64
			)
			if err := bRows.Scan(
				&accountID,
				&kindStr,
				&bucket.Remaining,
				&knownExact,
				&bucket.DailySoftLimit,
				&bucket.DailyUsed,
				&resetsSec,
				&resetsNsec,
			); err != nil {
				_ = bRows.Close()
				return fmt.Errorf("ledger: scan bucket snapshot: %w", err)
			}
			bucket.Kind = domain.BucketKind(kindStr)
			bucket.KnownExact = knownExact != 0
			if resetsSec.Valid {
				rt := time.Unix(resetsSec.Int64, resetsNsec.Int64).UTC()
				bucket.ResetsAt = &rt
			}
			if idx, ok := indexByID[accountID]; ok {
				accounts[idx].Buckets = append(accounts[idx].Buckets, bucket)
			}
		}
		if err := bRows.Err(); err != nil {
			_ = bRows.Close()
			return fmt.Errorf("ledger: iterate buckets snapshot: %w", err)
		}
		if err := bRows.Close(); err != nil {
			return fmt.Errorf("ledger: close buckets cursor: %w", err)
		}

		out = make([]domain.AccountState, len(accounts))
		for i := range accounts {
			out[i] = cloneAccountState(accounts[i])
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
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

var _ Ledger = (*SQLiteLedger)(nil)
