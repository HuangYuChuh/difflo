package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// UpsertAccount 注册或更新持久化账号状态（还原在途已提交实扣后自动对齐活跃槽位计数与预扣影子余额）。
func (l *SQLiteLedger) UpsertAccount(ctx context.Context, state domain.AccountState) error {
	_, err := l.upsertAccountWithGuard(ctx, state, nil)
	return err
}

// UpsertAccountIfEpoch 仅当账号当前变更序号等于 expectedEpoch 时在同一写事务中更新状态，防止并发 Quota 旧快照倒灌。
func (l *SQLiteLedger) UpsertAccountIfEpoch(ctx context.Context, state domain.AccountState, expectedEpoch uint64) (bool, error) {
	return l.upsertAccountWithGuard(ctx, state, &expectedEpoch)
}

func (l *SQLiteLedger) upsertAccountWithGuard(ctx context.Context, state domain.AccountState, expectedEpoch *uint64) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if err := validateAccountState(state); err != nil {
		return false, err
	}

	cloned := cloneAccountState(state)
	capJSON, err := json.Marshal(cloned.Capabilities)
	if err != nil {
		return false, fmt.Errorf("ledger: marshal capabilities: %w", err)
	}

	applied := false
	err = l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			existingSR      float64
			existingEWMANS  int64
			existingSamples int64
			existingReason  string
			existingEpoch   int64
			hasExisting     bool
		)
		qErr := conn.QueryRowContext(
			ctx,
			`SELECT success_rate, ewma_latency_ns, health_samples, cooldown_reason, mutation_epoch FROM accounts WHERE id = ?`,
			cloned.ID,
		).Scan(&existingSR, &existingEWMANS, &existingSamples, &existingReason, &existingEpoch)
		if qErr == nil {
			hasExisting = true
		} else if !errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("ledger: query existing account metadata: %w", qErr)
		}

		curEpoch := uint64(max(int64(0), existingEpoch))
		if expectedEpoch != nil {
			if !hasExisting || curEpoch != *expectedEpoch {
				return nil
			}
		}

		type activeHold struct {
			id               string
			bucketKind       domain.BucketKind
			estimated        float64
			submitted        bool
			upstreamDeducted float64
		}

		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, bucket_kind, estimated, submitted, upstream_deducted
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
			var submittedInt int
			if err := rows.Scan(&h.id, &kindStr, &h.estimated, &submittedInt, &h.upstreamDeducted); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: scan active reservation on upsert: %w", err)
			}
			h.bucketKind = domain.BucketKind(kindStr)
			h.submitted = submittedInt != 0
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
			if !ok && expectedEpoch != nil {
				continue
			}
			hold := 0.0
			if ok {
				hold = applyHold(&cloned.Buckets[idx], h.submitted, h.upstreamDeducted, h.estimated)
			}
			if _, err := conn.ExecContext(ctx,
				`UPDATE reservations SET pre_deducted = ? WHERE id = ?`, hold, h.id,
			); err != nil {
				return fmt.Errorf("ledger: sync reservation %q pre_deducted: %w", h.id, err)
			}
		}

		if expectedEpoch != nil {
			existingBuckets, bErr := queryAccountBucketsTx(ctx, conn, cloned.ID)
			if bErr != nil {
				return bErr
			}
			cloned.Buckets = MergeQuotaBuckets(existingBuckets, cloned.Buckets, normalizeTime(l.clock()))
		}

		reason := ""
		if hasExisting && (cloned.Health.RequiresProbe || cloned.Health.CooldownUntil != nil) {
			reason = existingReason
		}
		existingHealth := domain.HealthSnapshot{
			SuccessRate: existingSR,
			EWMALatency: time.Duration(existingEWMANS),
		}
		healthSamples := resolveUpsertHealthSamples(cloned.Health, hasExisting, existingHealth, existingSamples)
		nextEpoch := int64(1)
		if hasExisting {
			nextEpoch = int64(curEpoch + 1)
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
				cooldown_until_sec, cooldown_until_nsec, requires_probe, cooldown_reason, health_samples, mutation_epoch
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
				cooldown_reason = excluded.cooldown_reason,
				health_samples = excluded.health_samples,
				mutation_epoch = excluded.mutation_epoch`,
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
			healthSamples,
			nextEpoch,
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
		applied = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return applied, nil
}

func queryAccountBucketsTx(ctx context.Context, conn *sql.Conn, accountID string) ([]domain.CreditBucket, error) {
	rows, err := conn.QueryContext(
		ctx,
		`SELECT kind, remaining, known_exact, daily_soft_limit, daily_used, resets_at_sec, resets_at_nsec
		 FROM account_buckets
		 WHERE account_id = ?
		 ORDER BY position ASC`,
		accountID,
	)
	if err != nil {
		return nil, fmt.Errorf("ledger: query existing account buckets: %w", err)
	}
	var buckets []domain.CreditBucket
	for rows.Next() {
		var (
			kindStr    string
			b          domain.CreditBucket
			knownExact int
			resetsSec  sql.NullInt64
			resetsNsec sql.NullInt64
		)
		if err := rows.Scan(&kindStr, &b.Remaining, &knownExact, &b.DailySoftLimit, &b.DailyUsed, &resetsSec, &resetsNsec); err != nil {
			_ = rows.Close()
			return nil, fmt.Errorf("ledger: scan existing bucket: %w", err)
		}
		b.Kind = domain.BucketKind(kindStr)
		b.KnownExact = knownExact != 0
		if resetsSec.Valid {
			rt := time.Unix(resetsSec.Int64, resetsNsec.Int64).UTC()
			b.ResetsAt = &rt
		}
		buckets = append(buckets, b)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return nil, fmt.Errorf("ledger: iterate existing buckets: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("ledger: close existing buckets cursor: %w", err)
	}
	return buckets, nil
}

// MarkReservationSubmitted 标记持久化活跃预约已由上游预扣额度，并递增账号变更序号。
func (l *SQLiteLedger) MarkReservationSubmitted(ctx context.Context, reservationID string, upstreamDeducted float64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateActualCost(reservationID, upstreamDeducted); err != nil {
		return err
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			accountID   string
			bucketKind  string
			statusStr   string
			preDeducted float64
			submitted   bool
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT account_id, bucket_kind, status, pre_deducted, submitted FROM reservations WHERE id = ?`,
			reservationID,
		).Scan(&accountID, &bucketKind, &statusStr, &preDeducted, &submitted)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrReservationNotFound, reservationID)
		}
		if err != nil {
			return fmt.Errorf("ledger: select reservation for submit mark: %w", err)
		}

		switch reservationStatus(statusStr) {
		case statusCommitted:
			return nil
		case statusReleased:
			return fmt.Errorf("%w: %q", ErrReservationAlreadyReleased, reservationID)
		case statusExpired:
			return fmt.Errorf("%w: %q", ErrReservationExpired, reservationID)
		case statusActive:
			if submitted {
				return nil
			}
		default:
			return fmt.Errorf("ledger: unknown reservation status %q", statusStr)
		}

		var remaining float64
		err = conn.QueryRowContext(ctx,
			`SELECT remaining FROM account_buckets WHERE account_id = ? AND kind = ?`,
			accountID, bucketKind,
		).Scan(&remaining)
		if err != nil {
			return fmt.Errorf("ledger: read balance on submit: %w", err)
		}
		available := remaining + preDeducted
		paid := sanitizeBalance(upstreamDeducted)
		hold := min(available, paid)
		if _, err := conn.ExecContext(ctx,
			`UPDATE account_buckets SET remaining = ? WHERE account_id = ? AND kind = ?`,
			sanitizeBalance(available-hold), accountID, bucketKind,
		); err != nil {
			return fmt.Errorf("ledger: update balance on submit: %w", err)
		}
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE reservations SET submitted = 1, upstream_deducted = ?, pre_deducted = ? WHERE id = ?`,
			paid, hold,
			reservationID,
		); err != nil {
			return fmt.Errorf("ledger: update reservation submitted mark: %w", err)
		}
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts SET mutation_epoch = mutation_epoch + 1 WHERE id = ?`,
			accountID,
		); err != nil {
			return fmt.Errorf("ledger: increment account mutation_epoch on submit mark: %w", err)
		}
		return nil
	})
}

// AccountMutationEpoch 查询指定持久化账号当前的单调递增状态变更序号。
func (l *SQLiteLedger) AccountMutationEpoch(ctx context.Context, accountID string) (uint64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if strings.TrimSpace(accountID) == "" {
		return 0, fmt.Errorf("%w: accountID must not be empty", ErrInvalidArgument)
	}

	var epoch uint64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var rawEpoch int64
		qErr := conn.QueryRowContext(ctx, `SELECT mutation_epoch FROM accounts WHERE id = ?`, accountID).Scan(&rawEpoch)
		if errors.Is(qErr, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		if qErr != nil {
			return fmt.Errorf("ledger: query account mutation_epoch: %w", qErr)
		}
		epoch = uint64(max(int64(0), rawEpoch))
		return nil
	})
	if err != nil {
		return 0, err
	}
	return epoch, nil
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
			 SET cooldown_until_sec = ?, cooldown_until_nsec = ?, requires_probe = 1, cooldown_reason = ?,
			     mutation_epoch = mutation_epoch + 1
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

// RecordOutcome 在单次写事务中按 EWMA（alpha=0.2）持久化更新账号健康指标，并在成功时清除半开探针要求。
func (l *SQLiteLedger) RecordOutcome(ctx context.Context, accountID string, succeeded bool, latency time.Duration) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	clampedLatency, err := validateRecordOutcomeArgs(accountID, latency)
	if err != nil {
		return err
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			prevHealth    domain.HealthSnapshot
			ewmaNS        int64
			cooldownSec   sql.NullInt64
			cooldownNsec  sql.NullInt64
			requiresProbe int
			prevReason    string
			prevSamples   int64
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT success_rate, ewma_latency_ns, queue_depth,
			        cooldown_until_sec, cooldown_until_nsec, requires_probe,
			        cooldown_reason, health_samples
			 FROM accounts WHERE id = ?`,
			accountID,
		).Scan(
			&prevHealth.SuccessRate,
			&ewmaNS,
			&prevHealth.QueueDepth,
			&cooldownSec,
			&cooldownNsec,
			&requiresProbe,
			&prevReason,
			&prevSamples,
		)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("%w: %q", ErrAccountNotFound, accountID)
		}
		if err != nil {
			return fmt.Errorf("ledger: select account health: %w", err)
		}

		prevHealth.EWMALatency = time.Duration(ewmaNS)
		prevHealth.RequiresProbe = requiresProbe != 0
		if cooldownSec.Valid {
			cd := time.Unix(cooldownSec.Int64, cooldownNsec.Int64).UTC()
			prevHealth.CooldownUntil = &cd
		}

		nextHealth, nextSamples, nextReason := computeNextHealth(
			normalizeTime(l.clock()),
			prevHealth,
			prevSamples,
			prevReason,
			succeeded,
			clampedLatency,
		)

		var nextCooldownSec, nextCooldownNsec sql.NullInt64
		if nextHealth.CooldownUntil != nil {
			nextCooldownSec = sql.NullInt64{Int64: nextHealth.CooldownUntil.Unix(), Valid: true}
			nextCooldownNsec = sql.NullInt64{Int64: int64(nextHealth.CooldownUntil.Nanosecond()), Valid: true}
		}

		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET success_rate = ?, ewma_latency_ns = ?,
			     cooldown_until_sec = ?, cooldown_until_nsec = ?,
			     requires_probe = ?, cooldown_reason = ?, health_samples = ?, mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			nextHealth.SuccessRate,
			int64(nextHealth.EWMALatency),
			nextCooldownSec,
			nextCooldownNsec,
			boolToInt(nextHealth.RequiresProbe),
			nextReason,
			nextSamples,
			accountID,
		); err != nil {
			return fmt.Errorf("ledger: update account health outcome: %w", err)
		}
		return nil
	})
}

// Snapshot 返回按账号 ID 排序的全部账号深拷贝快照。
func (l *SQLiteLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	return l.snapshot(ctx, nil)
}

// QuotaSnapshot 在同一个事务内读取账号和版本，保护多账号同步期间的并发变更。
func (l *SQLiteLedger) QuotaSnapshot(ctx context.Context) ([]domain.AccountState, map[string]uint64, error) {
	epochs := make(map[string]uint64)
	accounts, err := l.snapshot(ctx, epochs)
	return accounts, epochs, err
}

func (l *SQLiteLedger) snapshot(ctx context.Context, epochs map[string]uint64) ([]domain.AccountState, error) {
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
			        cooldown_until_sec, cooldown_until_nsec, requires_probe, mutation_epoch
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
				epoch         uint64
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
				&epoch,
			); err != nil {
				_ = rows.Close()
				return fmt.Errorf("ledger: scan account snapshot: %w", err)
			}
			acc.Channel = domain.ChannelKind(channelStr)
			if epochs != nil {
				epochs[acc.ID] = epoch
			}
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
