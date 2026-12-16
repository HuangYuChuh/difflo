package ledger

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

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

		var (
			existingSR      float64
			existingEWMANS  int64
			existingSamples int64
			existingReason  string
			hasExisting     bool
		)
		err = conn.QueryRowContext(
			ctx,
			`SELECT success_rate, ewma_latency_ns, health_samples, cooldown_reason FROM accounts WHERE id = ?`,
			cloned.ID,
		).Scan(&existingSR, &existingEWMANS, &existingSamples, &existingReason)
		if err == nil {
			hasExisting = true
		} else if !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("ledger: query existing account health metadata: %w", err)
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
				cooldown_until_sec, cooldown_until_nsec, requires_probe, cooldown_reason, health_samples
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
				health_samples = excluded.health_samples`,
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
			     requires_probe = ?, cooldown_reason = ?, health_samples = ?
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
