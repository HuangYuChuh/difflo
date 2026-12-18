package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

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
			`UPDATE accounts SET active_slots = active_slots + 1, mutation_epoch = mutation_epoch + 1 WHERE id = ?`,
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
