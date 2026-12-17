package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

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
					     cooldown_until_sec = NULL, cooldown_until_nsec = NULL, cooldown_reason = '',
					     mutation_epoch = mutation_epoch + 1
					 WHERE id = ?`,
					nextSlots,
					accountID,
				); err != nil {
					return fmt.Errorf("ledger: update account on commit with probe clear: %w", err)
				}
			} else {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE accounts SET active_slots = ?, mutation_epoch = mutation_epoch + 1 WHERE id = ?`,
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
			 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END,
			     mutation_epoch = mutation_epoch + 1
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
				 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END,
				     mutation_epoch = mutation_epoch + 1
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
