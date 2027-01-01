package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// Commit 幂等结算预占租约，更新最终影子余额与日消耗计数，并在半开探针成功后清除探针标记。
func (l *SQLiteLedger) Commit(ctx context.Context, reservationID string, actualCost float64) error {
	return l.commit(ctx, reservationID, actualCost, true)
}

// CommitPending 在完成时仍无费用凭据的情况下释放名额，保留待查账标记。
func (l *SQLiteLedger) CommitPending(ctx context.Context, reservationID string) error {
	return l.commit(ctx, reservationID, 0, false)
}

func mediaSlotDeltas(mediaKind string) (imgDelta, vidDelta int) {
	switch domain.MediaKind(mediaKind) {
	case domain.MediaImage:
		return 1, 0
	case domain.MediaVideo:
		return 0, 1
	default:
		return 0, 0
	}
}

func (l *SQLiteLedger) commit(ctx context.Context, reservationID string, actualCost float64, known bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := validateActualCost(reservationID, actualCost); err != nil {
		return err
	}

	return l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		var (
			accountID  string
			bucketKind string
			mediaKind  string
			statusStr  string
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT account_id, bucket_kind, media_kind, status FROM reservations WHERE id = ?`,
			reservationID,
		).Scan(&accountID, &bucketKind, &mediaKind, &statusStr)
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

		var cost *float64
		if known {
			cost = &actualCost
		}
		now := normalizeTime(l.clock())
		imgDelta, vidDelta := mediaSlotDeltas(mediaKind)

		var (
			activeSlots      int
			activeImageSlots int
			activeVideoSlots int
			requiresProbe    int
			cooldownSec      sql.NullInt64
			cooldownNsec     sql.NullInt64
		)
		accErr := conn.QueryRowContext(
			ctx,
			`SELECT active_slots, active_image_slots, active_video_slots, requires_probe, cooldown_until_sec, cooldown_until_nsec
			 FROM accounts WHERE id = ?`,
			accountID,
		).Scan(&activeSlots, &activeImageSlots, &activeVideoSlots, &requiresProbe, &cooldownSec, &cooldownNsec)
		if accErr == nil {
			nextSlots := max(0, activeSlots-1)
			nextImgSlots := max(0, activeImageSlots-imgDelta)
			nextVidSlots := max(0, activeVideoSlots-vidDelta)
			cooldownEnded := true
			if cooldownSec.Valid {
				cdTime := time.Unix(cooldownSec.Int64, cooldownNsec.Int64).UTC()
				cooldownEnded = !now.Before(cdTime)
			}
			if requiresProbe != 0 && cooldownEnded {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE accounts
					 SET active_slots = ?, active_image_slots = ?, active_video_slots = ?, requires_probe = 0,
					     cooldown_until_sec = NULL, cooldown_until_nsec = NULL, cooldown_reason = '',
					     mutation_epoch = mutation_epoch + 1
					 WHERE id = ?`,
					nextSlots,
					nextImgSlots,
					nextVidSlots,
					accountID,
				); err != nil {
					return fmt.Errorf("ledger: update account on commit with probe clear: %w", err)
				}
			} else {
				if _, err := conn.ExecContext(
					ctx,
					`UPDATE accounts
					 SET active_slots = ?, active_image_slots = ?, active_video_slots = ?,
					     mutation_epoch = mutation_epoch + 1
					 WHERE id = ?`,
					nextSlots,
					nextImgSlots,
					nextVidSlots,
					accountID,
				); err != nil {
					return fmt.Errorf("ledger: update account slots on commit: %w", err)
				}
			}

			if err := chargeTx(ctx, conn, accountID, bucketKind, reservationID, cost, true); err != nil {
				return err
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
			cost,
			now.Unix(),
			int64(now.Nanosecond()),
			reservationID,
		); err != nil {
			return fmt.Errorf("ledger: mark reservation committed: %w", err)
		}
		return nil
	})
}

func (l *SQLiteLedger) releaseHoldTx(ctx context.Context, conn *sql.Conn, account, bucket string, held float64, pending bool) error {
	if held <= 0 && !pending {
		return nil
	}
	var remaining float64
	var provider string
	err := conn.QueryRowContext(ctx, `SELECT b.remaining, a.provider FROM account_buckets b
		JOIN accounts a ON a.id=b.account_id WHERE b.account_id=? AND b.kind=?`, account, bucket).Scan(&remaining, &provider)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("ledger: read bucket on release: %w", err)
	}
	if held > 0 {
		remaining = sanitizeBalance(remaining + held)
	}
	_, err = conn.ExecContext(ctx, `UPDATE account_buckets SET remaining=?, known_exact=known_exact AND NOT ?
		WHERE account_id=? AND kind=?`, remaining, pending && l.reviewCharges[provider], account, bucket)
	return err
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
			mediaKind   string
			preDeducted float64
			pending     bool
			statusStr   string
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT account_id, bucket_kind, media_kind, pre_deducted, charge_pending, status FROM reservations WHERE id = ?`,
			reservationID,
		).Scan(&accountID, &bucketKind, &mediaKind, &preDeducted, &pending, &statusStr)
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

		imgDelta, vidDelta := mediaSlotDeltas(mediaKind)
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END,
			     active_image_slots = CASE WHEN active_image_slots >= ? THEN active_image_slots - ? ELSE 0 END,
			     active_video_slots = CASE WHEN active_video_slots >= ? THEN active_video_slots - ? ELSE 0 END,
			     mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			imgDelta, imgDelta,
			vidDelta, vidDelta,
			accountID,
		); err != nil {
			return fmt.Errorf("ledger: decrement active_slots on release: %w", err)
		}

		if err := l.releaseHoldTx(ctx, conn, accountID, bucketKind, preDeducted, pending); err != nil {
			return fmt.Errorf("ledger: release bucket: %w", err)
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
			mediaKind   string
			preDeducted float64
			pending     bool
		}

		rows, err := conn.QueryContext(
			ctx,
			`SELECT id, account_id, bucket_kind, media_kind, pre_deducted, charge_pending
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
			if err := rows.Scan(&item.id, &item.accountID, &item.bucketKind, &item.mediaKind, &item.preDeducted, &item.pending); err != nil {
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
			imgDelta, vidDelta := mediaSlotDeltas(item.mediaKind)
			if _, err := conn.ExecContext(
				ctx,
				`UPDATE accounts
				 SET active_slots = CASE WHEN active_slots > 0 THEN active_slots - 1 ELSE 0 END,
				     active_image_slots = CASE WHEN active_image_slots >= ? THEN active_image_slots - ? ELSE 0 END,
				     active_video_slots = CASE WHEN active_video_slots >= ? THEN active_video_slots - ? ELSE 0 END,
				     mutation_epoch = mutation_epoch + 1
				 WHERE id = ?`,
				imgDelta, imgDelta,
				vidDelta, vidDelta,
				item.accountID,
			); err != nil {
				return fmt.Errorf("ledger: reclaim account slot %q: %w", item.accountID, err)
			}
			if err := l.releaseHoldTx(ctx, conn, item.accountID, item.bucketKind, item.preDeducted, item.pending); err != nil {
				return fmt.Errorf("ledger: reclaim bucket balance %q/%q: %w", item.accountID, item.bucketKind, err)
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
