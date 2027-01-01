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
	return l.AcquireMediaSlot(ctx, accountID, "", bucket, estimatedCost, leaseTTL)
}

// AcquireMediaSlot 在单次 BEGIN IMMEDIATE 事务中按媒体类型（图片/视频）独立校验并发限额并分配预占租约。
func (l *SQLiteLedger) AcquireMediaSlot(
	ctx context.Context,
	accountID string,
	mediaKind domain.MediaKind,
	bucket domain.BucketKind,
	estimatedCost float64,
	leaseTTL time.Duration,
) (Reservation, error) {
	if err := ctx.Err(); err != nil {
		return Reservation{}, err
	}
	if err := validateMediaKind(mediaKind); err != nil {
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
			enabledInt       int
			activeSlots      int
			maxConc          int
			imgConc          int
			vidConc          int
			activeImageSlots int
			activeVideoSlots int
			cooldownSec      sql.NullInt64
			cooldownNsec     sql.NullInt64
			requiresProbeInt int
		)
		err := conn.QueryRowContext(
			ctx,
			`SELECT enabled, active_slots, max_concurrency, image_concurrency, video_concurrency,
			        active_image_slots, active_video_slots, cooldown_until_sec, cooldown_until_nsec, requires_probe
			 FROM accounts WHERE id = ?`,
			accountID,
		).Scan(&enabledInt, &activeSlots, &maxConc, &imgConc, &vidConc, &activeImageSlots, &activeVideoSlots, &cooldownSec, &cooldownNsec, &requiresProbeInt)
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
		if requiresProbeInt != 0 && activeSlots > 0 {
			return fmt.Errorf("%w: account %q active_slots=%d", ErrAccountProbeBusy, accountID, activeSlots)
		}

		if maxConc > 0 && activeSlots >= maxConc {
			return fmt.Errorf("%w: account %q (%d/%d)", ErrConcurrencyLimitReached, accountID, activeSlots, maxConc)
		}
		switch mediaKind {
		case domain.MediaImage:
			if imgConc > 0 && activeImageSlots >= imgConc {
				return fmt.Errorf("%w: account %q image (%d/%d)", ErrConcurrencyLimitReached, accountID, activeImageSlots, imgConc)
			}
		case domain.MediaVideo:
			if vidConc > 0 && activeVideoSlots >= vidConc {
				return fmt.Errorf("%w: account %q video (%d/%d)", ErrConcurrencyLimitReached, accountID, activeVideoSlots, vidConc)
			}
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

		imgDelta := 0
		vidDelta := 0
		switch mediaKind {
		case domain.MediaImage:
			imgDelta = 1
		case domain.MediaVideo:
			vidDelta = 1
		}
		if _, err := conn.ExecContext(
			ctx,
			`UPDATE accounts
			 SET active_slots = active_slots + 1,
			     active_image_slots = active_image_slots + ?,
			     active_video_slots = active_video_slots + ?,
			     mutation_epoch = mutation_epoch + 1
			 WHERE id = ?`,
			imgDelta,
			vidDelta,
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
				id, account_id, bucket_kind, media_kind, estimated, pre_deducted, status,
				reserved_at_sec, reserved_at_nsec, expires_at_sec, expires_at_nsec
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			resID,
			accountID,
			string(bucket),
			string(mediaKind),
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
			MediaKind:  mediaKind,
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
