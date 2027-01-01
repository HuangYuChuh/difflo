package ledger

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func activeHoldsTx(ctx context.Context, conn *sql.Conn, accountID string) (accountHolds, error) {
	rows, err := conn.QueryContext(ctx, `SELECT id, bucket_kind, media_kind, estimated, pre_deducted, submitted,
		upstream_deducted, charge_pending, observed_debit FROM reservations
		WHERE account_id = ? AND status = ? ORDER BY reserved_at_sec, reserved_at_nsec, id`, accountID, statusActive)
	if err != nil {
		return nil, fmt.Errorf("ledger: query active holds: %w", err)
	}
	defer rows.Close()
	var holds accountHolds
	for rows.Next() {
		h := &reservationHold{}
		r := &h.reservation
		if err := rows.Scan(&r.ID, &r.BucketKind, &r.MediaKind, &r.Estimated, &h.preDeducted, &h.submitted,
			&h.upstreamDeducted, &h.chargePending, &h.observedDebit); err != nil {
			return nil, fmt.Errorf("ledger: scan active hold: %w", err)
		}
		holds = append(holds, h)
	}
	return holds, rows.Err()
}

func chargeTx(ctx context.Context, conn *sql.Conn, accountID, kind, id string, cost *float64, commit bool) error {
	all, err := activeHoldsTx(ctx, conn, accountID)
	if err != nil {
		return err
	}
	b := domain.CreditBucket{Kind: domain.BucketKind(kind)}
	err = conn.QueryRowContext(ctx, `SELECT remaining FROM account_buckets WHERE account_id = ? AND kind = ?`,
		accountID, kind).Scan(&b.Remaining)
	if err != nil {
		return fmt.Errorf("ledger: read bucket on charge: %w", err)
	}
	group := all.forKind(b.Kind)
	for _, h := range group {
		if h.reservation.ID != id {
			continue
		}
		if cost != nil {
			group.charge(&b, h, *cost)
		} else if !h.submitted {
			group.finishPending(&b, h)
		}
		if _, err := conn.ExecContext(ctx,
			`UPDATE account_buckets SET remaining = ?, daily_used = daily_used + ?,
				known_exact = known_exact AND NOT ? WHERE account_id = ? AND kind = ?`,
			b.Remaining, boolToInt(commit), h.chargePending, accountID, kind); err != nil {
			return fmt.Errorf("ledger: charge bucket: %w", err)
		}
		return saveHoldsTx(ctx, conn, group)
	}
	return fmt.Errorf("%w: %q", ErrReservationNotFound, id)
}

func saveHoldsTx(ctx context.Context, conn *sql.Conn, holds accountHolds) error {
	for _, h := range holds {
		if _, err := conn.ExecContext(ctx, `UPDATE reservations SET pre_deducted = ?, submitted = ?,
			upstream_deducted = ?, charge_pending = ?, observed_debit = ? WHERE id = ?`,
			h.preDeducted, h.submitted, h.upstreamDeducted, h.chargePending, h.observedDebit, h.reservation.ID); err != nil {
			return fmt.Errorf("ledger: persist active hold: %w", err)
		}
	}
	return nil
}

func markPendingTx(ctx context.Context, conn *sql.Conn, id string) error {
	if _, err := conn.ExecContext(ctx, `UPDATE reservations SET charge_pending = 1 WHERE id = ?`, id); err != nil {
		return fmt.Errorf("ledger: mark charge pending: %w", err)
	}
	return nil
}
