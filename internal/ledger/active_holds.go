package ledger

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// ActivePreDeducted 返回所有在途活跃租约（status = active）按账号与积分桶聚合的已预扣影子额度，
// 供配置重载/重启恢复时还原未预扣基线余额，避免 UpsertAccount 重复扣减在途预占。
func (l *SQLiteLedger) ActivePreDeducted(ctx context.Context) (map[string]map[domain.BucketKind]float64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var out map[string]map[domain.BucketKind]float64
	err := l.withImmediateTx(ctx, func(conn *sql.Conn) error {
		rows, qErr := conn.QueryContext(
			ctx,
			`SELECT account_id, bucket_kind, pre_deducted
			 FROM reservations
			 WHERE status = ? AND pre_deducted > 0`,
			string(statusActive),
		)
		if qErr != nil {
			return fmt.Errorf("ledger: query active pre_deducted: %w", qErr)
		}
		defer func() {
			_ = rows.Close()
		}()

		accMap := make(map[string]map[domain.BucketKind]float64)
		for rows.Next() {
			var (
				accountID   string
				kindStr     string
				preDeducted float64
			)
			if sErr := rows.Scan(&accountID, &kindStr, &preDeducted); sErr != nil {
				return fmt.Errorf("ledger: scan active pre_deducted: %w", sErr)
			}
			byBucket := accMap[accountID]
			if byBucket == nil {
				byBucket = make(map[domain.BucketKind]float64)
				accMap[accountID] = byBucket
			}
			kind := domain.BucketKind(kindStr)
			byBucket[kind] = sanitizeBalance(byBucket[kind] + preDeducted)
		}
		if rErr := rows.Err(); rErr != nil {
			return fmt.Errorf("ledger: iterate active pre_deducted: %w", rErr)
		}
		out = accMap
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ActivePreDeducted 返回内存账本中所有在途活跃租约按账号与积分桶聚合的已预扣影子额度。
func (l *MemoryLedger) ActivePreDeducted(ctx context.Context) (map[string]map[domain.BucketKind]float64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	out := make(map[string]map[domain.BucketKind]float64)
	for _, rec := range l.active {
		if rec.preDeducted <= 0 {
			continue
		}
		byBucket := out[rec.reservation.AccountID]
		if byBucket == nil {
			byBucket = make(map[domain.BucketKind]float64)
			out[rec.reservation.AccountID] = byBucket
		}
		kind := rec.reservation.BucketKind
		byBucket[kind] = sanitizeBalance(byBucket[kind] + rec.preDeducted)
	}
	return out, nil
}
