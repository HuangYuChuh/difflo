package ledger

import (
	"context"
	"database/sql"
	"fmt"
	"math"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// ActivePreDeducted 返回所有在途活跃租约（status = active）按账号与积分桶聚合的尚未被上游实扣的影子冻结额度，
// 供配置重载/重启恢复时从持久化快照还原当前上游余额基线，避免 UpsertAccount 重复扣减或重复回加在途预占。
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
			`SELECT account_id, bucket_kind, pre_deducted, submitted, upstream_deducted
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
				accountID        string
				kindStr          string
				preDeducted      float64
				submittedInt     int
				upstreamDeducted float64
			)
			if sErr := rows.Scan(&accountID, &kindStr, &preDeducted, &submittedInt, &upstreamDeducted); sErr != nil {
				return fmt.Errorf("ledger: scan active pre_deducted: %w", sErr)
			}
			delta := preDeducted
			if submittedInt != 0 && upstreamDeducted > 0 {
				delta = math.Max(0, preDeducted-upstreamDeducted)
			}
			if delta <= 0 {
				continue
			}
			byBucket := accMap[accountID]
			if byBucket == nil {
				byBucket = make(map[domain.BucketKind]float64)
				accMap[accountID] = byBucket
			}
			kind := domain.BucketKind(kindStr)
			byBucket[kind] = sanitizeBalance(byBucket[kind] + delta)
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

// ActivePreDeducted 返回内存账本中所有在途活跃租约按账号与积分桶聚合的尚未被上游实扣的影子冻结额度。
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
		delta := rec.preDeducted
		if rec.submitted && rec.upstreamDeducted > 0 {
			delta = math.Max(0, rec.preDeducted-rec.upstreamDeducted)
		}
		if delta <= 0 {
			continue
		}
		byBucket := out[rec.reservation.AccountID]
		if byBucket == nil {
			byBucket = make(map[domain.BucketKind]float64)
			out[rec.reservation.AccountID] = byBucket
		}
		kind := rec.reservation.BucketKind
		byBucket[kind] = sanitizeBalance(byBucket[kind] + delta)
	}
	return out, nil
}
