package ledger

import (
	"context"
	"database/sql"
	"fmt"
	"math"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

// 上游余额已经包含已提交任务的扣费，只需冻结尚未提交的预约。
func applyHold(bucket *domain.CreditBucket, submitted bool, paid, estimated float64) float64 {
	if submitted {
		return paid
	}
	hold := min(estimated, bucket.Remaining)
	bucket.Remaining = sanitizeBalance(bucket.Remaining - hold)
	return hold
}

type bucketHoldTotals struct {
	preDeducted       float64
	submittedUpstream float64
}

func aggregateActivePreDeducted(totals map[string]map[domain.BucketKind]bucketHoldTotals) map[string]map[domain.BucketKind]float64 {
	out := make(map[string]map[domain.BucketKind]float64)
	for accountID, byKind := range totals {
		for kind, t := range byKind {
			delta := math.Max(0, t.preDeducted-t.submittedUpstream)
			if delta <= 0 {
				continue
			}
			byBucket := out[accountID]
			if byBucket == nil {
				byBucket = make(map[domain.BucketKind]float64)
				out[accountID] = byBucket
			}
			byBucket[kind] = sanitizeBalance(delta)
		}
	}
	return out
}

// ActivePreDeducted 返回所有在途活跃租约（status = active）按账号与积分桶净额聚合的尚未被上游实扣的影子冻结额度，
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
			 WHERE status = ? AND (pre_deducted > 0 OR (submitted != 0 AND upstream_deducted > 0))`,
			string(statusActive),
		)
		if qErr != nil {
			return fmt.Errorf("ledger: query active pre_deducted: %w", qErr)
		}
		defer func() {
			_ = rows.Close()
		}()

		totals := make(map[string]map[domain.BucketKind]bucketHoldTotals)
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
			byBucket := totals[accountID]
			if byBucket == nil {
				byBucket = make(map[domain.BucketKind]bucketHoldTotals)
				totals[accountID] = byBucket
			}
			kind := domain.BucketKind(kindStr)
			t := byBucket[kind]
			if preDeducted > 0 {
				t.preDeducted = sanitizeBalance(t.preDeducted + preDeducted)
			}
			if submittedInt != 0 && upstreamDeducted > 0 {
				t.submittedUpstream = sanitizeBalance(t.submittedUpstream + upstreamDeducted)
			}
			byBucket[kind] = t
		}
		if rErr := rows.Err(); rErr != nil {
			return fmt.Errorf("ledger: iterate active pre_deducted: %w", rErr)
		}
		out = aggregateActivePreDeducted(totals)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// ActivePreDeducted 返回内存账本中所有在途活跃租约按账号与积分桶净额聚合的尚未被上游实扣的影子冻结额度。
func (l *MemoryLedger) ActivePreDeducted(ctx context.Context) (map[string]map[domain.BucketKind]float64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	totals := make(map[string]map[domain.BucketKind]bucketHoldTotals)
	for _, rec := range l.active {
		if rec.preDeducted <= 0 && (!rec.submitted || rec.upstreamDeducted <= 0) {
			continue
		}
		byBucket := totals[rec.reservation.AccountID]
		if byBucket == nil {
			byBucket = make(map[domain.BucketKind]bucketHoldTotals)
			totals[rec.reservation.AccountID] = byBucket
		}
		kind := rec.reservation.BucketKind
		t := byBucket[kind]
		if rec.preDeducted > 0 {
			t.preDeducted = sanitizeBalance(t.preDeducted + rec.preDeducted)
		}
		if rec.submitted && rec.upstreamDeducted > 0 {
			t.submittedUpstream = sanitizeBalance(t.submittedUpstream + rec.upstreamDeducted)
		}
		byBucket[kind] = t
	}
	return aggregateActivePreDeducted(totals), nil
}
