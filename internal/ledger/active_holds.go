package ledger

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type reservationHold struct {
	reservation      Reservation
	preDeducted      float64 // 仍冻结的余额，只有这一部分允许退回
	chargePending    bool    // 已受理，费用尚未确认
	submitted        bool    // 已确认费用，包含明确的零费用
	upstreamDeducted float64
	observedDebit    float64 // 预约期间查账已反映、尚无法归属到具体任务的余额下降
}

type accountHolds []*reservationHold

func (hs accountHolds) slotCounts() (total, image, video int) {
	total = len(hs)
	for _, h := range hs {
		switch h.reservation.MediaKind {
		case domain.MediaImage:
			image++
		case domain.MediaVideo:
			video++
		}
	}
	return total, image, video
}

// 先还原整个积分桶，再扣除未入账的费用并重新分配剩余冻结，避免余额截断后凭空退款。
func (hs accountHolds) charge(b *domain.CreditBucket, target *reservationHold, cost float64) {
	gross := hs.gross(b.Remaining)
	delta := sanitizeBalance(cost - target.upstreamDeducted)
	observed := target.observedDebit
	covered := min(delta, observed)
	if covered > 0 {
		// 按时间从早到晚抵扣。同一笔余额下降只能被一个任务使用一次。
		for _, h := range hs {
			older := max(0, h.observedDebit-observed)
			shared := min(h.observedDebit, observed-covered)
			h.observedDebit = sanitizeBalance(older + shared)
		}
	}
	target.observedDebit = 0
	target.chargePending = false
	target.submitted = true
	target.upstreamDeducted = max(target.upstreamDeducted, cost)
	b.Remaining = hs.freeze(sanitizeBalance(gross - (delta - covered)))
}

func (hs accountHolds) forKind(kind domain.BucketKind) accountHolds {
	var group accountHolds
	for _, h := range hs {
		if h.reservation.BucketKind == kind {
			group = append(group, h)
		}
	}
	return group
}

func (hs accountHolds) finishPending(b *domain.CreditBucket, target *reservationHold) {
	// 移除本次预占，实际扣款等待查账确认。
	gross := hs.gross(b.Remaining)
	target.preDeducted = 0
	target.chargePending = true
	var remaining accountHolds
	for _, h := range hs {
		if h != target {
			remaining = append(remaining, h)
		}
	}
	b.Remaining = remaining.freeze(gross)
	b.KnownExact = false
}

// 重新读取配置时，账本已经冻结了所有在途额度，只更新配额上限。
func configuredBuckets(existing, incoming []domain.CreditBucket) []domain.CreditBucket {
	if len(incoming) == 0 {
		return cloneAccountState(domain.AccountState{Buckets: existing}).Buckets
	}
	for i, b := range incoming {
		for _, prev := range existing {
			if prev.Kind == b.Kind {
				prev.DailySoftLimit = b.DailySoftLimit
				incoming[i] = prev
				break
			}
		}
	}
	return incoming
}

func (hs accountHolds) gross(remaining float64) float64 {
	for _, h := range hs {
		remaining += h.preDeducted
	}
	return sanitizeBalance(remaining)
}

func (hs accountHolds) freeze(gross float64) float64 {
	for _, h := range hs {
		h.preDeducted = 0
		if !h.submitted {
			h.preDeducted = min(h.reservation.Estimated, gross)
			gross = sanitizeBalance(gross - h.preDeducted)
		}
	}
	return gross
}

func (hs accountHolds) rebase(existing, incoming []domain.CreditBucket, syncQuota bool, now time.Time) {
	previous := make(map[domain.BucketKind]domain.CreditBucket)
	for _, b := range existing {
		previous[b.Kind] = b
	}
	seen := make(map[domain.BucketKind]bool)
	for i := range incoming {
		b := &incoming[i]
		group := hs.forKind(b.Kind)
		if prev, ok := previous[b.Kind]; ok && syncQuota {
			group.observe(prev, b, now)
		}
		b.Remaining = group.freeze(b.Remaining)
		seen[b.Kind] = true
	}
	if !syncQuota {
		for _, h := range hs {
			if !seen[h.reservation.BucketKind] {
				h.preDeducted = 0
				h.observedDebit = 0
			}
		}
	}
}

// 查到的余额可能已包含尚未返回回执的扣款。只有当时在途的任务才能抵扣这笔差额。
func (hs accountHolds) observe(prev domain.CreditBucket, live *domain.CreditBucket, now time.Time) {
	drop := hs.gross(prev.Remaining) - live.Remaining
	for _, h := range hs {
		if h.submitted {
			continue
		}
		if isBucketWindowRolledOver(prev, *live, now) {
			h.observedDebit = 0
		} else {
			h.observedDebit = sanitizeBalance(h.observedDebit + drop)
		}
		if h.observedDebit > 0 {
			live.KnownExact = false
		}
	}
}

// ActivePreDeducted 只统计尚未受理的预约。已受理但费用未知的保留额单独记账。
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
			`SELECT account_id, bucket_kind, SUM(pre_deducted)
			 FROM reservations
			 WHERE status = ? AND submitted = 0 AND charge_pending = 0 AND pre_deducted > 0
			 GROUP BY account_id, bucket_kind`,
			string(statusActive),
		)
		if qErr != nil {
			return fmt.Errorf("ledger: query active pre_deducted: %w", qErr)
		}
		defer func() {
			_ = rows.Close()
		}()

		out = make(map[string]map[domain.BucketKind]float64)
		for rows.Next() {
			var accountID string
			var kindStr domain.BucketKind
			var preDeducted float64
			if sErr := rows.Scan(&accountID, &kindStr, &preDeducted); sErr != nil {
				return fmt.Errorf("ledger: scan active pre_deducted: %w", sErr)
			}
			addHold(out, accountID, kindStr, preDeducted)
		}
		if rErr := rows.Err(); rErr != nil {
			return fmt.Errorf("ledger: iterate active pre_deducted: %w", rErr)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func addHold(out map[string]map[domain.BucketKind]float64, id string, kind domain.BucketKind, amount float64) {
	if out[id] == nil {
		out[id] = make(map[domain.BucketKind]float64)
	}
	out[id][kind] = sanitizeBalance(out[id][kind] + amount)
}

// ActivePreDeducted 只统计尚未受理的预约。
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
		if !rec.submitted && !rec.chargePending && rec.preDeducted > 0 {
			addHold(out, rec.reservation.AccountID, rec.reservation.BucketKind, rec.preDeducted)
		}
	}
	return out, nil
}
