package ledger

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type chargeLedger interface {
	quotaLedger
	PendingChargeMarker
	ConfigureAccount(context.Context, domain.AccountState, uint64) (bool, error)
}

func checkCharge(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func runChargeLedgers(t *testing.T, balance float64, test func(*testing.T, chargeLedger)) {
	t.Helper()
	for _, name := range []string{"memory", "sqlite"} {
		t.Run(name, func(t *testing.T) {
			review := WithPendingChargeReview("kling")
			var l chargeLedger = NewMemoryLedger(review)
			if name == "sqlite" {
				db, err := NewSQLiteLedger(":memory:", review)
				checkCharge(t, err)
				l = db
			}
			t.Cleanup(func() { checkCharge(t, l.Close()) })
			checkCharge(t, l.UpsertAccount(t.Context(), domain.AccountState{
				ID: "studio", Provider: "kling", Enabled: true, MaxConcurrency: 3,
				Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: balance, KnownExact: true}},
			}))
			test(t, l)
		})
	}
}

func reserveOne(t *testing.T, l chargeLedger) Reservation {
	t.Helper()
	r, err := l.AcquireSlot(t.Context(), "studio", domain.BucketMonthlySub, 1, time.Hour)
	checkCharge(t, err)
	return r
}

func syncBalance(t *testing.T, l chargeLedger, balance float64) {
	t.Helper()
	ctx := t.Context()
	rows, epochs, err := l.QuotaSnapshot(ctx)
	checkCharge(t, err)
	acc := rows[0]
	acc.Buckets[0].Remaining = balance
	acc.Buckets[0].KnownExact = true
	ok, err := l.UpsertAccountIfEpoch(ctx, acc, epochs[acc.ID])
	checkCharge(t, err)
	if !ok {
		t.Fatal("未写入官方余额")
	}
}

func assertBalance(t *testing.T, l chargeLedger, balance float64, slots int) domain.CreditBucket {
	t.Helper()
	rows, err := l.Snapshot(t.Context())
	checkCharge(t, err)
	acc := rows[0]
	if acc.ActiveSlots != slots || acc.Buckets[0].Remaining != balance {
		t.Fatalf("余额应为 %v，活跃名额应为 %d，实际 %+v", balance, slots, acc)
	}
	return acc.Buckets[0]
}

func TestMigrateSubmittedReservationsKeepsPaidBalance(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "upgrade.db")
	db, err := NewSQLiteLedger(path)
	checkCharge(t, err)
	checkCharge(t, db.UpsertAccount(ctx, domain.AccountState{
		ID: "studio", Provider: "kling", Enabled: true,
		Buckets: []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 10003, KnownExact: true}},
	}))
	r := reserveOne(t, db)
	checkCharge(t, db.MarkReservationSubmitted(ctx, r.ID, 24))
	// 旧库把实际扣费也记在可退还的字段里。
	_, err = db.db.ExecContext(ctx, `
		ALTER TABLE reservations DROP COLUMN charge_pending;
		ALTER TABLE reservations DROP COLUMN observed_debit;
		ALTER TABLE accounts DROP COLUMN binding_id;
		UPDATE reservations SET pre_deducted = upstream_deducted WHERE submitted = 1`)
	checkCharge(t, err)
	checkCharge(t, db.Close())
	next, err := NewSQLiteLedger(path)
	checkCharge(t, err)
	defer next.Close()
	checkCharge(t, next.Release(ctx, r.ID))
	assertBalance(t, next, 9979, 0)
}

func TestCompletedWithoutChargeWaitsForQuota(t *testing.T) {
	runChargeLedgers(t, 10003, func(t *testing.T, l chargeLedger) {
		ctx := t.Context()
		r := reserveOne(t, l)
		checkCharge(t, l.MarkReservationPending(ctx, r.ID))
		syncBalance(t, l, 9979)
		checkCharge(t, l.CommitPending(ctx, r.ID))
		checkCharge(t, l.CommitPending(ctx, r.ID))
		b := assertBalance(t, l, 9979, 0)
		if b.KnownExact || b.DailyUsed != 1 {
			t.Fatal("缺少费用凭据时只能记录一次用量")
		}
		syncBalance(t, l, 9979)
		if !assertBalance(t, l, 9979, 0).KnownExact {
			t.Fatal("查账应恢复精确余额")
		}
	})
}

func TestPendingChargeReviewIsProviderSpecific(t *testing.T) {
	runChargeLedgers(t, 9979, func(t *testing.T, l chargeLedger) {
		ctx := t.Context()
		rows, err := l.Snapshot(ctx)
		checkCharge(t, err)
		rows[0].Provider = "dreamina"
		checkCharge(t, l.UpsertAccount(ctx, rows[0]))
		r := reserveOne(t, l)
		checkCharge(t, l.MarkReservationPending(ctx, r.ID))
		checkCharge(t, l.Release(ctx, r.ID))
		if !assertBalance(t, l, 9979, 0).KnownExact {
			t.Fatal("未启用逐笔核算的渠道应保留原有精度")
		}
	})
}

func TestPendingChargeRemainsUnverifiedAfterLeaseEnd(t *testing.T) {
	for _, mode := range []string{"release", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			runChargeLedgers(t, 9979, func(t *testing.T, l chargeLedger) {
				ctx := t.Context()
				r := reserveOne(t, l)
				checkCharge(t, l.MarkReservationPending(ctx, r.ID))
				if mode == "release" {
					checkCharge(t, l.Release(ctx, r.ID))
				} else {
					_, err := l.ReclaimExpired(ctx, r.ExpiresAt)
					checkCharge(t, err)
				}
				if b := assertBalance(t, l, 9979, 0); b.KnownExact || b.DailyUsed != 0 {
					t.Fatal("释放名额无法确认上游扣款，也不应记作已完成用量")
				}
				syncBalance(t, l, 9978)
				if !assertBalance(t, l, 9978, 0).KnownExact {
					t.Fatal("再次查账后应恢复精确余额")
				}
			})
		})
	}
}

func TestConcurrentDebitsShareOneObservedDecrease(t *testing.T) {
	runChargeLedgers(t, 10003, func(t *testing.T, l chargeLedger) {
		ctx := t.Context()
		a, b := reserveOne(t, l), reserveOne(t, l)
		syncBalance(t, l, 9979)
		checkCharge(t, l.Commit(ctx, b.ID, 24))
		checkCharge(t, l.Commit(ctx, a.ID, 24))
		assertBalance(t, l, 9955, 0)
	})
}

func TestActualCostConsumesLastCreditsBeforeOtherHolds(t *testing.T) {
	runChargeLedgers(t, 24, func(t *testing.T, l chargeLedger) {
		ctx := t.Context()
		video, other := reserveOne(t, l), reserveOne(t, l)
		checkCharge(t, l.MarkReservationSubmitted(ctx, video.ID, 24))
		checkCharge(t, l.Commit(ctx, video.ID, 24))
		checkCharge(t, l.Release(ctx, other.ID))
		assertBalance(t, l, 0, 0)
	})
}

func TestQuotaBeforeReceiptIsNotASecondDebit(t *testing.T) {
	runChargeLedgers(t, 10003, func(t *testing.T, l chargeLedger) {
		ctx := t.Context()
		video := reserveOne(t, l)
		syncBalance(t, l, 9979)
		other := reserveOne(t, l)
		syncBalance(t, l, 9979)
		checkCharge(t, l.MarkReservationPending(ctx, video.ID))
		rows, epochs, err := l.QuotaSnapshot(ctx)
		checkCharge(t, err)
		ok, err := l.ConfigureAccount(ctx, rows[0], epochs["studio"])
		checkCharge(t, err)
		if !ok || assertBalance(t, l, 9977, 2).KnownExact {
			t.Fatal("未确认的扣款不能被标为精确")
		}
		checkCharge(t, l.Commit(ctx, other.ID, 3))
		checkCharge(t, l.MarkReservationSubmitted(ctx, video.ID, 24))
		checkCharge(t, l.Commit(ctx, video.ID, 24))
		assertBalance(t, l, 9976, 0)
		syncBalance(t, l, 9976)
		if !assertBalance(t, l, 9976, 0).KnownExact {
			t.Fatal("任务结束并查账后余额应恢复精确")
		}
	})
}

func TestKnownDebitSurvivesLeaseEnd(t *testing.T) {
	for _, mode := range []string{"commit", "release", "expiry"} {
		t.Run(mode, func(t *testing.T) {
			runChargeLedgers(t, 10003, func(t *testing.T, l chargeLedger) {
				ctx := t.Context()
				r := reserveOne(t, l)
				checkCharge(t, l.MarkReservationSubmitted(ctx, r.ID, 24))
				assertBalance(t, l, 9979, 1)
				syncBalance(t, l, 9979)
				switch mode {
				case "release":
					checkCharge(t, l.Release(ctx, r.ID))
				case "expiry":
					count, err := l.ReclaimExpired(ctx, r.ExpiresAt)
					checkCharge(t, err)
					if count != 1 {
						t.Fatalf("回收数量为 %d", count)
					}
				case "commit":
					checkCharge(t, l.Commit(ctx, r.ID, 24))
					checkCharge(t, l.Commit(ctx, r.ID, 24))
				}
				assertBalance(t, l, 9979, 0)
			})
		})
	}
}
