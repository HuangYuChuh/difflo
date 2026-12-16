package ledger

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type managedLedger interface {
	Ledger
	UpsertAccount(ctx context.Context, state domain.AccountState) error
	CooldownReason(ctx context.Context, accountID string) (string, error)
	Close() error
}

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(initial time.Time) *fakeClock {
	return &fakeClock{now: normalizeTime(initial)}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return c.now
}

type ledgerFactory struct {
	name string
	open func(t *testing.T, clock *fakeClock) managedLedger
}

func allLedgerFactories() []ledgerFactory {
	return []ledgerFactory{
		{
			name: "MemoryLedger",
			open: func(t *testing.T, clock *fakeClock) managedLedger {
				t.Helper()
				l := NewMemoryLedger(WithClock(clock.Now))
				t.Cleanup(func() { _ = l.Close() })
				return l
			},
		},
		{
			name: "SQLiteLedger_File",
			open: func(t *testing.T, clock *fakeClock) managedLedger {
				t.Helper()
				dbPath := filepath.Join(t.TempDir(), "difflo-ledger.db")
				l, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
				if err != nil {
					t.Fatalf("NewSQLiteLedger(%q): %v", dbPath, err)
				}
				t.Cleanup(func() { _ = l.Close() })
				return l
			},
		},
		{
			name: "SQLiteLedger_Memory",
			open: func(t *testing.T, clock *fakeClock) managedLedger {
				t.Helper()
				l, err := NewSQLiteLedger(":memory:", WithClock(clock.Now))
				if err != nil {
					t.Fatalf("NewSQLiteLedger(:memory:): %v", err)
				}
				t.Cleanup(func() { _ = l.Close() })
				return l
			},
		},
	}
}

func sampleAccount(id string, resetsAt time.Time) domain.AccountState {
	rt := normalizeTime(resetsAt)
	return domain.AccountState{
		ID:             id,
		Provider:       "kling",
		Alias:          "studio-main",
		Channel:        domain.ChannelOfficialMCP,
		Enabled:        true,
		Priority:       10,
		MaxConcurrency: 2,
		Capabilities: domain.CapabilitySet{
			MediaKinds:     []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
			Models:         []string{"kling-v2", "kling-v2-master"},
			AspectRatios:   []string{"16:9", "9:16", "1:1"},
			Resolutions:    []string{"1080p"},
			MaxDurationSec: 10,
			MaxReferences:  4,
			SupportsRelax:  true,
		},
		Buckets: []domain.CreditBucket{
			{
				Kind:           domain.BucketDailyFree,
				Remaining:      60,
				KnownExact:     true,
				DailySoftLimit: 3,
				DailyUsed:      0,
				ResetsAt:       &rt,
			},
			{
				Kind:           domain.BucketMonthlySub,
				Remaining:      500,
				KnownExact:     true,
				DailySoftLimit: 0,
				DailyUsed:      0,
				ResetsAt:       &rt,
			},
			{
				Kind:           domain.BucketRelaxFree,
				Remaining:      0,
				KnownExact:     false,
				DailySoftLimit: 2,
				DailyUsed:      0,
			},
		},
		Health: domain.HealthSnapshot{
			SuccessRate: 0.98,
			EWMALatency: 12 * time.Second,
			QueueDepth:  1,
		},
	}
}

func TestLedgerContract_SnapshotDeepCopyAndActiveSlotSync(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 2, 0, 0, 123456000, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			acc := sampleAccount("acc-b", baseTime.Add(24*time.Hour))
			accA := sampleAccount("acc-a", baseTime.Add(12*time.Hour))
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatalf("UpsertAccount acc-b: %v", err)
			}
			if err := l.UpsertAccount(ctx, accA); err != nil {
				t.Fatalf("UpsertAccount acc-a: %v", err)
			}

			acc.Capabilities.Models[0] = "TAMPERED_INPUT"
			acc.Buckets[0].Remaining = 99999
			*acc.Buckets[0].ResetsAt = baseTime.Add(999 * time.Hour)

			snap1, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 1: %v", err)
			}
			if len(snap1) != 2 || snap1[0].ID != "acc-a" || snap1[1].ID != "acc-b" {
				t.Fatalf("Snapshot order mismatch: got IDs [%s, %s]", snap1[0].ID, snap1[1].ID)
			}
			if snap1[1].Capabilities.Models[0] != "kling-v2" || snap1[1].Buckets[0].Remaining != 60 {
				t.Fatalf("UpsertAccount failed to isolate caller input mutations: %+v", snap1[1])
			}

			snap1[1].Capabilities.Models[0] = "TAMPERED_SNAPSHOT"
			snap1[1].Buckets[0].Remaining = 0
			*snap1[1].Buckets[0].ResetsAt = time.Time{}

			snap2, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 2: %v", err)
			}
			if snap2[1].Capabilities.Models[0] != "kling-v2" || snap2[1].Buckets[0].Remaining != 60 {
				t.Fatalf("Snapshot failed to return deep copy: %+v", snap2[1])
			}

			res, err := l.AcquireSlot(ctx, "acc-b", domain.BucketMonthlySub, 50, 2*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot: %v", err)
			}

			updated := sampleAccount("acc-b", baseTime.Add(24*time.Hour))
			updated.ActiveSlots = 0
			updated.MaxConcurrency = 5
			updated.Buckets[1].Remaining = 450
			if err := l.UpsertAccount(ctx, updated); err != nil {
				t.Fatalf("UpsertAccount with active lease: %v", err)
			}

			snap3, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 3: %v", err)
			}
			if snap3[1].ActiveSlots != 1 || snap3[1].MaxConcurrency != 5 {
				t.Fatalf("ActiveSlots sync mismatch after UpsertAccount: got slots=%d max=%d, want 1 and 5", snap3[1].ActiveSlots, snap3[1].MaxConcurrency)
			}

			if err := l.Release(ctx, res.ID); err != nil {
				t.Fatalf("Release after UpsertAccount: %v", err)
			}
			snap4, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 4: %v", err)
			}
			if snap4[1].ActiveSlots != 0 {
				t.Fatalf("ActiveSlots after Release = %d, want 0", snap4[1].ActiveSlots)
			}
		})
	}
}

func TestLedgerContract_PreconditionsLifecycleAndIdempotency(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 4, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			if err := l.UpsertAccount(ctx, domain.AccountState{}); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("UpsertAccount(empty ID) err = %v, want ErrInvalidArgument", err)
			}
			dupBuckets := sampleAccount("dup", baseTime)
			dupBuckets.Buckets = append(dupBuckets.Buckets, dupBuckets.Buckets[0])
			if err := l.UpsertAccount(ctx, dupBuckets); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("UpsertAccount(duplicate bucket) err = %v, want ErrInvalidArgument", err)
			}

			if _, err := l.AcquireSlot(ctx, "", domain.BucketDailyFree, 1, time.Minute); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("empty accountID err = %v, want ErrInvalidArgument", err)
			}
			if _, err := l.AcquireSlot(ctx, "x", "", 1, time.Minute); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("empty bucket err = %v, want ErrInvalidArgument", err)
			}
			if _, err := l.AcquireSlot(ctx, "x", domain.BucketDailyFree, -1, time.Minute); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("negative cost err = %v, want ErrInvalidArgument", err)
			}
			if _, err := l.AcquireSlot(ctx, "x", domain.BucketDailyFree, math.NaN(), time.Minute); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("NaN cost err = %v, want ErrInvalidArgument", err)
			}
			if _, err := l.AcquireSlot(ctx, "x", domain.BucketDailyFree, 1, 0); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("zero TTL err = %v, want ErrInvalidArgument", err)
			}
			if _, err := l.AcquireSlot(ctx, "missing", domain.BucketDailyFree, 1, time.Minute); !errors.Is(err, ErrAccountNotFound) {
				t.Fatalf("missing account err = %v, want ErrAccountNotFound", err)
			}

			disabledAcc := sampleAccount("acc-disabled", baseTime.Add(time.Hour))
			disabledAcc.Enabled = false
			if err := l.UpsertAccount(ctx, disabledAcc); err != nil {
				t.Fatalf("UpsertAccount disabled: %v", err)
			}
			if _, err := l.AcquireSlot(ctx, "acc-disabled", domain.BucketDailyFree, 1, time.Minute); !errors.Is(err, ErrAccountDisabled) {
				t.Fatalf("disabled account err = %v, want ErrAccountDisabled", err)
			}

			acc := sampleAccount("acc-1", baseTime.Add(24*time.Hour))
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatalf("UpsertAccount acc-1: %v", err)
			}

			if _, err := l.AcquireSlot(ctx, "acc-1", domain.BucketPaygCash, 10, time.Minute); !errors.Is(err, ErrBucketNotFound) {
				t.Fatalf("missing bucket err = %v, want ErrBucketNotFound", err)
			}
			if _, err := l.AcquireSlot(ctx, "acc-1", domain.BucketDailyFree, 61, time.Minute); !errors.Is(err, ErrInsufficientBalance) {
				t.Fatalf("insufficient balance err = %v, want ErrInsufficientBalance", err)
			}

			res1, err := l.AcquireSlot(ctx, "acc-1", domain.BucketDailyFree, 25, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot res1: %v", err)
			}
			if !res1.ReservedAt.Equal(baseTime) || !res1.ExpiresAt.Equal(baseTime.Add(5*time.Minute)) {
				t.Fatalf("res1 timestamps = (%v, %v), want (%v, %v)", res1.ReservedAt, res1.ExpiresAt, baseTime, baseTime.Add(5*time.Minute))
			}

			res2, err := l.AcquireSlot(ctx, "acc-1", domain.BucketDailyFree, 20, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot res2: %v", err)
			}

			if _, err := l.AcquireSlot(ctx, "acc-1", domain.BucketMonthlySub, 10, 5*time.Minute); !errors.Is(err, ErrConcurrencyLimitReached) {
				t.Fatalf("3rd concurrent slot err = %v, want ErrConcurrencyLimitReached", err)
			}

			if err := l.Commit(ctx, res1.ID, 15); err != nil {
				t.Fatalf("Commit res1: %v", err)
			}
			if err := l.Commit(ctx, res1.ID, 15); err != nil {
				t.Fatalf("Idempotent duplicate Commit res1: %v", err)
			}
			if err := l.Release(ctx, res1.ID); !errors.Is(err, ErrReservationAlreadyCommitted) {
				t.Fatalf("Release on committed res1 err = %v, want ErrReservationAlreadyCommitted", err)
			}

			if err := l.Release(ctx, res2.ID); err != nil {
				t.Fatalf("Release res2: %v", err)
			}
			if err := l.Release(ctx, res2.ID); err != nil {
				t.Fatalf("Idempotent duplicate Release res2: %v", err)
			}
			if err := l.Commit(ctx, res2.ID, 20); !errors.Is(err, ErrReservationAlreadyReleased) {
				t.Fatalf("Commit on released res2 err = %v, want ErrReservationAlreadyReleased", err)
			}

			snap, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			var gotAcc domain.AccountState
			for _, a := range snap {
				if a.ID == "acc-1" {
					gotAcc = a
				}
			}
			if gotAcc.ActiveSlots != 0 {
				t.Fatalf("ActiveSlots = %d, want 0", gotAcc.ActiveSlots)
			}
			if gotAcc.Buckets[0].Remaining != 45 || gotAcc.Buckets[0].DailyUsed != 1 {
				t.Fatalf("DailyFree bucket = %+v, want Remaining=45 DailyUsed=1", gotAcc.Buckets[0])
			}

			res3, err := l.AcquireSlot(ctx, "acc-1", domain.BucketDailyFree, 10, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot res3: %v", err)
			}
			if err := l.Commit(ctx, res3.ID, 100); err != nil {
				t.Fatalf("Commit res3 overdraft: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			for _, a := range snap {
				if a.ID == "acc-1" {
					gotAcc = a
				}
			}
			if gotAcc.Buckets[0].Remaining != 0 || gotAcc.Buckets[0].DailyUsed != 2 {
				t.Fatalf("DailyFree after overdraft commit = %+v, want Remaining=0 DailyUsed=2", gotAcc.Buckets[0])
			}

			rRelax1, err := l.AcquireSlot(ctx, "acc-1", domain.BucketRelaxFree, 0, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot relax1: %v", err)
			}
			rRelax2, err := l.AcquireSlot(ctx, "acc-1", domain.BucketRelaxFree, 0, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot relax2: %v", err)
			}
			if err := l.Commit(ctx, rRelax1.ID, 0); err != nil {
				t.Fatalf("Commit relax1: %v", err)
			}
			if _, err := l.AcquireSlot(ctx, "acc-1", domain.BucketRelaxFree, 0, 5*time.Minute); !errors.Is(err, ErrDailySoftLimitReached) {
				t.Fatalf("AcquireSlot above DailySoftLimit err = %v, want ErrDailySoftLimitReached", err)
			}
			if err := l.Release(ctx, rRelax2.ID); err != nil {
				t.Fatalf("Release relax2: %v", err)
			}

			if err := l.Commit(ctx, "res_nonexistent", 1); !errors.Is(err, ErrReservationNotFound) {
				t.Fatalf("Commit unknown ID err = %v, want ErrReservationNotFound", err)
			}
			if err := l.Release(ctx, "res_nonexistent"); !errors.Is(err, ErrReservationNotFound) {
				t.Fatalf("Release unknown ID err = %v, want ErrReservationNotFound", err)
			}
		})
	}
}

func TestLedgerContract_ReclaimExpiredAndCooldownProbe(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 6, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			acc := sampleAccount("acc-probe", baseTime.Add(24*time.Hour))
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatalf("UpsertAccount: %v", err)
			}

			shortLease, err := l.AcquireSlot(ctx, "acc-probe", domain.BucketMonthlySub, 100, 30*time.Second)
			if err != nil {
				t.Fatalf("AcquireSlot shortLease: %v", err)
			}
			longLease, err := l.AcquireSlot(ctx, "acc-probe", domain.BucketMonthlySub, 80, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot longLease: %v", err)
			}

			now30 := clock.Advance(30 * time.Second)
			reclaimed, err := l.ReclaimExpired(ctx, now30)
			if err != nil || reclaimed != 1 {
				t.Fatalf("ReclaimExpired(+30s) = (%d, %v), want (1, nil)", reclaimed, err)
			}
			reclaimedAgain, err := l.ReclaimExpired(ctx, now30)
			if err != nil || reclaimedAgain != 0 {
				t.Fatalf("second ReclaimExpired(+30s) = (%d, %v), want (0, nil)", reclaimedAgain, err)
			}

			if err := l.Commit(ctx, shortLease.ID, 100); !errors.Is(err, ErrReservationExpired) {
				t.Fatalf("late Commit on expired lease err = %v, want ErrReservationExpired", err)
			}
			if err := l.Release(ctx, shortLease.ID); !errors.Is(err, ErrReservationExpired) {
				t.Fatalf("late Release on expired lease err = %v, want ErrReservationExpired", err)
			}

			snap, _ := l.Snapshot(ctx)
			if snap[0].ActiveSlots != 1 || snap[0].Buckets[1].Remaining != 420 {
				t.Fatalf("state after 1st reclaim: ActiveSlots=%d Remaining=%.1f, want 1 and 420", snap[0].ActiveSlots, snap[0].Buckets[1].Remaining)
			}

			if err := l.Commit(ctx, longLease.ID, 80); err != nil {
				t.Fatalf("Commit longLease: %v", err)
			}

			if err := l.MarkCooldown(ctx, "missing", time.Minute, "rate_limit"); !errors.Is(err, ErrAccountNotFound) {
				t.Fatalf("MarkCooldown missing err = %v, want ErrAccountNotFound", err)
			}
			if err := l.MarkCooldown(ctx, "acc-probe", 0, "bad"); !errors.Is(err, ErrInvalidArgument) {
				t.Fatalf("MarkCooldown zero duration err = %v, want ErrInvalidArgument", err)
			}

			if err := l.MarkCooldown(ctx, "acc-probe", 2*time.Minute, "upstream_429_rate_limited"); err != nil {
				t.Fatalf("MarkCooldown: %v", err)
			}
			reason, err := l.CooldownReason(ctx, "acc-probe")
			if err != nil || reason != "upstream_429_rate_limited" {
				t.Fatalf("CooldownReason = (%q, %v), want upstream_429_rate_limited", reason, err)
			}

			clock.Advance(1 * time.Minute)
			if _, err := l.AcquireSlot(ctx, "acc-probe", domain.BucketMonthlySub, 10, time.Minute); !errors.Is(err, ErrAccountInCooldown) {
				t.Fatalf("AcquireSlot during cooldown err = %v, want ErrAccountInCooldown", err)
			}

			clock.Advance(1 * time.Minute)
			snapHalfOpen, _ := l.Snapshot(ctx)
			if !snapHalfOpen[0].Health.RequiresProbe {
				t.Fatalf("RequiresProbe should remain true at half-open boundary before probe commits")
			}

			failedProbe, err := l.AcquireSlot(ctx, "acc-probe", domain.BucketMonthlySub, 10, time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot half-open probe 1: %v", err)
			}
			if err := l.Release(ctx, failedProbe.ID); err != nil {
				t.Fatalf("Release failedProbe: %v", err)
			}
			snapAfterFailedProbe, _ := l.Snapshot(ctx)
			if !snapAfterFailedProbe[0].Health.RequiresProbe {
				t.Fatalf("RequiresProbe cleared prematurely on Release")
			}

			okProbe, err := l.AcquireSlot(ctx, "acc-probe", domain.BucketMonthlySub, 10, time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot half-open probe 2: %v", err)
			}
			if err := l.Commit(ctx, okProbe.ID, 10); err != nil {
				t.Fatalf("Commit okProbe: %v", err)
			}

			snapRecovered, _ := l.Snapshot(ctx)
			if snapRecovered[0].Health.RequiresProbe || snapRecovered[0].Health.CooldownUntil != nil {
				t.Fatalf("probe recovery failed: Health = %+v, want RequiresProbe=false CooldownUntil=nil", snapRecovered[0].Health)
			}
		})
	}
}

func TestMemoryAndSQLiteBehavioralParity(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	baseTime := time.Date(2026, 12, 16, 8, 0, 0, 0, time.UTC)
	memClock := newFakeClock(baseTime)
	sqlClock := newFakeClock(baseTime)

	mem := NewMemoryLedger(WithClock(memClock.Now))
	defer func() { _ = mem.Close() }()

	sqlLedger, err := NewSQLiteLedger(filepath.Join(t.TempDir(), "parity.db"), WithClock(sqlClock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	defer func() { _ = sqlLedger.Close() }()

	seed := sampleAccount("acc-parity", baseTime.Add(12*time.Hour))
	if err := mem.UpsertAccount(ctx, seed); err != nil {
		t.Fatalf("mem.UpsertAccount: %v", err)
	}
	if err := sqlLedger.UpsertAccount(ctx, seed); err != nil {
		t.Fatalf("sql.UpsertAccount: %v", err)
	}

	rMem1, err1 := mem.AcquireSlot(ctx, "acc-parity", domain.BucketMonthlySub, 45.5, time.Minute)
	rSQL1, err2 := sqlLedger.AcquireSlot(ctx, "acc-parity", domain.BucketMonthlySub, 45.5, time.Minute)
	if err1 != nil || err2 != nil {
		t.Fatalf("AcquireSlot parity errors: mem=%v sql=%v", err1, err2)
	}

	rMem2, _ := mem.AcquireSlot(ctx, "acc-parity", domain.BucketDailyFree, 12.5, 10*time.Second)
	rSQL2, _ := sqlLedger.AcquireSlot(ctx, "acc-parity", domain.BucketDailyFree, 12.5, 10*time.Second)

	memClock.Advance(15 * time.Second)
	sqlClock.Advance(15 * time.Second)

	nMem, _ := mem.ReclaimExpired(ctx, memClock.Now())
	nSQL, _ := sqlLedger.ReclaimExpired(ctx, sqlClock.Now())
	if nMem != nSQL || nMem != 1 {
		t.Fatalf("ReclaimExpired parity mismatch: mem=%d sql=%d", nMem, nSQL)
	}

	if !errors.Is(mem.Commit(ctx, rMem2.ID, 5), ErrReservationExpired) || !errors.Is(sqlLedger.Commit(ctx, rSQL2.ID, 5), ErrReservationExpired) {
		t.Fatalf("expired commit parity mismatch")
	}

	_ = mem.Commit(ctx, rMem1.ID, 50.0)
	_ = sqlLedger.Commit(ctx, rSQL1.ID, 50.0)

	_ = mem.MarkCooldown(ctx, "acc-parity", 30*time.Second, "parity_cooldown")
	_ = sqlLedger.MarkCooldown(ctx, "acc-parity", 30*time.Second, "parity_cooldown")

	sMem, err1 := mem.Snapshot(ctx)
	sSQL, err2 := sqlLedger.Snapshot(ctx)
	if err1 != nil || err2 != nil {
		t.Fatalf("Snapshot errors: mem=%v sql=%v", err1, err2)
	}
	if !reflect.DeepEqual(sMem, sSQL) {
		t.Fatalf("Snapshot parity mismatch:\nmem=%#v\nsql=%#v", sMem, sSQL)
	}
}

func TestSQLiteLedger_WALPragmasAndCrashRecoveryReopen(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dir := t.TempDir()
	dbPath := filepath.Join(dir, "sub dir with spaces", "persistent ledger.sqlite")
	baseTime := time.Date(2026, 12, 16, 9, 0, 0, 0, time.UTC)
	clock := newFakeClock(baseTime)

	l1, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger open 1: %v", err)
	}

	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("expected sqlite file at %q: %v", dbPath, err)
	}

	mode, err := l1.JournalMode(ctx)
	if err != nil || mode != "wal" {
		t.Fatalf("JournalMode = (%q, %v), want (\"wal\", nil)", mode, err)
	}
	timeout, err := l1.BusyTimeoutMS(ctx)
	if err != nil || timeout != sqliteBusyTimeoutMS {
		t.Fatalf("BusyTimeoutMS = (%d, %v), want (%d, nil)", timeout, err, sqliteBusyTimeoutMS)
	}

	acc := sampleAccount("acc-persist", baseTime.Add(24*time.Hour))
	acc.MaxConcurrency = 3
	if err := l1.UpsertAccount(ctx, acc); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	resCommitBeforeClose, err := l1.AcquireSlot(ctx, "acc-persist", domain.BucketMonthlySub, 100, 10*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot 1: %v", err)
	}
	if err := l1.Commit(ctx, resCommitBeforeClose.ID, 90); err != nil {
		t.Fatalf("Commit before close: %v", err)
	}

	resInFlightAcrossRestart, err := l1.AcquireSlot(ctx, "acc-persist", domain.BucketMonthlySub, 60, 10*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot 2: %v", err)
	}
	resToExpireAcrossRestart, err := l1.AcquireSlot(ctx, "acc-persist", domain.BucketDailyFree, 20, 1*time.Minute)
	if err != nil {
		t.Fatalf("AcquireSlot 3: %v", err)
	}

	if err := l1.MarkCooldown(ctx, "acc-persist", 3*time.Minute, "restart_cooldown"); err != nil {
		t.Fatalf("MarkCooldown before close: %v", err)
	}

	if err := l1.Close(); err != nil {
		t.Fatalf("l1.Close: %v", err)
	}

	clock.Advance(4 * time.Minute)
	l2, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger reopen: %v", err)
	}
	defer func() { _ = l2.Close() }()

	reason, err := l2.CooldownReason(ctx, "acc-persist")
	if err != nil || reason != "restart_cooldown" {
		t.Fatalf("reopened CooldownReason = (%q, %v), want restart_cooldown", reason, err)
	}

	snapReopened, err := l2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("reopened Snapshot: %v", err)
	}
	if snapReopened[0].ActiveSlots != 2 || !snapReopened[0].Health.RequiresProbe {
		t.Fatalf("reopened state mismatch: %+v", snapReopened[0])
	}

	if err := l2.Commit(ctx, resCommitBeforeClose.ID, 90); err != nil {
		t.Fatalf("idempotent Commit after reopen: %v", err)
	}
	if err := l2.Release(ctx, resCommitBeforeClose.ID); !errors.Is(err, ErrReservationAlreadyCommitted) {
		t.Fatalf("Release committed after reopen err = %v, want ErrReservationAlreadyCommitted", err)
	}

	reclaimed, err := l2.ReclaimExpired(ctx, clock.Now())
	if err != nil || reclaimed != 1 {
		t.Fatalf("ReclaimExpired after reopen = (%d, %v), want (1, nil)", reclaimed, err)
	}
	if err := l2.Commit(ctx, resToExpireAcrossRestart.ID, 20); !errors.Is(err, ErrReservationExpired) {
		t.Fatalf("Commit expired after reopen err = %v, want ErrReservationExpired", err)
	}

	if err := l2.Commit(ctx, resInFlightAcrossRestart.ID, 50); err != nil {
		t.Fatalf("Commit surviving lease after reopen: %v", err)
	}

	snapFinal, err := l2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("final Snapshot: %v", err)
	}
	finalAcc := snapFinal[0]
	if finalAcc.ActiveSlots != 0 {
		t.Fatalf("final ActiveSlots = %d, want 0", finalAcc.ActiveSlots)
	}
	if finalAcc.Health.RequiresProbe {
		t.Fatalf("final RequiresProbe = true, want false after post-cooldown commit")
	}
	if finalAcc.Buckets[0].Remaining != 60 || finalAcc.Buckets[0].DailyUsed != 0 {
		t.Fatalf("final DailyFree = %+v, want Remaining=60 DailyUsed=0", finalAcc.Buckets[0])
	}
	if finalAcc.Buckets[1].Remaining != 360 || finalAcc.Buckets[1].DailyUsed != 2 {
		t.Fatalf("final MonthlySub = %+v, want Remaining=360 DailyUsed=2", finalAcc.Buckets[1])
	}
}

func TestLedgerHighConcurrencyContentionAndRaces(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-conc",
				Provider:       "libtv",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				MaxConcurrency: 5,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 10000, KnownExact: true},
				},
			}); err != nil {
				t.Fatalf("seed acc-conc: %v", err)
			}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-bal",
				Provider:       "kling",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				MaxConcurrency: 0,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 75, KnownExact: true},
				},
			}); err != nil {
				t.Fatalf("seed acc-bal: %v", err)
			}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-daily",
				Provider:       "vidu",
				Channel:        domain.ChannelOfficialCLI,
				Enabled:        true,
				MaxConcurrency: 0,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketDailyFree, Remaining: 0, KnownExact: false, DailySoftLimit: 6, DailyUsed: 1},
				},
			}); err != nil {
				t.Fatalf("seed acc-daily: %v", err)
			}

			const contenders = 36

			var concWins, concRejects atomic.Int32
			concLeases := make(chan Reservation, contenders)
			var wg sync.WaitGroup
			start := make(chan struct{})
			for i := 0; i < contenders; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					res, err := l.AcquireSlot(ctx, "acc-conc", domain.BucketMonthlySub, 10, time.Minute)
					if err == nil {
						concWins.Add(1)
						concLeases <- res
					} else if errors.Is(err, ErrConcurrencyLimitReached) {
						concRejects.Add(1)
					} else {
						t.Errorf("unexpected acc-conc error: %v", err)
					}
				}()
			}
			close(start)
			wg.Wait()
			close(concLeases)
			if concWins.Load() != 5 || concRejects.Load() != contenders-5 {
				t.Fatalf("concurrency cap race: wins=%d rejects=%d, want 5 and %d", concWins.Load(), concRejects.Load(), contenders-5)
			}
			for res := range concLeases {
				if err := l.Release(ctx, res.ID); err != nil {
					t.Fatalf("cleanup Release acc-conc: %v", err)
				}
			}

			var balWins, balRejects atomic.Int32
			start = make(chan struct{})
			for i := 0; i < contenders; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_, err := l.AcquireSlot(ctx, "acc-bal", domain.BucketMonthlySub, 10, time.Minute)
					if err == nil {
						balWins.Add(1)
					} else if errors.Is(err, ErrInsufficientBalance) {
						balRejects.Add(1)
					} else {
						t.Errorf("unexpected acc-bal error: %v", err)
					}
				}()
			}
			close(start)
			wg.Wait()
			if balWins.Load() != 7 || balRejects.Load() != contenders-7 {
				t.Fatalf("balance race: wins=%d rejects=%d, want 7 and %d", balWins.Load(), balRejects.Load(), contenders-7)
			}

			var dailyWins, dailyRejects atomic.Int32
			start = make(chan struct{})
			for i := 0; i < contenders; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-start
					_, err := l.AcquireSlot(ctx, "acc-daily", domain.BucketDailyFree, 0, time.Minute)
					if err == nil {
						dailyWins.Add(1)
					} else if errors.Is(err, ErrDailySoftLimitReached) {
						dailyRejects.Add(1)
					} else {
						t.Errorf("unexpected acc-daily error: %v", err)
					}
				}()
			}
			close(start)
			wg.Wait()
			if dailyWins.Load() != 5 || dailyRejects.Load() != contenders-5 {
				t.Fatalf("daily soft limit race: wins=%d rejects=%d, want 5 and %d", dailyWins.Load(), dailyRejects.Load(), contenders-5)
			}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-mix",
				Provider:       "dreamina",
				Channel:        domain.ChannelOfficialCLI,
				Enabled:        true,
				MaxConcurrency: 8,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 1000, KnownExact: true},
				},
			}); err != nil {
				t.Fatalf("seed acc-mix: %v", err)
			}

			var committedTotal atomic.Int64
			var committedCount atomic.Int32
			start = make(chan struct{})

			for worker := 0; worker < 16; worker++ {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					for step := 0; step < 12; step++ {
						ttl := 20 * time.Second
						if step%3 == 0 {
							ttl = 5 * time.Second
						}
						res, err := l.AcquireSlot(ctx, "acc-mix", domain.BucketMonthlySub, 10, ttl)
						if err != nil {
							_, _ = l.Snapshot(ctx)
							continue
						}
						switch (w + step) % 3 {
						case 0:
							if err := l.Commit(ctx, res.ID, 8); err == nil {
								committedTotal.Add(8)
								committedCount.Add(1)
								_ = l.Commit(ctx, res.ID, 8)
							} else if !errors.Is(err, ErrReservationExpired) {
								t.Errorf("unexpected Commit err: %v", err)
							}
						case 1:
							if err := l.Release(ctx, res.ID); err == nil {
								_ = l.Release(ctx, res.ID)
							} else if !errors.Is(err, ErrReservationExpired) {
								t.Errorf("unexpected Release err: %v", err)
							}
						case 2:
							now := clock.Advance(6 * time.Second)
							_, _ = l.ReclaimExpired(ctx, now)
							if err := l.Commit(ctx, res.ID, 8); err == nil {
								committedTotal.Add(8)
								committedCount.Add(1)
							} else if !errors.Is(err, ErrReservationExpired) {
								t.Errorf("unexpected race Commit vs Reclaim err: %v", err)
							}
						}
					}
				}(worker)
			}
			close(start)
			wg.Wait()

			finalCutoff := clock.Advance(1 * time.Hour)
			if _, err := l.ReclaimExpired(ctx, finalCutoff); err != nil {
				t.Fatalf("final ReclaimExpired: %v", err)
			}

			snap, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("final Snapshot: %v", err)
			}
			var mixAcc domain.AccountState
			for _, a := range snap {
				if a.ID == "acc-mix" {
					mixAcc = a
				}
			}
			if mixAcc.ActiveSlots != 0 {
				t.Fatalf("acc-mix leaked ActiveSlots: got %d, want 0", mixAcc.ActiveSlots)
			}
			wantRemaining := float64(1000 - committedTotal.Load())
			if mixAcc.Buckets[0].Remaining != wantRemaining {
				t.Fatalf("acc-mix credit conservation violated: got Remaining=%.1f, want %.1f (committed=%d)", mixAcc.Buckets[0].Remaining, wantRemaining, committedCount.Load())
			}
			if mixAcc.Buckets[0].DailyUsed != int(committedCount.Load()) {
				t.Fatalf("acc-mix DailyUsed = %d, want %d", mixAcc.Buckets[0].DailyUsed, committedCount.Load())
			}
		})
	}
}

func TestLedgerAdversarialRegressions(t *testing.T) {
	t.Parallel()

	for _, badDSN := range []string{"", "   ", "?mode=memory", "file:", "file:?cache=shared"} {
		if _, err := NewSQLiteLedger(badDSN); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("NewSQLiteLedger(%q) err = %v, want ErrInvalidArgument", badDSN, err)
		}
	}

	baseTime := time.Date(2026, 12, 16, 11, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock)

			farFuture := time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC)
			zeroTime := time.Time{}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-reg",
				Provider:       "kling",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				ActiveSlots:    4,
				MaxConcurrency: 2,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true, ResetsAt: &farFuture},
					{Kind: domain.BucketDailyFree, Remaining: 0.3, KnownExact: true, ResetsAt: &zeroTime},
				},
				Health: domain.HealthSnapshot{CooldownUntil: &zeroTime},
			}); err != nil {
				t.Fatalf("UpsertAccount initial: %v", err)
			}

			snap0, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 0: %v", err)
			}
			if snap0[0].ActiveSlots != 0 {
				t.Fatalf("ActiveSlots with 0 leases = %d, want 0", snap0[0].ActiveSlots)
			}
			if snap0[0].Buckets[0].ResetsAt == nil || !snap0[0].Buckets[0].ResetsAt.Equal(farFuture) {
				t.Fatalf("year 9999 ResetsAt corrupted: got %v, want %v", snap0[0].Buckets[0].ResetsAt, farFuture)
			}
			if snap0[0].Buckets[1].ResetsAt != nil || snap0[0].Health.CooldownUntil != nil {
				t.Fatalf("zero time pointer not normalized to nil: bucket=%v health=%v", snap0[0].Buckets[1].ResetsAt, snap0[0].Health.CooldownUntil)
			}

			r1, err := l.AcquireSlot(ctx, "acc-reg", domain.BucketDailyFree, 0.1, time.Minute)
			if err != nil {
				t.Fatalf("float AcquireSlot 1 (0.1): %v", err)
			}
			r2, err := l.AcquireSlot(ctx, "acc-reg", domain.BucketDailyFree, 0.1, time.Minute)
			if err != nil {
				t.Fatalf("float AcquireSlot 2 (0.1): %v", err)
			}
			if err := l.Commit(ctx, r1.ID, 0.1); err != nil {
				t.Fatalf("Commit r1: %v", err)
			}
			r3, err := l.AcquireSlot(ctx, "acc-reg", domain.BucketDailyFree, 0.1, time.Minute)
			if err != nil {
				t.Fatalf("float AcquireSlot 3 (0.1 after 0.3-0.1-0.1): %v", err)
			}
			_ = l.Commit(ctx, r2.ID, 0.1)
			_ = l.Commit(ctx, r3.ID, 0.1)

			inFlight, err := l.AcquireSlot(ctx, "acc-reg", domain.BucketMonthlySub, 30, time.Duration(math.MaxInt64))
			if err != nil {
				t.Fatalf("AcquireSlot max leaseTTL: %v", err)
			}
			reclaimed, err := l.ReclaimExpired(ctx, clock.Now())
			if err != nil || reclaimed != 0 {
				t.Fatalf("ReclaimExpired on MaxInt64 leaseTTL = (%d, %v), want (0, nil)", reclaimed, err)
			}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-reg",
				Provider:       "kling",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				MaxConcurrency: 2,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true},
				},
			}); err != nil {
				t.Fatalf("UpsertAccount with upstream 100 during 30 hold: %v", err)
			}

			snapHold, _ := l.Snapshot(ctx)
			if snapHold[0].Buckets[0].Remaining != 70 || snapHold[0].ActiveSlots != 1 {
				t.Fatalf("post-upsert shadow state = (Remaining=%.1f, ActiveSlots=%d), want (70, 1)", snapHold[0].Buckets[0].Remaining, snapHold[0].ActiveSlots)
			}

			if err := l.UpsertAccount(ctx, domain.AccountState{
				ID:             "acc-reg",
				Provider:       "kling",
				Channel:        domain.ChannelOfficialMCP,
				Enabled:        true,
				MaxConcurrency: 2,
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 10, KnownExact: true},
				},
			}); err != nil {
				t.Fatalf("UpsertAccount with low upstream 10 during 30 hold: %v", err)
			}
			if err := l.Release(ctx, inFlight.ID); err != nil {
				t.Fatalf("Release inFlight after low upstream upsert: %v", err)
			}
			snapAfterLowRelease, _ := l.Snapshot(ctx)
			if snapAfterLowRelease[0].Buckets[0].Remaining != 10 || snapAfterLowRelease[0].ActiveSlots != 0 {
				t.Fatalf("post-release balance inflated: Remaining=%.1f ActiveSlots=%d, want 10 and 0", snapAfterLowRelease[0].Buckets[0].Remaining, snapAfterLowRelease[0].ActiveSlots)
			}

			if err := l.MarkCooldown(ctx, "acc-reg", time.Duration(math.MaxInt64), "permanent_ban"); err != nil {
				t.Fatalf("MarkCooldown(MaxInt64): %v", err)
			}
			if _, err := l.AcquireSlot(ctx, "acc-reg", domain.BucketMonthlySub, 1, time.Minute); !errors.Is(err, ErrAccountInCooldown) {
				t.Fatalf("AcquireSlot after MaxInt64 cooldown err = %v, want ErrAccountInCooldown", err)
			}
		})
	}
}
