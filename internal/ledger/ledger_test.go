package ledger

import (
	"context"
	"errors"
	"math"
	"path/filepath"
	"sync"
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
