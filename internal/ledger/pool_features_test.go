package ledger

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type poolFeatureLedger interface {
	managedLedger
	MediaSlotAcquirer
	AccountStatusManager
	SubmittedHoldMarker
	HealthRecorder
	QuotaSnapshot(context.Context) ([]domain.AccountState, map[string]uint64, error)
	UpsertAccountIfEpoch(context.Context, domain.AccountState, uint64) (bool, error)
}

func syntheticProxyURL(user, pass, hostPort string) string {
	return fmt.Sprintf("%s://%s:%s@%s", "http", user, pass, hostPort)
}

func TestMediaConcurrencyIsolationAndLifecycle(t *testing.T) {
	t.Parallel()
	baseTime := time.Date(2026, 12, 31, 9, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock).(poolFeatureLedger)

			seed := domain.AccountState{
				ID:               "flow-acc-1",
				BindingID:        "flow:flow-acc-1",
				Provider:         "flow",
				Alias:            "flow-ult",
				Email:            "pool@example.com",
				Channel:          domain.ChannelWebSession,
				Tier:             domain.FlowTierUlt,
				ProxyURL:         syntheticProxyURL("proxyuser", "proxypass", "127.0.0.1:8080"),
				Enabled:          true,
				Priority:         1,
				MaxConcurrency:   0,
				ImageConcurrency: 1,
				VideoConcurrency: 1,
				Capabilities: domain.CapabilitySet{
					MediaKinds: []domain.MediaKind{domain.MediaImage, domain.MediaVideo},
				},
				Buckets: []domain.CreditBucket{
					{Kind: domain.BucketMonthlySub, Remaining: 200, KnownExact: true},
				},
			}
			if err := l.UpsertAccount(ctx, seed); err != nil {
				t.Fatalf("UpsertAccount: %v", err)
			}

			snap0, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot initial: %v", err)
			}
			if strings.Contains(snap0[0].ProxyURL, "proxyuser") || strings.Contains(snap0[0].ProxyURL, "proxypass") {
				t.Fatalf("ProxyURL leaked credentials: %q", snap0[0].ProxyURL)
			}

			imgRes, err := l.AcquireMediaSlot(ctx, "flow-acc-1", domain.MediaImage, domain.BucketMonthlySub, 10, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireMediaSlot image 1: %v", err)
			}
			if _, err := l.AcquireMediaSlot(ctx, "flow-acc-1", domain.MediaImage, domain.BucketMonthlySub, 10, 5*time.Minute); !errors.Is(err, ErrConcurrencyLimitReached) {
				t.Fatalf("second image slot err = %v, want ErrConcurrencyLimitReached", err)
			}

			vidRes, err := l.AcquireMediaSlot(ctx, "flow-acc-1", domain.MediaVideo, domain.BucketMonthlySub, 25, 2*time.Minute)
			if err != nil {
				t.Fatalf("AcquireMediaSlot video 1 while image active: %v", err)
			}
			if _, err := l.AcquireMediaSlot(ctx, "flow-acc-1", domain.MediaVideo, domain.BucketMonthlySub, 25, 2*time.Minute); !errors.Is(err, ErrConcurrencyLimitReached) {
				t.Fatalf("second video slot err = %v, want ErrConcurrencyLimitReached", err)
			}

			snapMid, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot mid: %v", err)
			}
			if snapMid[0].ActiveSlots != 2 || snapMid[0].ActiveImageSlots != 1 || snapMid[0].ActiveVideoSlots != 1 {
				t.Fatalf("active slot counts mismatch: total=%d img=%d vid=%d", snapMid[0].ActiveSlots, snapMid[0].ActiveImageSlots, snapMid[0].ActiveVideoSlots)
			}

			if err := l.Commit(ctx, imgRes.ID, 10); err != nil {
				t.Fatalf("Commit image 1: %v", err)
			}
			imgRes2, err := l.AcquireMediaSlot(ctx, "flow-acc-1", domain.MediaImage, domain.BucketMonthlySub, 10, 5*time.Minute)
			if err != nil {
				t.Fatalf("AcquireMediaSlot image 2 after commit: %v", err)
			}
			if err := l.Release(ctx, imgRes2.ID); err != nil {
				t.Fatalf("Release image 2: %v", err)
			}

			clock.Advance(3 * time.Minute)
			reclaimed, err := l.ReclaimExpired(ctx, clock.Now())
			if err != nil || reclaimed != 1 {
				t.Fatalf("ReclaimExpired = (%d, %v), want (1, nil)", reclaimed, err)
			}
			_ = vidRes

			snapEnd, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot end: %v", err)
			}
			if snapEnd[0].ActiveSlots != 0 || snapEnd[0].ActiveImageSlots != 0 || snapEnd[0].ActiveVideoSlots != 0 {
				t.Fatalf("expected all active slots cleared, got %+v", snapEnd[0])
			}
			if snapEnd[0].Buckets[0].Remaining != 190 {
				t.Fatalf("expected remaining 190 after 10 committed + released/expired, got %v", snapEnd[0].Buckets[0].Remaining)
			}
		})
	}
}

func TestAutoDisableRecoveryAndMemorySQLiteParity(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	baseTime := time.Date(2026, 12, 31, 10, 0, 0, 0, time.UTC)

	clockMem := newFakeClock(baseTime)
	clockSQL := newFakeClock(baseTime)
	mem := NewMemoryLedger(WithClock(clockMem.Now))
	sqlPath := filepath.Join(t.TempDir(), "parity.db")
	sqll, err := NewSQLiteLedger(sqlPath, WithClock(clockSQL.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	t.Cleanup(func() { _ = sqll.Close() })

	proxyRaw := syntheticProxyURL("alice", "topsecret123", "127.0.0.1:8888")
	seed := domain.AccountState{
		ID:               "flow-acc-a",
		BindingID:        "flow:flow-acc-a",
		Provider:         "flow",
		Alias:            "acc-a",
		Channel:          domain.ChannelWebSession,
		ProxyURL:         proxyRaw,
		Enabled:          true,
		Priority:         2,
		MaxConcurrency:   2,
		ImageConcurrency: 2,
		VideoConcurrency: 1,
		Capabilities:     domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets: []domain.CreditBucket{
			{Kind: domain.BucketMonthlySub, Remaining: 500, KnownExact: true},
		},
	}

	both := []poolFeatureLedger{mem, sqll}
	for _, l := range both {
		if err := l.UpsertAccount(ctx, seed); err != nil {
			t.Fatalf("UpsertAccount: %v", err)
		}
		if c, dis, err := l.RecordAccountFailure(ctx, seed.ID, false, "timeout 1"); err != nil || c != 1 || dis {
			t.Fatalf("failure 1 = (%d, %v, %v), want (1, false, nil)", c, dis, err)
		}
		if c, dis, err := l.RecordAccountFailure(ctx, seed.ID, false, "timeout 2"); err != nil || c != 2 || dis {
			t.Fatalf("failure 2 = (%d, %v, %v), want (2, false, nil)", c, dis, err)
		}
		if err := l.ResetAccountFailures(ctx, seed.ID); err != nil {
			t.Fatalf("ResetAccountFailures: %v", err)
		}
		for i := 1; i <= 2; i++ {
			if c, dis, err := l.RecordAccountFailure(ctx, seed.ID, false, "upstream 502"); err != nil || c != i || dis {
				t.Fatalf("after reset failure %d = (%d, %v, %v)", i, c, dis, err)
			}
		}
		c, dis, err := l.RecordAccountFailure(
			ctx,
			seed.ID,
			false,
			"dial proxy "+proxyRaw+" failed",
		)
		if err != nil || c != 3 || !dis {
			t.Fatalf("3rd consecutive failure = (%d, %v, %v), want (3, true, nil)", c, dis, err)
		}
		if _, err := l.AcquireMediaSlot(ctx, seed.ID, domain.MediaImage, domain.BucketMonthlySub, 10, time.Minute); !errors.Is(err, ErrAccountDisabled) {
			t.Fatalf("disabled account acquire err = %v, want ErrAccountDisabled", err)
		}
	}

	snapMem, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("mem.Snapshot: %v", err)
	}
	snapSQL, err := sqll.Snapshot(ctx)
	if err != nil {
		t.Fatalf("sqll.Snapshot: %v", err)
	}
	if !reflect.DeepEqual(snapMem, snapSQL) {
		t.Fatalf("Memory vs SQLite mismatch after 3-failure auto-disable:\nmem=%+v\nsql=%+v", snapMem, snapSQL)
	}
	if snapMem[0].Enabled || snapMem[0].ConsecutiveFailures != 3 {
		t.Fatalf("unexpected disabled state: %+v", snapMem[0])
	}
	if strings.Contains(snapMem[0].DisabledReason, "alice") || strings.Contains(snapMem[0].DisabledReason, "topsecret123") {
		t.Fatalf("DisabledReason leaked proxy credentials: %q", snapMem[0].DisabledReason)
	}

	for _, l := range both {
		if err := l.MarkCooldown(ctx, seed.ID, 10*time.Minute, "rate_limited"); err != nil {
			t.Fatalf("MarkCooldown: %v", err)
		}
		if err := l.EnableAccount(ctx, seed.ID); err != nil {
			t.Fatalf("EnableAccount: %v", err)
		}
		rows, epochs, err := l.QuotaSnapshot(ctx)
		if err != nil {
			t.Fatalf("QuotaSnapshot: %v", err)
		}
		state := rows[0]
		state.Tier = domain.FlowTierUltra
		state.Email = "ultra@example.com"
		state.Buckets = []domain.CreditBucket{
			{Kind: domain.BucketMonthlySub, Remaining: 1200, KnownExact: true},
		}
		if ok, err := l.UpsertAccountIfEpoch(ctx, state, epochs[seed.ID]); err != nil || !ok {
			t.Fatalf("UpsertAccountIfEpoch tier sync = (%v, %v)", ok, err)
		}
		if c, dis, err := l.RecordAccountFailure(ctx, seed.ID, true, "HTTP 429 rate limited"); err != nil || c != 1 || !dis {
			t.Fatalf("429 immediate disable = (%d, %v, %v), want (1, true, nil)", c, dis, err)
		}
	}

	snapMem2, _ := mem.Snapshot(ctx)
	snapSQL2, _ := sqll.Snapshot(ctx)
	if !reflect.DeepEqual(snapMem2, snapSQL2) {
		t.Fatalf("Memory vs SQLite mismatch after 429 auto-disable:\nmem=%+v\nsql=%+v", snapMem2, snapSQL2)
	}
	if snapMem2[0].Tier != domain.FlowTierUltra || snapMem2[0].Email != "ultra@example.com" || snapMem2[0].Enabled {
		t.Fatalf("expected persisted Ultra tier + 429 disabled state, got %+v", snapMem2[0])
	}
	if !strings.Contains(snapMem2[0].DisabledReason, "429") {
		t.Fatalf("expected 429 disabled reason, got %q", snapMem2[0].DisabledReason)
	}
}

func TestSQLiteIncrementalMigrationAndReopenActiveMediaSlots(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "legacy.db")

	rawDB, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("sql.Open legacy: %v", err)
	}
	legacyDDL := `
CREATE TABLE accounts (
	id TEXT PRIMARY KEY,
	provider TEXT NOT NULL,
	alias TEXT NOT NULL,
	channel TEXT NOT NULL,
	enabled INTEGER NOT NULL,
	priority INTEGER NOT NULL,
	active_slots INTEGER NOT NULL,
	max_concurrency INTEGER NOT NULL,
	capabilities_json TEXT NOT NULL,
	success_rate REAL NOT NULL,
	ewma_latency_ns INTEGER NOT NULL,
	queue_depth INTEGER NOT NULL,
	cooldown_until_sec INTEGER,
	cooldown_until_nsec INTEGER,
	requires_probe INTEGER NOT NULL,
	cooldown_reason TEXT NOT NULL DEFAULT ''
);
CREATE TABLE account_buckets (
	account_id TEXT NOT NULL,
	position INTEGER NOT NULL,
	kind TEXT NOT NULL,
	remaining REAL NOT NULL,
	known_exact INTEGER NOT NULL,
	daily_soft_limit INTEGER NOT NULL,
	daily_used INTEGER NOT NULL,
	resets_at_sec INTEGER,
	resets_at_nsec INTEGER,
	PRIMARY KEY (account_id, kind)
);
CREATE TABLE reservations (
	id TEXT PRIMARY KEY,
	account_id TEXT NOT NULL,
	bucket_kind TEXT NOT NULL,
	estimated REAL NOT NULL,
	pre_deducted REAL NOT NULL,
	actual_cost REAL,
	status TEXT NOT NULL,
	reserved_at_sec INTEGER NOT NULL,
	reserved_at_nsec INTEGER NOT NULL,
	expires_at_sec INTEGER NOT NULL,
	expires_at_nsec INTEGER NOT NULL,
	settled_at_sec INTEGER,
	settled_at_nsec INTEGER
);
INSERT INTO accounts VALUES ('legacy-1', 'flow', 'legacy', 'browser_session', 1, 1, 0, 2, '{}', 0.9, 1000, 0, NULL, NULL, 0, '');
INSERT INTO account_buckets VALUES ('legacy-1', 0, 'monthly_sub', 300, 1, 0, 0, NULL, NULL);
`
	if _, err := rawDB.ExecContext(ctx, legacyDDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy schema: %v", err)
	}
	_ = rawDB.Close()

	l1, err := NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger on legacy db: %v", err)
	}
	if _, err := l1.AcquireMediaSlot(ctx, "legacy-1", domain.MediaVideo, domain.BucketMonthlySub, 20, 10*time.Minute); err != nil {
		_ = l1.Close()
		t.Fatalf("AcquireMediaSlot on migrated db: %v", err)
	}
	if err := l1.Close(); err != nil {
		t.Fatalf("l1.Close: %v", err)
	}

	l2, err := NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("reopen migrated db: %v", err)
	}
	defer func() { _ = l2.Close() }()

	snap, err := l2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("l2.Snapshot: %v", err)
	}
	if len(snap) != 1 || snap[0].ActiveSlots != 1 || snap[0].ActiveVideoSlots != 1 || snap[0].ActiveImageSlots != 0 {
		t.Fatalf("unexpected reopened slot state: %+v", snap)
	}
}
