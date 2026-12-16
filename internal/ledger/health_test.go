package ledger

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

type healthManagedLedger interface {
	managedLedger
	HealthRecorder
}

func coldStartAccount(id string, resetsAt time.Time) domain.AccountState {
	acc := sampleAccount(id, resetsAt)
	acc.Health = domain.HealthSnapshot{}
	return acc
}

func assertFloatNear(t *testing.T, label string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 1e-9 {
		t.Fatalf("%s = %.12f, want %.12f", label, got, want)
	}
}

func TestHealthRecorder_ColdStartEWMALatencyIsolationAndProbeRecovery(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			rawLedger := fac.open(t, clock)
			l, ok := rawLedger.(healthManagedLedger)
			if !ok {
				t.Fatalf("%s does not implement HealthRecorder", fac.name)
			}

			for _, badID := range []string{"", "   ", "nonexistent-acc"} {
				if err := l.RecordOutcome(ctx, badID, true, 5*time.Second); !errors.Is(err, ErrAccountNotFound) {
					t.Fatalf("RecordOutcome(%q) err = %v, want ErrAccountNotFound", badID, err)
				}
			}

			canceledCtx, cancel := context.WithCancel(ctx)
			cancel()
			if err := l.RecordOutcome(canceledCtx, "acc-1", true, time.Second); !errors.Is(err, context.Canceled) {
				t.Fatalf("RecordOutcome(canceledCtx) err = %v, want context.Canceled", err)
			}

			// 1. 首次成功冷启动 + 多次成败 EWMA 收敛 + 失败不毒化 EWMALatency + 负数耗时钳制
			accSuccessFirst := coldStartAccount("acc-ok-first", baseTime.Add(24*time.Hour))
			if err := l.UpsertAccount(ctx, accSuccessFirst); err != nil {
				t.Fatalf("UpsertAccount acc-ok-first: %v", err)
			}

			if err := l.RecordOutcome(ctx, "acc-ok-first", true, 10*time.Second); err != nil {
				t.Fatalf("1st RecordOutcome(true, 10s): %v", err)
			}
			snap, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot 1: %v", err)
			}
			assertFloatNear(t, "1st success SuccessRate", snap[0].Health.SuccessRate, 1.0)
			if snap[0].Health.EWMALatency != 10*time.Second {
				t.Fatalf("1st success EWMALatency = %v, want 10s", snap[0].Health.EWMALatency)
			}

			// 快速报错（50ms）仅降低 SuccessRate，绝不污染 10s 的 EWMALatency
			if err := l.RecordOutcome(ctx, "acc-ok-first", false, 50*time.Millisecond); err != nil {
				t.Fatalf("2nd RecordOutcome(false, 50ms): %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			assertFloatNear(t, "after failure SuccessRate", snap[0].Health.SuccessRate, 0.8)
			if snap[0].Health.EWMALatency != 10*time.Second {
				t.Fatalf("failure poisoned EWMALatency: got %v, want 10s", snap[0].Health.EWMALatency)
			}

			// 后续成功（20s）按 next = 0.8*prev + 0.2*sample 更新
			if err := l.RecordOutcome(ctx, "acc-ok-first", true, 20*time.Second); err != nil {
				t.Fatalf("3rd RecordOutcome(true, 20s): %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			assertFloatNear(t, "3rd sample SuccessRate", snap[0].Health.SuccessRate, 0.84)
			if snap[0].Health.EWMALatency != 12*time.Second {
				t.Fatalf("3rd sample EWMALatency = %v, want 12s", snap[0].Health.EWMALatency)
			}

			// 负数耗时钳制为 0：成功应更新 SuccessRate 但不更新 EWMALatency
			if err := l.RecordOutcome(ctx, "acc-ok-first", true, -3*time.Second); err != nil {
				t.Fatalf("4th RecordOutcome(true, -3s): %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			assertFloatNear(t, "4th sample SuccessRate", snap[0].Health.SuccessRate, 0.872)
			if snap[0].Health.EWMALatency != 12*time.Second {
				t.Fatalf("negative/zero latency updated EWMALatency: got %v, want 12s", snap[0].Health.EWMALatency)
			}

			// 2. 首次失败与连续失败场景（区分「未观测 {0,0}」与「观测过失败 {0,0}」，含 UpsertAccount 额度同步不丢失状态）
			accFailFirst := coldStartAccount("acc-fail-first", baseTime.Add(24*time.Hour))
			if err := l.UpsertAccount(ctx, accFailFirst); err != nil {
				t.Fatalf("UpsertAccount acc-fail-first: %v", err)
			}
			if err := l.RecordOutcome(ctx, "acc-fail-first", false, 80*time.Millisecond); err != nil {
				t.Fatalf("1st failure: %v", err)
			}
			if err := l.RecordOutcome(ctx, "acc-fail-first", false, 120*time.Millisecond); err != nil {
				t.Fatalf("2nd failure: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			var gotFail domain.AccountState
			for _, a := range snap {
				if a.ID == "acc-fail-first" {
					gotFail = a
				}
			}
			assertFloatNear(t, "consecutive failures SuccessRate", gotFail.Health.SuccessRate, 0.0)
			if gotFail.Health.EWMALatency != 0 {
				t.Fatalf("consecutive failures EWMALatency = %v, want 0", gotFail.Health.EWMALatency)
			}

			// 模拟 SyncQuotas 回写最新积分桶但保留当前 Snapshot Health ({0, 0})
			gotFail.Buckets[0].Remaining = 55
			if err := l.UpsertAccount(ctx, gotFail); err != nil {
				t.Fatalf("UpsertAccount quota sync after failures: %v", err)
			}

			// 随后首次成功：SuccessRate 必须从 0.0 按 EWMA 收敛到 0.2（绝不能误判为冷启动置 1.0），而 EWMALatency 直接初始化为首次成功耗时 15s
			if err := l.RecordOutcome(ctx, "acc-fail-first", true, 15*time.Second); err != nil {
				t.Fatalf("recovery success after failures: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			for _, a := range snap {
				if a.ID == "acc-fail-first" {
					gotFail = a
				}
			}
			assertFloatNear(t, "post-failure 1st success SuccessRate", gotFail.Health.SuccessRate, 0.2)
			if gotFail.Health.EWMALatency != 15*time.Second {
				t.Fatalf("post-failure 1st success EWMALatency = %v, want 15s", gotFail.Health.EWMALatency)
			}

			// 3. 半开 RequiresProbe 探活恢复（含活跃冷却期内在途任务完成不提前清除探针保护）
			if err := l.MarkCooldown(ctx, "acc-fail-first", time.Minute, "upstream_503"); err != nil {
				t.Fatalf("MarkCooldown: %v", err)
			}
			clock.Advance(15 * time.Second)
			if err := l.RecordOutcome(ctx, "acc-fail-first", true, 5*time.Second); err != nil {
				t.Fatalf("in-flight RecordOutcome during active cooldown: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			for _, a := range snap {
				if a.ID == "acc-fail-first" {
					gotFail = a
				}
			}
			if !gotFail.Health.RequiresProbe || gotFail.Health.CooldownUntil == nil {
				t.Fatalf("active cooldown prematurely cleared RequiresProbe or CooldownUntil: %+v", gotFail.Health)
			}

			clock.Advance(45 * time.Second)

			// 探活失败：RequiresProbe 保持 true
			if err := l.RecordOutcome(ctx, "acc-fail-first", false, 40*time.Millisecond); err != nil {
				t.Fatalf("failed probe RecordOutcome: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			for _, a := range snap {
				if a.ID == "acc-fail-first" {
					gotFail = a
				}
			}
			if !gotFail.Health.RequiresProbe {
				t.Fatalf("RequiresProbe cleared on failed RecordOutcome")
			}

			// 探活成功：RequiresProbe 自动清零，已到期 CooldownUntil 与原因同步清理
			if err := l.RecordOutcome(ctx, "acc-fail-first", true, 10*time.Second); err != nil {
				t.Fatalf("succeeded probe RecordOutcome: %v", err)
			}
			snap, _ = l.Snapshot(ctx)
			for _, a := range snap {
				if a.ID == "acc-fail-first" {
					gotFail = a
				}
			}
			if gotFail.Health.RequiresProbe || gotFail.Health.CooldownUntil != nil {
				t.Fatalf("RequiresProbe not cleared after succeeded probe: %+v", gotFail.Health)
			}
			reason, err := l.CooldownReason(ctx, "acc-fail-first")
			if err != nil || reason != "" {
				t.Fatalf("CooldownReason after probe recovery = (%q, %v), want empty", reason, err)
			}

			// 4. 极端 MaxInt64 耗时连续回写不发生 float64 -> int64 溢出反转
			accMaxLat := coldStartAccount("acc-max-lat", baseTime.Add(24*time.Hour))
			if err := l.UpsertAccount(ctx, accMaxLat); err != nil {
				t.Fatalf("UpsertAccount acc-max-lat: %v", err)
			}
			for step := 0; step < 2; step++ {
				if err := l.RecordOutcome(ctx, "acc-max-lat", true, time.Duration(math.MaxInt64)); err != nil {
					t.Fatalf("RecordOutcome MaxInt64 step %d: %v", step, err)
				}
			}
			snapMax, _ := l.Snapshot(ctx)
			for _, a := range snapMax {
				if a.ID == "acc-max-lat" && a.Health.EWMALatency != time.Duration(math.MaxInt64) {
					t.Fatalf("MaxInt64 EWMALatency overflowed: got %v, want %v", a.Health.EWMALatency, time.Duration(math.MaxInt64))
				}
			}
		})
	}
}

func TestSQLiteLedger_HealthPersistenceReopenAndLegacySchemaMigration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	baseTime := time.Date(2026, 12, 16, 13, 0, 0, 0, time.UTC)
	clock := newFakeClock(baseTime)

	// 1. 正常 SQLite 账本记录健康指标与半开恢复后重启持久化校验，并与 MemoryLedger 完全对齐
	dbPath := filepath.Join(t.TempDir(), "health-persist.sqlite")
	mem := NewMemoryLedger(WithClock(clock.Now))
	defer func() { _ = mem.Close() }()

	sql1, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger 1: %v", err)
	}

	for _, id := range []string{"acc-persist-ok", "acc-persist-fail", "acc-persist-probe"} {
		seed := coldStartAccount(id, baseTime.Add(24*time.Hour))
		if err := mem.UpsertAccount(ctx, seed); err != nil {
			t.Fatalf("mem.UpsertAccount(%s): %v", id, err)
		}
		if err := sql1.UpsertAccount(ctx, seed); err != nil {
			t.Fatalf("sql1.UpsertAccount(%s): %v", id, err)
		}
	}

	steps := []struct {
		id        string
		succeeded bool
		latency   time.Duration
	}{
		{"acc-persist-ok", true, 8 * time.Second},
		{"acc-persist-ok", false, 30 * time.Millisecond},
		{"acc-persist-ok", true, 18 * time.Second},
		{"acc-persist-fail", false, 45 * time.Millisecond},
		{"acc-persist-probe", true, 6 * time.Second},
	}
	for _, st := range steps {
		if err := mem.RecordOutcome(ctx, st.id, st.succeeded, st.latency); err != nil {
			t.Fatalf("mem.RecordOutcome(%+v): %v", st, err)
		}
		if err := sql1.RecordOutcome(ctx, st.id, st.succeeded, st.latency); err != nil {
			t.Fatalf("sql1.RecordOutcome(%+v): %v", st, err)
		}
	}

	_ = mem.MarkCooldown(ctx, "acc-persist-probe", 30*time.Second, "rate_limited")
	_ = sql1.MarkCooldown(ctx, "acc-persist-probe", 30*time.Second, "rate_limited")

	if err := sql1.Close(); err != nil {
		t.Fatalf("sql1.Close: %v", err)
	}

	clock.Advance(45 * time.Second)
	sql2, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger reopen: %v", err)
	}
	defer func() { _ = sql2.Close() }()

	// 重启后 acc-persist-fail 已有 1 次失败样本（SuccessRate=0, health_samples=1），再次成功应为 0.2 而非 1.0
	if err := mem.RecordOutcome(ctx, "acc-persist-fail", true, 12*time.Second); err != nil {
		t.Fatalf("mem post-reopen RecordOutcome: %v", err)
	}
	if err := sql2.RecordOutcome(ctx, "acc-persist-fail", true, 12*time.Second); err != nil {
		t.Fatalf("sql2 post-reopen RecordOutcome: %v", err)
	}

	// 重启后半开状态 acc-persist-probe 成功探活应清除 RequiresProbe
	if err := mem.RecordOutcome(ctx, "acc-persist-probe", true, 4*time.Second); err != nil {
		t.Fatalf("mem probe recovery: %v", err)
	}
	if err := sql2.RecordOutcome(ctx, "acc-persist-probe", true, 4*time.Second); err != nil {
		t.Fatalf("sql2 probe recovery: %v", err)
	}

	snapMem, err := mem.Snapshot(ctx)
	if err != nil {
		t.Fatalf("mem.Snapshot: %v", err)
	}
	snapSQL, err := sql2.Snapshot(ctx)
	if err != nil {
		t.Fatalf("sql2.Snapshot: %v", err)
	}
	if !reflect.DeepEqual(snapMem, snapSQL) {
		t.Fatalf("reopened SQLite snapshot diverged from Memory:\nmem=%#v\nsql=%#v", snapMem, snapSQL)
	}

	// 2. 旧版 SQLite 库（无 health_samples 列）安全 ALTER TABLE 迁移验证
	legacyPath := filepath.Join(t.TempDir(), "legacy-v1.sqlite")
	rawDB, err := sql.Open("sqlite", legacyPath)
	if err != nil {
		t.Fatalf("open raw legacy sqlite: %v", err)
	}
	const legacyDDL = `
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
	INSERT INTO accounts VALUES (
		'legacy-cold', 'dreamina', 'cold', 'official_cli', 1, 1, 0, 2, '{}',
		0.0, 0, 0, NULL, NULL, 0, ''
	);
	INSERT INTO accounts VALUES (
		'legacy-warm', 'libtv', 'warm', 'official_mcp', 1, 2, 0, 2, '{}',
		0.9, 10000000000, 0, NULL, NULL, 1, 'old_429'
	);`
	if _, err := rawDB.ExecContext(ctx, legacyDDL); err != nil {
		_ = rawDB.Close()
		t.Fatalf("seed legacy schema: %v", err)
	}
	if err := rawDB.Close(); err != nil {
		t.Fatalf("close raw legacy sqlite: %v", err)
	}

	migrated, err := NewSQLiteLedger(legacyPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger on legacy DB failed: %v", err)
	}
	defer func() { _ = migrated.Close() }()

	if err := migrated.RecordOutcome(ctx, "legacy-cold", true, 7*time.Second); err != nil {
		t.Fatalf("RecordOutcome legacy-cold: %v", err)
	}
	if err := migrated.RecordOutcome(ctx, "legacy-warm", true, 20*time.Second); err != nil {
		t.Fatalf("RecordOutcome legacy-warm: %v", err)
	}

	mSnap, err := migrated.Snapshot(ctx)
	if err != nil {
		t.Fatalf("migrated.Snapshot: %v", err)
	}
	if len(mSnap) != 2 {
		t.Fatalf("expected 2 migrated accounts, got %d", len(mSnap))
	}
	// legacy-cold: 冷启动首次成功 -> 1.0, 7s
	assertFloatNear(t, "legacy-cold SuccessRate", mSnap[0].Health.SuccessRate, 1.0)
	if mSnap[0].Health.EWMALatency != 7*time.Second {
		t.Fatalf("legacy-cold EWMALatency = %v, want 7s", mSnap[0].Health.EWMALatency)
	}
	// legacy-warm: 既有 0.9 / 10s -> 0.8*0.9+0.2*1.0 = 0.92, 0.8*10s+0.2*20s = 12s, RequiresProbe 清零
	assertFloatNear(t, "legacy-warm SuccessRate", mSnap[1].Health.SuccessRate, 0.92)
	if mSnap[1].Health.EWMALatency != 12*time.Second || mSnap[1].Health.RequiresProbe {
		t.Fatalf("legacy-warm Health = %+v, want EWMALatency=12s RequiresProbe=false", mSnap[1].Health)
	}
}

func TestHealthRecorder_ConcurrentReadWriteRaceSafety(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2026, 12, 16, 14, 0, 0, 0, time.UTC)

	for _, fac := range allLedgerFactories() {
		t.Run(fac.name, func(t *testing.T) {
			t.Parallel()
			ctx := context.Background()
			clock := newFakeClock(baseTime)
			l := fac.open(t, clock).(healthManagedLedger)

			acc := coldStartAccount("acc-race-health", baseTime.Add(24*time.Hour))
			acc.MaxConcurrency = 8
			acc.Buckets[1].Remaining = 10000
			if err := l.UpsertAccount(ctx, acc); err != nil {
				t.Fatalf("UpsertAccount: %v", err)
			}

			const workers = 20
			const iterations = 25
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(workers)
			for w := 0; w < workers; w++ {
				go func(workerID int) {
					defer wg.Done()
					<-start
					for i := 0; i < iterations; i++ {
						succeeded := (workerID+i)%3 != 0
						lat := time.Duration(5+(workerID+i)%15) * time.Second
						if err := l.RecordOutcome(ctx, "acc-race-health", succeeded, lat); err != nil {
							t.Errorf("RecordOutcome err: %v", err)
							return
						}
						if i%5 == 0 {
							if res, err := l.AcquireSlot(ctx, "acc-race-health", domain.BucketMonthlySub, 1, time.Minute); err == nil {
								if succeeded {
									_ = l.Commit(ctx, res.ID, 1)
								} else {
									_ = l.Release(ctx, res.ID)
								}
							}
						}
						if i%7 == 0 {
							_, _ = l.Snapshot(ctx)
						}
					}
				}(w)
			}
			close(start)
			wg.Wait()

			snap, err := l.Snapshot(ctx)
			if err != nil {
				t.Fatalf("final Snapshot: %v", err)
			}
			h := snap[0].Health
			if h.SuccessRate < 0 || h.SuccessRate > 1 || math.IsNaN(h.SuccessRate) {
				t.Fatalf("invalid final SuccessRate: %v", h.SuccessRate)
			}
			if h.EWMALatency < 5*time.Second || h.EWMALatency > 20*time.Second {
				t.Fatalf("unexpected final EWMALatency out of sample bounds [5s, 20s]: %v", h.EWMALatency)
			}
		})
	}
}
