package ledger

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/domain"
)

func newProbeTestAccount(id string, resetsAt time.Time) domain.AccountState {
	rt := resetsAt
	return domain.AccountState{
		ID:               id,
		Provider:         "flow",
		Channel:          domain.ChannelWebSession,
		Enabled:          true,
		MaxConcurrency:   4,
		ImageConcurrency: 4,
		VideoConcurrency: 4,
		Buckets: []domain.CreditBucket{
			{
				Kind:       domain.BucketMonthlySub,
				Remaining:  100,
				KnownExact: true,
				ResetsAt:   &rt,
			},
		},
	}
}

type probeTestLedger interface {
	managedLedger
	MediaSlotAcquirer
	HealthRecorder
}

func openProbeTestLedgers(t *testing.T, clock *fakeClock) []struct {
	name   string
	ledger probeTestLedger
} {
	t.Helper()
	mem := NewMemoryLedger(WithClock(clock.Now))
	dbPath := filepath.Join(t.TempDir(), "probe_gate.sqlite")
	sqlL, err := NewSQLiteLedger(dbPath, WithClock(clock.Now))
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	t.Cleanup(func() { _ = sqlL.Close() })

	return []struct {
		name   string
		ledger probeTestLedger
	}{
		{name: "memory", ledger: mem},
		{name: "sqlite", ledger: sqlL},
	}
}

func TestAtomicSingleProbeGate_BarrierRaceAndCommitRecovery(t *testing.T) {
	t.Parallel()

	const racers = 20
	baseTime := time.Date(2027, 1, 1, 8, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name     string
		useMedia bool
	}{
		{name: "acquire_slot", useMedia: false},
		{name: "acquire_media_slot_mixed", useMedia: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			clock := newFakeClock(baseTime)
			for _, backend := range openProbeTestLedgers(t, clock) {
				t.Run(backend.name, func(t *testing.T) {
					ctx := context.Background()
					acc := newProbeTestAccount("flow-probe-1", baseTime.Add(24*time.Hour))
					if err := backend.ledger.UpsertAccount(ctx, acc); err != nil {
						t.Fatalf("UpsertAccount: %v", err)
					}

					if err := backend.ledger.MarkCooldown(ctx, acc.ID, 30*time.Second, "unusual_activity"); err != nil {
						t.Fatalf("MarkCooldown: %v", err)
					}

					if _, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute); !errors.Is(err, ErrAccountInCooldown) {
						t.Fatalf("expected ErrAccountInCooldown during active cooldown, got %v", err)
					}

					clock.Advance(31 * time.Second)

					var (
						ready      sync.WaitGroup
						done       sync.WaitGroup
						start      = make(chan struct{})
						successCnt atomic.Int32
						busyCnt    atomic.Int32
						otherCnt   atomic.Int32
						mu         sync.Mutex
						winner     Reservation
					)
					ready.Add(racers)
					done.Add(racers)

					for i := 0; i < racers; i++ {
						mediaKind := domain.MediaImage
						if i%2 == 1 {
							mediaKind = domain.MediaVideo
						}
						go func(mk domain.MediaKind) {
							defer done.Done()
							ready.Done()
							<-start

							var (
								res Reservation
								err error
							)
							if tc.useMedia {
								res, err = backend.ledger.AcquireMediaSlot(ctx, acc.ID, mk, domain.BucketMonthlySub, 0, time.Minute)
							} else {
								res, err = backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute)
							}
							if err == nil {
								successCnt.Add(1)
								mu.Lock()
								winner = res
								mu.Unlock()
								return
							}
							if errors.Is(err, ErrAccountProbeBusy) {
								busyCnt.Add(1)
								return
							}
							otherCnt.Add(1)
							t.Errorf("unexpected acquire error: %v", err)
						}(mediaKind)
					}

					ready.Wait()
					close(start)
					done.Wait()

					if got := successCnt.Load(); got != 1 {
						t.Fatalf("expected exactly 1 probe acquisition to succeed, got %d", got)
					}
					if got := busyCnt.Load(); got != racers-1 {
						t.Fatalf("expected %d ErrAccountProbeBusy failures, got %d (other=%d)", racers-1, got, otherCnt.Load())
					}

					snaps, err := backend.ledger.Snapshot(ctx)
					if err != nil {
						t.Fatalf("Snapshot: %v", err)
					}
					if len(snaps) != 1 || snaps[0].ActiveSlots != 1 || !snaps[0].Health.RequiresProbe {
						t.Fatalf("expected ActiveSlots=1 and RequiresProbe=true during probe, got %+v", snaps)
					}

					if _, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute); !errors.Is(err, ErrAccountProbeBusy) {
						t.Fatalf("expected ErrAccountProbeBusy while probe is active, got %v", err)
					}

					if err := backend.ledger.Commit(ctx, winner.ID, 0); err != nil {
						t.Fatalf("Commit winner: %v", err)
					}

					snaps, err = backend.ledger.Snapshot(ctx)
					if err != nil {
						t.Fatalf("Snapshot after commit: %v", err)
					}
					if snaps[0].ActiveSlots != 0 || snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil != nil {
						t.Fatalf("expected probe and cooldown cleared after Commit, got %+v", snaps[0])
					}

					holds := make([]Reservation, 0, 4)
					for i := 0; i < 4; i++ {
						res, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute)
						if err != nil {
							t.Fatalf("full concurrency acquire %d failed after probe commit: %v", i, err)
						}
						holds = append(holds, res)
					}
					if _, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute); !errors.Is(err, ErrConcurrencyLimitReached) {
						t.Fatalf("expected ErrConcurrencyLimitReached on 5th slot, got %v", err)
					}
					for _, h := range holds {
						if err := backend.ledger.Release(ctx, h.ID); err != nil {
							t.Fatalf("Release %s: %v", h.ID, err)
						}
					}
				})
			}
		})
	}
}

func TestAtomicSingleProbeGate_ReleaseExpireInFlightDrainAndExactBoundary(t *testing.T) {
	t.Parallel()

	baseTime := time.Date(2027, 1, 1, 9, 0, 0, 0, time.UTC)
	clock := newFakeClock(baseTime)

	for _, backend := range openProbeTestLedgers(t, clock) {
		t.Run(backend.name, func(t *testing.T) {
			ctx := context.Background()
			acc := newProbeTestAccount("flow-probe-edge", baseTime.Add(24*time.Hour))
			if err := backend.ledger.UpsertAccount(ctx, acc); err != nil {
				t.Fatalf("UpsertAccount: %v", err)
			}

			// 1. In-flight slot held BEFORE MarkCooldown must block new probes even after cooldown expires until drained.
			preHold, err := backend.ledger.AcquireMediaSlot(ctx, acc.ID, domain.MediaImage, domain.BucketMonthlySub, 0, 5*time.Minute)
			if err != nil {
				t.Fatalf("pre-cooldown AcquireMediaSlot: %v", err)
			}
			if err := backend.ledger.MarkCooldown(ctx, acc.ID, 10*time.Second, "throttled"); err != nil {
				t.Fatalf("MarkCooldown: %v", err)
			}

			// Exact boundary: clock.Now() == CooldownUntil (advance exactly 10s).
			clock.Advance(10 * time.Second)
			if _, err := backend.ledger.AcquireMediaSlot(ctx, acc.ID, domain.MediaVideo, domain.BucketMonthlySub, 0, time.Minute); !errors.Is(err, ErrAccountProbeBusy) {
				t.Fatalf("expected ErrAccountProbeBusy at exact expiry while pre-cooldown slot still active, got %v", err)
			}
			if err := backend.ledger.Release(ctx, preHold.ID); err != nil {
				t.Fatalf("Release preHold: %v", err)
			}

			// 2. Still at exact boundary now == CooldownUntil with ActiveSlots == 0: single probe must succeed.
			probe1, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, 30*time.Second)
			if err != nil {
				t.Fatalf("expected probe acquisition at exact CooldownUntil boundary to succeed, got %v", err)
			}

			// 3. Releasing a failed probe keeps RequiresProbe == true and frees ActiveSlots to 0 without wedging.
			if err := backend.ledger.Release(ctx, probe1.ID); err != nil {
				t.Fatalf("Release failed probe1: %v", err)
			}
			snaps, err := backend.ledger.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot after Release: %v", err)
			}
			if snaps[0].ActiveSlots != 0 || !snaps[0].Health.RequiresProbe {
				t.Fatalf("expected ActiveSlots=0 and RequiresProbe=true after failed probe Release, got %+v", snaps[0])
			}

			// 4. Expired probe lease reclaimed via ReclaimExpired also preserves RequiresProbe == true and unblocks next probe.
			probe2, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, 15*time.Second)
			if err != nil {
				t.Fatalf("AcquireSlot probe2: %v", err)
			}
			clock.Advance(16 * time.Second)
			reclaimed, err := backend.ledger.ReclaimExpired(ctx, clock.Now())
			if err != nil || reclaimed != 1 {
				t.Fatalf("ReclaimExpired = (%d, %v), want (1, nil); probe2=%s", reclaimed, err, probe2.ID)
			}
			snaps, err = backend.ledger.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot after ReclaimExpired: %v", err)
			}
			if snaps[0].ActiveSlots != 0 || !snaps[0].Health.RequiresProbe {
				t.Fatalf("expected ActiveSlots=0 and RequiresProbe=true after expired probe reclaim, got %+v", snaps[0])
			}

			// 5. Subsequent probe succeeds and Commit clears RequiresProbe.
			probe3, err := backend.ledger.AcquireSlot(ctx, acc.ID, domain.BucketMonthlySub, 0, time.Minute)
			if err != nil {
				t.Fatalf("AcquireSlot probe3 after reclaim: %v", err)
			}
			if err := backend.ledger.Commit(ctx, probe3.ID, 0); err != nil {
				t.Fatalf("Commit probe3: %v", err)
			}
			snaps, err = backend.ledger.Snapshot(ctx)
			if err != nil {
				t.Fatalf("Snapshot after probe3 Commit: %v", err)
			}
			if snaps[0].Health.RequiresProbe || snaps[0].Health.CooldownUntil != nil {
				t.Fatalf("expected RequiresProbe and CooldownUntil cleared after probe3 Commit, got %+v", snaps[0].Health)
			}
		})
	}
}
