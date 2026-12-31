package app

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
	"github.com/HuangYuChuh/difflo/internal/vault"
)

type quotaControllableAdapter struct {
	controllableAdapter
	quotaFn func(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error)
}

func (a *quotaControllableAdapter) Quota(ctx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
	if a.quotaFn != nil {
		return a.quotaFn(ctx, accountID)
	}
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
}

type spyLedger struct {
	ledger.Ledger
	reclaimCalls atomic.Int32
	closed       atomic.Bool
	raceAfterEnd atomic.Bool
	reclaimCh    chan struct{}
}

func (s *spyLedger) ReclaimExpired(ctx context.Context, now time.Time) (int, error) {
	if s.closed.Load() {
		s.raceAfterEnd.Store(true)
	}
	n, err := s.Ledger.ReclaimExpired(ctx, now)
	s.reclaimCalls.Add(1)
	select {
	case s.reclaimCh <- struct{}{}:
	default:
	}
	return n, err
}

func (s *spyLedger) Snapshot(ctx context.Context) ([]domain.AccountState, error) {
	if s.closed.Load() {
		s.raceAfterEnd.Store(true)
	}
	return s.Ledger.Snapshot(ctx)
}

func (s *spyLedger) UpsertAccount(ctx context.Context, state domain.AccountState) error {
	if s.closed.Load() {
		s.raceAfterEnd.Store(true)
	}
	if up, ok := s.Ledger.(accountUpserter); ok {
		return up.UpsertAccount(ctx, state)
	}
	return nil
}

func (s *spyLedger) Close() error {
	s.closed.Store(true)
	if c, ok := s.Ledger.(interface{ Close() error }); ok {
		return c.Close()
	}
	return nil
}

func TestDefaultBackgroundConfigValues(t *testing.T) {
	cfg := DefaultBackgroundConfig()
	if cfg.ReclaimInterval != 30*time.Second {
		t.Fatalf("expected default ReclaimInterval=30s, got %v", cfg.ReclaimInterval)
	}
	if cfg.QuotaSyncInterval != 5*time.Minute {
		t.Fatalf("expected default QuotaSyncInterval=5m, got %v", cfg.QuotaSyncInterval)
	}
	if cfg.FlowCookieRotateInterval != 30*time.Minute {
		t.Fatalf("expected default FlowCookieRotateInterval=30m, got %v", cfg.FlowCookieRotateInterval)
	}
}

func TestBackgroundReclaimAndQuotaSyncWithGracefulClose(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "bg-sqlite.db")
	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	spy := &spyLedger{
		Ledger:    sqlLedger,
		reclaimCh: make(chan struct{}, 16),
	}

	acc := testAccount("acc-bg-1", "quotaprov", 1, 50.0)
	if err := sqlLedger.UpsertAccount(ctx, acc); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	res, err := sqlLedger.AcquireSlot(ctx, "acc-bg-1", domain.BucketDailyFree, 10.0, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("AcquireSlot: %v", err)
	}
	if res.ID == "" {
		t.Fatal("expected non-empty reservation ID")
	}

	var quotaCalls atomic.Int32
	quotaSyncedCh := make(chan struct{}, 16)
	adp := &quotaControllableAdapter{
		controllableAdapter: controllableAdapter{name: "quotaprov"},
		quotaFn: func(_ context.Context, accountID string) (adapter.QuotaSnapshot, error) {
			n := quotaCalls.Add(1)
			select {
			case quotaSyncedCh <- struct{}{}:
			default:
			}
			return adapter.QuotaSnapshot{
				AccountID: accountID,
				Buckets: []domain.CreditBucket{
					{
						Kind:       domain.BucketDailyFree,
						Remaining:  80.0 + float64(n),
						KnownExact: true,
					},
				},
			}, nil
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-bg-test",
		Ledger:   spy,
		Adapters: map[string]adapter.ProviderAdapter{"quotaprov": adp},
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}

	time.Sleep(10 * time.Millisecond)

	rt.StartBackground(ctx, BackgroundConfig{
		ReclaimInterval:   8 * time.Millisecond,
		QuotaSyncInterval: 10 * time.Millisecond,
	})

	deadline := time.After(3 * time.Second)
	for {
		snaps, snapErr := sqlLedger.Snapshot(ctx)
		if snapErr != nil {
			t.Fatalf("Snapshot: %v", snapErr)
		}
		if len(snaps) == 1 && snaps[0].ActiveSlots == 0 && snaps[0].Buckets[0].Remaining >= 81.0 && spy.reclaimCalls.Load() >= 1 && quotaCalls.Load() >= 1 {
			break
		}
		select {
		case <-spy.reclaimCh:
		case <-quotaSyncedCh:
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			t.Fatalf("timed out waiting for background reclaim and quota sync; reclaimCalls=%d quotaCalls=%d snaps=%+v",
				spy.reclaimCalls.Load(), quotaCalls.Load(), snaps)
		}
	}

	closeCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("rt.Close: %v", err)
	}

	if spy.raceAfterEnd.Load() {
		t.Fatal("background worker accessed ledger after Ledger.Close()")
	}

	reclaimAtClose := spy.reclaimCalls.Load()
	quotaAtClose := quotaCalls.Load()
	time.Sleep(35 * time.Millisecond)
	if got := spy.reclaimCalls.Load(); got != reclaimAtClose {
		t.Fatalf("reclaim continued after Close: before=%d after=%d", reclaimAtClose, got)
	}
	if got := quotaCalls.Load(); got != quotaAtClose {
		t.Fatalf("quota sync continued after Close: before=%d after=%d", quotaAtClose, got)
	}
}

func TestBackgroundDisableFlagsAndGoroutineCleanExit(t *testing.T) {
	t.Run("zero_and_negative_intervals_disable_each_worker", func(t *testing.T) {
		ctx := context.Background()
		mem := ledger.NewMemoryLedger()
		_ = mem.UpsertAccount(ctx, testAccount("acc-dis", "quotaprov", 1, 20.0))
		spy := &spyLedger{Ledger: mem, reclaimCh: make(chan struct{}, 8)}

		var quotaCalls atomic.Int32
		adp := &quotaControllableAdapter{
			controllableAdapter: controllableAdapter{name: "quotaprov"},
			quotaFn: func(_ context.Context, accountID string) (adapter.QuotaSnapshot, error) {
				quotaCalls.Add(1)
				return adapter.QuotaSnapshot{AccountID: accountID}, nil
			},
		}

		rt, err := Build(Config{
			Ledger:   spy,
			Adapters: map[string]adapter.ProviderAdapter{"quotaprov": adp},
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}

		baseGoroutines := runtime.NumGoroutine()
		rt.StartBackground(ctx, BackgroundConfig{
			ReclaimInterval:   0,
			QuotaSyncInterval: -1 * time.Second,
		})
		time.Sleep(25 * time.Millisecond)
		if spy.reclaimCalls.Load() != 0 || quotaCalls.Load() != 0 {
			t.Fatalf("expected 0 calls when disabled, got reclaim=%d quota=%d", spy.reclaimCalls.Load(), quotaCalls.Load())
		}

		rt.StartBackground(ctx, BackgroundConfig{
			ReclaimInterval:   8 * time.Millisecond,
			QuotaSyncInterval: 0,
		})
		select {
		case <-spy.reclaimCh:
		case <-time.After(2 * time.Second):
			t.Fatal("expected reclaim tick when ReclaimInterval > 0")
		}
		if quotaCalls.Load() != 0 {
			t.Fatalf("expected quota sync disabled when QuotaSyncInterval == 0, got %d", quotaCalls.Load())
		}

		rt.StartBackground(ctx, BackgroundConfig{
			ReclaimInterval:   -5 * time.Millisecond,
			QuotaSyncInterval: 8 * time.Millisecond,
		})
		deadline := time.Now().Add(2 * time.Second)
		for quotaCalls.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		if quotaCalls.Load() == 0 {
			t.Fatal("expected quota sync tick when QuotaSyncInterval > 0")
		}

		if err := rt.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}

		settled := false
		for i := 0; i < 20; i++ {
			if runtime.NumGoroutine() <= baseGoroutines+1 {
				settled = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !settled {
			t.Fatalf("possible goroutine leak: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
		}
	})

	t.Run("asset_prune_runs_periodically_and_exits_cleanly", func(t *testing.T) {
		ctx := context.Background()
		mem := ledger.NewMemoryLedger()
		store := staging.NewMemoryAssetStore()
		// Save two valid PNGs so total bytes exceeds MaxTotalBytes=1.
		for i := 0; i < 2; i++ {
			if _, err := store.Save(ctx, "a.png", staging.MimePNG, makeTestPNG(t)); err != nil {
				t.Fatalf("store.Save: %v", err)
			}
		}

		rt, err := Build(Config{
			Ledger:     mem,
			AssetStore: store,
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}

		def := DefaultBackgroundConfig()
		if def.AssetPruneInterval != 10*time.Minute {
			t.Fatalf("expected default AssetPruneInterval=10m, got %v", def.AssetPruneInterval)
		}

		baseGoroutines := runtime.NumGoroutine()
		rt.StartBackground(ctx, BackgroundConfig{
			AssetPruneInterval: 5 * time.Millisecond,
			AssetPrunePolicy: staging.PrunePolicy{
				MaxTotalBytes: 1, // forces all assets evicted
			},
		})

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			res, err := store.Prune(ctx, time.Now(), staging.PrunePolicy{})
			if err != nil {
				t.Fatalf("Prune inspect: %v", err)
			}
			if res.RemainingCount == 0 {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		res, _ := store.Prune(ctx, time.Now(), staging.PrunePolicy{})
		if res.RemainingCount != 0 {
			t.Fatalf("expected background prune to evict assets, remaining=%d", res.RemainingCount)
		}

		if err := rt.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		settled := false
		for i := 0; i < 20; i++ {
			if runtime.NumGoroutine() <= baseGoroutines+1 {
				settled = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !settled {
			t.Fatalf("possible goroutine leak after asset prune close: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
		}
	})

	t.Run("concurrent_start_and_close_is_race_free", func(t *testing.T) {
		for iter := 0; iter < 10; iter++ {
			mem := ledger.NewMemoryLedger()
			_ = mem.UpsertAccount(context.Background(), testAccount("acc-race", "quotaprov", 1, 10.0))
			adp := &quotaControllableAdapter{
				controllableAdapter: controllableAdapter{name: "quotaprov"},
				quotaFn: func(qCtx context.Context, accountID string) (adapter.QuotaSnapshot, error) {
					select {
					case <-qCtx.Done():
						return adapter.QuotaSnapshot{}, qCtx.Err()
					case <-time.After(2 * time.Millisecond):
						return adapter.QuotaSnapshot{AccountID: accountID}, nil
					}
				},
			}
			rt, err := Build(Config{
				Ledger:   mem,
				Adapters: map[string]adapter.ProviderAdapter{"quotaprov": adp},
			})
			if err != nil {
				t.Fatalf("Build: %v", err)
			}

			var wg sync.WaitGroup
			wg.Add(2)
			go func() {
				defer wg.Done()
				rt.StartBackground(context.Background(), BackgroundConfig{
					ReclaimInterval:   2 * time.Millisecond,
					QuotaSyncInterval: 2 * time.Millisecond,
				})
			}()
			go func() {
				defer wg.Done()
				time.Sleep(3 * time.Millisecond)
				_ = rt.Close(context.Background())
			}()
			wg.Wait()
			_ = rt.Close(context.Background())
		}
	})

	t.Run("flow_cookie_rotation_runs_and_exits_cleanly", func(t *testing.T) {
		ctx := context.Background()
		mem := ledger.NewMemoryLedger()
		mv, err := vault.NewMemoryVault(bytes.Repeat([]byte{0x22}, vault.AES256KeySize))
		if err != nil {
			t.Fatalf("NewMemoryVault: %v", err)
		}
		now := time.Now().UTC()
		if _, _, err := flow.SaveSession(mv, flow.SessionRecord{
			Email:     "bg-flow@example.com",
			AccountID: "flow-bg",
			Cookies: []flow.StoredCookie{
				{Name: "__Secure-OSID", Value: "bg_old_osid_1111", Domain: "flow.google.com", HostOnly: true, Path: "/", Secure: true},
				{Name: "SID", Value: "bg_sid_1111", Domain: ".google.com", Path: "/", Secure: true},
			},
		}, now); err != nil {
			t.Fatalf("SaveSession: %v", err)
		}

		rotatedCh := make(chan struct{}, 4)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.SetCookie(w, &http.Cookie{
				Name:     "__Secure-OSID",
				Value:    "bg_rotated_osid_2222",
				Path:     "/",
				Secure:   true,
				HttpOnly: true,
				MaxAge:   3600,
			})
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`<html><script>window.WIZ_global_data = {"cfb2h":"boq_labs-ai-sandbox-frontend_20260401","oPEP7c":"bg-flow@example.com"};</script></html>`))
			select {
			case rotatedCh <- struct{}{}:
			default:
			}
		}))
		defer srv.Close()

		flowMgr, err := flow.NewSessionManager(flow.SessionManagerConfig{
			Vault:          mv,
			DefaultBaseURL: srv.URL,
			HTTPClient:     srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewSessionManager: %v", err)
		}

		rt, err := Build(Config{
			Ledger:       mem,
			FlowSessions: flowMgr,
		})
		if err != nil {
			t.Fatalf("Build: %v", err)
		}

		baseGoroutines := runtime.NumGoroutine()
		rt.StartBackground(ctx, BackgroundConfig{
			FlowCookieRotateInterval: 10 * time.Millisecond,
		})

		select {
		case <-rotatedCh:
		case <-time.After(3 * time.Second):
			_ = rt.Close(context.Background())
			t.Fatal("timed out waiting for background Flow cookie rotation")
		}

		deadline := time.Now().Add(2 * time.Second)
		for time.Now().Before(deadline) {
			rec, err := flow.LoadSessionByEmail(mv, "bg-flow@example.com")
			if err == nil && strings.Contains(flow.CookieHeaderForURL(rec.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "bg_rotated_osid_2222") {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		rec, err := flow.LoadSessionByEmail(mv, "bg-flow@example.com")
		if err != nil || !strings.Contains(flow.CookieHeaderForURL(rec.Cookies, "https://flow.google.com/projects", time.Now().UTC()), "bg_rotated_osid_2222") {
			t.Fatalf("expected rotated Flow cookie in vault, rec=%+v err=%v", rec, err)
		}

		if err := rt.Close(context.Background()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		srv.Client().CloseIdleConnections()
		srv.Close()
		settled := false
		for i := 0; i < 20; i++ {
			if runtime.NumGoroutine() <= baseGoroutines+1 {
				settled = true
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !settled {
			t.Fatalf("possible goroutine leak after Flow rotation close: baseline=%d current=%d", baseGoroutines, runtime.NumGoroutine())
		}
	})
}
