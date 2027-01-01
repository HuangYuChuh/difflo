package app

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter/flow"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

const (
	DefaultReclaimInterval          = 30 * time.Second
	DefaultQuotaSyncInterval        = 5 * time.Minute
	DefaultAssetPruneInterval       = 10 * time.Minute
	DefaultFlowCookieRotateInterval = flow.DefaultRotateInterval
	minBackgroundDrainGrace         = 250 * time.Millisecond
)

type BackgroundConfig struct {
	ReclaimInterval          time.Duration
	QuotaSyncInterval        time.Duration
	AssetPruneInterval       time.Duration
	AssetPrunePolicy         staging.PrunePolicy
	FlowCookieRotateInterval time.Duration
	Clock                    func() time.Time
}

func DefaultBackgroundConfig() BackgroundConfig {
	return BackgroundConfig{
		ReclaimInterval:          DefaultReclaimInterval,
		QuotaSyncInterval:        DefaultQuotaSyncInterval,
		AssetPruneInterval:       DefaultAssetPruneInterval,
		FlowCookieRotateInterval: DefaultFlowCookieRotateInterval,
	}
}

// DefaultBackgroundConfig returns the default background maintenance configuration
// populated with any AssetPrunePolicy and Flow rotation interval wired into the Runtime.
func (r *Runtime) DefaultBackgroundConfig() BackgroundConfig {
	cfg := DefaultBackgroundConfig()
	if r != nil {
		cfg.AssetPrunePolicy = r.AssetPrunePolicy
		if r.flowRotateIntervalSet {
			cfg.FlowCookieRotateInterval = r.flowRotateInterval
		}
	}
	return cfg
}

type backgroundState struct {
	mu     sync.Mutex
	closed bool
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *Runtime) StartBackground(ctx context.Context, cfg BackgroundConfig) {
	if r == nil || r.Ledger == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}

	r.bg.mu.Lock()
	if r.bg.closed {
		r.bg.mu.Unlock()
		return
	}
	prevCancel := r.bg.cancel
	prevDone := r.bg.done
	r.bg.cancel = nil
	r.bg.done = nil
	r.bg.mu.Unlock()

	if prevCancel != nil {
		prevCancel()
	}
	if prevDone != nil {
		select {
		case <-prevDone:
		case <-ctx.Done():
			return
		}
	}

	pruner, canPrune := r.AssetStore.(staging.PrunableAssetStore)
	pruneEnabled := canPrune && cfg.AssetPruneInterval > 0 && cfg.AssetPrunePolicy.Enabled()
	flowRotateEnabled := r.FlowSessions != nil && cfg.FlowCookieRotateInterval > 0

	if cfg.ReclaimInterval <= 0 && cfg.QuotaSyncInterval <= 0 && !pruneEnabled && !flowRotateEnabled {
		return
	}

	r.bg.mu.Lock()
	defer r.bg.mu.Unlock()

	if r.bg.closed || ctx.Err() != nil {
		return
	}

	if r.bg.cancel != nil {
		r.bg.cancel()
	}

	workerCount := int32(0)
	if cfg.ReclaimInterval > 0 {
		workerCount++
	}
	if cfg.QuotaSyncInterval > 0 {
		workerCount++
	}
	if pruneEnabled {
		workerCount++
	}
	if flowRotateEnabled {
		workerCount++
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	genDone := make(chan struct{})
	var remaining atomic.Int32
	remaining.Store(workerCount)
	markWorkerDone := func() {
		if remaining.Add(-1) == 0 {
			close(genDone)
		}
	}

	r.bg.cancel = bgCancel
	r.bg.done = genDone

	if cfg.ReclaimInterval > 0 {
		go r.runReclaimLoop(bgCtx, cfg.ReclaimInterval, clock, markWorkerDone)
	}
	if cfg.QuotaSyncInterval > 0 {
		go r.runQuotaSyncLoop(bgCtx, cfg.QuotaSyncInterval, markWorkerDone)
	}
	if pruneEnabled {
		go r.runAssetPruneLoop(bgCtx, pruner, cfg.AssetPruneInterval, cfg.AssetPrunePolicy, clock, markWorkerDone)
	}
	if flowRotateEnabled {
		go r.runFlowCookieRotateLoop(bgCtx, cfg.FlowCookieRotateInterval, clock, markWorkerDone)
	}
}

func (r *Runtime) runReclaimLoop(ctx context.Context, interval time.Duration, clock func() time.Time, onDone func()) {
	defer onDone()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			_, _ = r.Ledger.ReclaimExpired(ctx, clock())
		}
	}
}

func (r *Runtime) runQuotaSyncLoop(ctx context.Context, interval time.Duration, onDone func()) {
	defer onDone()
	if ctx.Err() != nil {
		return
	}
	_ = r.SyncQuotas(ctx)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			_ = r.SyncQuotas(ctx)
		}
	}
}

func (r *Runtime) runAssetPruneLoop(
	ctx context.Context,
	pruner staging.PrunableAssetStore,
	interval time.Duration,
	policy staging.PrunePolicy,
	clock func() time.Time,
	onDone func(),
) {
	defer onDone()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if ctx.Err() != nil {
				return
			}
			_, _ = pruner.Prune(ctx, clock(), policy)
		}
	}
}

func (r *Runtime) runFlowCookieRotateLoop(
	ctx context.Context,
	interval time.Duration,
	clock func() time.Time,
	onDone func(),
) {
	defer onDone()
	r.FlowSessions.RunWithInterval(ctx, interval, clock)
}

func (r *Runtime) cancelBackground() (chan struct{}, bool) {
	r.bg.mu.Lock()
	defer r.bg.mu.Unlock()

	r.bg.closed = true
	if r.bg.cancel != nil {
		r.bg.cancel()
		r.bg.cancel = nil
	}
	done := r.bg.done
	r.bg.done = nil
	return done, done != nil
}

func (r *Runtime) waitBackground(ctx context.Context, done <-chan struct{}) error {
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	default:
	}

	waitCtx := ctx
	var waitCancel context.CancelFunc
	needFallback := waitCtx == nil || waitCtx.Err() != nil
	if !needFallback {
		if dl, ok := waitCtx.Deadline(); ok && time.Until(dl) < minBackgroundDrainGrace {
			needFallback = true
		}
	}
	if needFallback {
		waitCtx, waitCancel = context.WithTimeout(context.Background(), fallbackEngineDrainLimit)
	}
	if waitCancel != nil {
		defer waitCancel()
	}

	select {
	case <-done:
		return nil
	case <-waitCtx.Done():
		return fmt.Errorf("stop background workers: %w", waitCtx.Err())
	}
}
