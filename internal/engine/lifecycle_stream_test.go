package engine_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
)

// 场景 5：Cancel 覆盖 Preparing 与 Running 阶段取消，正确释放槽位、拒绝终态重复取消且无 goroutine 泄漏。
func TestCancelInPreparingAndRunningReleasesSlotsCleanly(t *testing.T) {
	baselineGoroutines := runtime.NumGoroutine()

	t.Run("cancel_during_preparing", func(t *testing.T) {
		cfg := fastTestConfig()
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "kling", 1, domain.BucketDailyFree, 100),
			makeTestAccount("acc-2", "kling", 2, domain.BucketDailyFree, 100),
		)

		enteredPrepare := make(chan struct{})
		adp := newScriptedAdapter("kling")
		adp.prepareFn = func(ctx context.Context, _ string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			close(enteredPrepare)
			<-ctx.Done()
			return adapter.PreparedPayload{}, ctx.Err()
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"kling": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:      domain.MediaImage,
			Prompt:    "cancel in preparing",
			RouteMode: domain.RouteOrder,
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		<-enteredPrepare
		if err := eng.Cancel(context.Background(), job.ID); err != nil {
			t.Fatalf("Cancel during preparing failed: %v", err)
		}

		snap, err := eng.Get(job.ID)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if snap.Phase != domain.PhaseCanceled {
			t.Fatalf("want PhaseCanceled, got %s", snap.Phase)
		}
		if len(led.cooldownHistory()) != 0 {
			t.Fatalf("user cancellation must not mark account cooldown: %+v", led.cooldownHistory())
		}
		if adp.callsFor("acc-2") != (accountCallCounts{}) {
			t.Fatalf("canceled job in Prepare must not failover to acc-2: %+v", adp.callsFor("acc-2"))
		}
		if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 || led.accountRemaining("acc-1", domain.BucketDailyFree) != 100 {
			t.Fatalf("slot or credits leaked after preparing cancel")
		}
		if err := eng.Cancel(context.Background(), job.ID); !errors.Is(err, engine.ErrJobAlreadyTerminal) {
			t.Fatalf("second Cancel on terminal job want ErrJobAlreadyTerminal, got %v", err)
		}
	})

	t.Run("cancel_during_running_poll", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.PollInterval = 50 * time.Millisecond
		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "vidu", 1, domain.BucketMonthlySub, 100),
		)

		enteredRunning := make(chan struct{})
		var once sync.Once
		adp := newScriptedAdapter("vidu")
		adp.pollFn = func(ctx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			once.Do(func() { close(enteredRunning) })
			return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 40}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"vidu": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaVideo,
			Prompt: "cancel in running",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		ch, unsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("Subscribe failed: %v", err)
		}
		defer unsub()

		<-enteredRunning
		for ev := range ch {
			if ev.Phase == domain.PhaseRunning {
				break
			}
		}

		if err := eng.Cancel(context.Background(), job.ID); err != nil {
			t.Fatalf("Cancel during running failed: %v", err)
		}

		var sawCanceledEvent bool
		for ev := range ch {
			if ev.Phase == domain.PhaseCanceled {
				sawCanceledEvent = true
			}
		}
		if !sawCanceledEvent {
			t.Fatal("expected PhaseCanceled event broadcast before channel close")
		}

		snap, err := eng.Get(job.ID)
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		if snap.Phase != domain.PhaseCanceled {
			t.Fatalf("want PhaseCanceled, got %s", snap.Phase)
		}
		if led.activeReservationCount() != 0 || led.totalActiveSlots() != 0 || led.accountRemaining("acc-1", domain.BucketMonthlySub) != 100 {
			t.Fatalf("slot or credits not released on running cancel")
		}
		if led.doubleSettleCount() != 0 {
			t.Fatalf("double settlement detected: %d", led.doubleSettleCount())
		}
	})

	runtime.GC()
	if current := runtime.NumGoroutine(); current > baselineGoroutines+4 {
		t.Fatalf("potential goroutine leak: baseline=%d current=%d", baselineGoroutines, current)
	}
}

// 场景 6：Subscribe 事件流完整阶段顺序、进度推进、终态自动关通道、慢消费者不阻塞、退订清理幂等。
func TestSubscribePhaseSequenceSlowConsumerAndUnsubscribe(t *testing.T) {
	t.Run("full_phase_order_progress_unsubscribe_and_terminal_close", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.SubscriberBufferSize = 32
		cfg.PollInterval = time.Millisecond

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 100),
		)

		subscribersAttached := make(chan struct{})
		adp := newScriptedAdapter("dreamina")
		adp.prepareFn = func(ctx context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
			select {
			case <-subscribersAttached:
			case <-ctx.Done():
				return adapter.PreparedPayload{}, ctx.Err()
			}
			return adapter.PreparedPayload{
				Provider:  "dreamina",
				AccountID: accountID,
				Params:    map[string]any{"prompt": spec.Prompt},
			}, nil
		}

		var pollStep atomic.Int32
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			switch pollStep.Add(1) {
			case 1:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 20}, nil
			case 2:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 55}, nil
			case 3:
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: 85}, nil
			default:
				return adapter.UpstreamStatus{
					Phase:      domain.PhaseSucceeded,
					Progress:   100,
					MediaURLs:  []string{"/v1/media/files/stream-done.png"},
					CreditCost: 8,
				}, nil
			}
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "event stream lifecycle",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		unsubCh, earlyUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("early Subscribe failed: %v", err)
		}
		earlyUnsub()
		earlyUnsub()
		for range unsubCh {
		}

		fastCh, fastUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("fast Subscribe failed: %v", err)
		}
		defer fastUnsub()

		close(subscribersAttached)

		var received []engine.Event
		for ev := range fastCh {
			received = append(received, ev)
		}

		var distinctPhases []domain.JobPhase
		var runningProgress []int
		for _, ev := range received {
			if len(distinctPhases) == 0 || distinctPhases[len(distinctPhases)-1] != ev.Phase {
				distinctPhases = append(distinctPhases, ev.Phase)
			}
			if ev.Phase == domain.PhaseRunning {
				runningProgress = append(runningProgress, ev.Progress)
			}
		}

		wantPhases := []domain.JobPhase{
			domain.PhaseQueued,
			domain.PhasePreparing,
			domain.PhaseCommitted,
			domain.PhaseRunning,
			domain.PhaseSucceeded,
		}
		if !slices.Equal(distinctPhases, wantPhases) {
			t.Fatalf("phase order mismatch: got %v, want %v", distinctPhases, wantPhases)
		}
		if !slices.Equal(runningProgress, []int{20, 55, 85}) {
			t.Fatalf("unexpected running progress events: %v", runningProgress)
		}

		lateCh, lateUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("late Subscribe failed: %v", err)
		}
		defer lateUnsub()
		var lateEvents []engine.Event
		for ev := range lateCh {
			lateEvents = append(lateEvents, ev)
		}
		if len(lateEvents) == 0 || lateEvents[len(lateEvents)-1].Phase != domain.PhaseSucceeded {
			t.Fatalf("expected late subscriber to receive terminal event and closed channel, got %+v", lateEvents)
		}
	})

	t.Run("stalled_slow_consumer_never_blocks_state_machine", func(t *testing.T) {
		cfg := fastTestConfig()
		cfg.SubscriberBufferSize = 2
		cfg.PollInterval = 200 * time.Microsecond
		cfg.PollTimeout = 2 * time.Second

		led := newMemoryTestLedger(
			cfg.Clock,
			makeTestAccount("acc-1", "dreamina", 1, domain.BucketDailyFree, 100),
		)

		subscribersAttached := make(chan struct{})
		adp := newScriptedAdapter("dreamina")
		adp.prepareFn = func(ctx context.Context, accountID string, _ domain.JobSpec) (adapter.PreparedPayload, error) {
			select {
			case <-subscribersAttached:
			case <-ctx.Done():
				return adapter.PreparedPayload{}, ctx.Err()
			}
			return adapter.PreparedPayload{Provider: "dreamina", AccountID: accountID}, nil
		}

		var step atomic.Int32
		adp.pollFn = func(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			n := int(step.Add(1))
			if n <= 20 {
				return adapter.UpstreamStatus{Phase: domain.PhaseRunning, Progress: n * 4}, nil
			}
			return adapter.UpstreamStatus{
				Phase:      domain.PhaseSucceeded,
				Progress:   100,
				MediaURLs:  []string{"/v1/media/files/nonblocking.png"},
				CreditCost: 6,
			}, nil
		}

		eng := engine.New(led, map[string]adapter.ProviderAdapter{"dreamina": adp}, cfg)
		defer func() { _ = eng.Close(context.Background()) }()

		job, err := eng.Submit(context.Background(), domain.JobSpec{
			Kind:   domain.MediaImage,
			Prompt: "slow consumer pressure test",
		})
		if err != nil {
			t.Fatalf("Submit failed: %v", err)
		}

		slowCh, slowUnsub, err := eng.Subscribe(job.ID)
		if err != nil {
			t.Fatalf("slow Subscribe failed: %v", err)
		}
		defer slowUnsub()

		close(subscribersAttached)

		finalJob := waitTerminalJob(t, eng, job.ID)
		if finalJob.Phase != domain.PhaseSucceeded {
			t.Fatalf("want PhaseSucceeded despite stalled subscriber, got %s", finalJob.Phase)
		}

		var buffered []engine.Event
		for ev := range slowCh {
			buffered = append(buffered, ev)
		}
		if len(buffered) == 0 || buffered[len(buffered)-1].Phase != domain.PhaseSucceeded {
			t.Fatalf("expected closed slowCh ending in PhaseSucceeded, got %+v", buffered)
		}
	})
}

// 边界与错误分支：非法参数、未知 JobID、所有候选耗尽、Engine 关闭后拒绝新提交与在途收敛。
func TestValidationNotFoundExhaustedCandidatesAndEngineShutdown(t *testing.T) {
	cfg := fastTestConfig()
	led := newMemoryTestLedger(
		cfg.Clock,
		makeTestAccount("acc-1", "unregistered-provider", 1, domain.BucketDailyFree, 50),
	)
	eng := engine.New(led, nil, cfg)

	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "   "}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("empty prompt want ErrInvalidJobSpec, got %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: "unknown", Prompt: "hello"}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("invalid kind want ErrInvalidJobSpec, got %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaVideo, Prompt: "clip", DurationSec: -3}); !errors.Is(err, engine.ErrInvalidJobSpec) {
		t.Fatalf("negative duration want ErrInvalidJobSpec, got %v", err)
	}

	if _, err := eng.Get("missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Get missing want ErrJobNotFound, got %v", err)
	}
	if err := eng.Cancel(context.Background(), "missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Cancel missing want ErrJobNotFound, got %v", err)
	}
	if _, _, err := eng.Subscribe("missing-id"); !errors.Is(err, engine.ErrJobNotFound) {
		t.Fatalf("Subscribe missing want ErrJobNotFound, got %v", err)
	}

	// 候选账号对应的 Adapter 未注册 -> 所有候选失败 -> PhaseFailed + 结构化错误码
	job, err := eng.Submit(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "missing adapter test",
	})
	if err != nil {
		t.Fatalf("Submit failed: %v", err)
	}
	finalJob := waitTerminalJob(t, eng, job.ID)
	if finalJob.Phase != domain.PhaseFailed || finalJob.ErrorCode != "adapter_not_found" {
		t.Fatalf("want PhaseFailed/adapter_not_found, got %s/%s (%s)", finalJob.Phase, finalJob.ErrorCode, finalJob.ErrorText)
	}

	if err := eng.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if _, err := eng.Submit(context.Background(), domain.JobSpec{Kind: domain.MediaImage, Prompt: "after close"}); !errors.Is(err, engine.ErrEngineClosed) {
		t.Fatalf("Submit after Shutdown want ErrEngineClosed, got %v", err)
	}
}
