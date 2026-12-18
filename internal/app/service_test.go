package app

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/gateway"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type memPipeAddr string

func TestKlingReconcileNeverSuggestsResubmission(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"submit_uncertain", "reconcile_timeout", "reconcile_error"} {
		job := engine.Job{Provider: "kling", Phase: domain.PhaseFailed, ErrorCode: code}
		event := engine.Event{Provider: job.Provider, Phase: job.Phase, ErrorCode: job.ErrorCode}
		rest := jobToRecord(job)
		stream := eventToJobEvent(1, job.Spec, event)
		if rest.Error == nil || rest.Error.Retryable || stream.Error == nil || stream.Error.Retryable {
			t.Fatal("已提交或提交结果未知时不得提示重发", code)
		}
	}
}

func TestRecoveryReasonVisibleWithoutInvitingResubmission(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"authorization_pending", "identity_pending", "query_pending", "media_pending", "receipt_pending", "settlement_pending"} {
		job := engine.Job{Provider: "kling", Phase: domain.PhaseReconciling, ErrorCode: code}
		event := engine.Event{Provider: job.Provider, Phase: job.Phase, ErrorCode: code}
		rest := jobToRecord(job)
		stream := eventToJobEvent(1, job.Spec, event)
		for _, issue := range []*gateway.JobError{rest.Error, stream.Error} {
			if issue == nil || issue.Code != code || issue.Retryable {
				t.Fatal("等待原任务恢复时应说明原因并禁止重发", code)
			}
		}
	}
}

func (a memPipeAddr) Network() string { return "pipe" }
func (a memPipeAddr) String() string  { return string(a) }

type memPipeListener struct {
	addr   memPipeAddr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemPipeListener(addr string) *memPipeListener {
	return &memPipeListener{
		addr:   memPipeAddr(addr),
		conns:  make(chan net.Conn, 16),
		closed: make(chan struct{}),
	}
}

func (l *memPipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.closed:
		return nil, net.ErrClosed
	}
}

func (l *memPipeListener) Close() error {
	l.once.Do(func() {
		close(l.closed)
	})
	return nil
}

func (l *memPipeListener) Addr() net.Addr { return l.addr }

func (l *memPipeListener) DialContext(ctx context.Context, _, _ string) (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}
	clientConn, serverConn := net.Pipe()
	select {
	case l.conns <- serverConn:
		return clientConn, nil
	case <-l.closed:
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, net.ErrClosed
	case <-ctx.Done():
		_ = clientConn.Close()
		_ = serverConn.Close()
		return nil, ctx.Err()
	}
}

func TestEngineJobServiceErrorsRedactionAndNoGoroutineLeak(t *testing.T) {
	var nilSvc *EngineJobService
	if _, err := nilSvc.SubmitJob(context.Background(), domain.JobSpec{}); !errors.Is(err, gateway.ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable, got %v", err)
	}
	if _, err := nilSvc.GetJob(context.Background(), "x"); !errors.Is(err, gateway.ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable, got %v", err)
	}
	if _, err := nilSvc.CancelJob(context.Background(), "x"); !errors.Is(err, gateway.ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable, got %v", err)
	}
	if _, _, err := nilSvc.SubscribeJob(context.Background(), "x"); !errors.Is(err, gateway.ErrServiceUnavailable) {
		t.Fatalf("expected ErrServiceUnavailable, got %v", err)
	}

	ctx := context.Background()
	mem := ledger.NewMemoryLedger()
	if err := mem.UpsertAccount(ctx, testAccount("acc-sub", "mockprov", 1, 10.0)); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	enteredPoll := make(chan struct{})
	var enteredOnce sync.Once
	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			enteredOnce.Do(func() { close(enteredPoll) })
			<-pollCtx.Done()
			return adapter.UpstreamStatus{}, pollCtx.Err()
		},
	}

	eng := engine.New(mem, map[string]adapter.ProviderAdapter{"mockprov": fake}, engine.Config{
		PollInterval: 5 * time.Millisecond,
	})
	defer func() { _ = eng.Close(ctx) }()

	svc := NewEngineJobService(eng)

	if _, err := svc.SubmitJob(ctx, domain.JobSpec{Kind: domain.MediaImage}); !errors.Is(err, gateway.ErrInvalidRequest) {
		t.Fatalf("expected ErrInvalidRequest, got %v", err)
	}
	if _, err := svc.GetJob(ctx, "missing"); !errors.Is(err, gateway.ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound, got %v", err)
	}
	if _, err := svc.CancelJob(ctx, "missing"); !errors.Is(err, gateway.ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound on cancel, got %v", err)
	}
	if _, _, err := svc.SubscribeJob(ctx, "missing"); !errors.Is(err, gateway.ErrJobNotFound) {
		t.Fatalf("expected ErrJobNotFound on subscribe, got %v", err)
	}

	rec, err := svc.SubmitJob(ctx, domain.JobSpec{
		Kind:   domain.MediaImage,
		Model:  "flux-pro",
		Prompt: "subscription cleanup check",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	<-enteredPoll

	baseGoroutines := runtime.NumGoroutine()

	for i := 0; i < 20; i++ {
		ch, unsub, err := svc.SubscribeJob(ctx, rec.JobID)
		if err != nil {
			t.Fatalf("SubscribeJob(%d): %v", i, err)
		}
		unsub()
		unsub()
		for range ch {
		}
	}

	for i := 0; i < 20; i++ {
		subCtx, subCancel := context.WithCancel(ctx)
		ch, _, err := svc.SubscribeJob(subCtx, rec.JobID)
		if err != nil {
			subCancel()
			t.Fatalf("SubscribeJob ctx(%d): %v", i, err)
		}
		subCancel()
		for range ch {
		}
	}

	if _, err := svc.CancelJob(ctx, rec.JobID); err != nil {
		t.Fatalf("CancelJob: %v", err)
	}

	runtime.GC()
	if leaked := runtime.NumGoroutine() - baseGoroutines; leaked > 4 {
		t.Fatalf("unexpected goroutine growth after 40 subscribe/cancel cycles: base=%d now=%d", baseGoroutines, runtime.NumGoroutine())
	}

	redactedErr := buildJobError(domain.PhaseFailed, "", "auth_error", `upstream rejected Bearer secretToken999 and api_key=rawKey123`)
	if redactedErr == nil || strings.Contains(redactedErr.Message, "secretToken999") || strings.Contains(redactedErr.Message, "rawKey123") {
		t.Fatalf("expected credentials to be redacted in JobError, got %+v", redactedErr)
	}

	mappedSecretErr := mapEngineError(errors.New(`dial failed: Bearer secretTokenABC123 and api_key=rawSecret456`))
	if mappedSecretErr == nil || strings.Contains(mappedSecretErr.Error(), "secretTokenABC123") || strings.Contains(mappedSecretErr.Error(), "rawSecret456") {
		t.Fatalf("expected mapEngineError to redact credentials, got %v", mappedSecretErr)
	}

	mixedAssets := buildMediaAssets(domain.JobSpec{
		Kind:        domain.MediaVideo,
		DurationSec: 8,
		Resolution:  "1280x720",
	}, []string{"https://cdn.difflo.test/clip.mp4", "https://cdn.difflo.test/poster.png"})
	if len(mixedAssets) != 2 || mixedAssets[0].DurationSec != 8 || mixedAssets[1].DurationSec != 0 {
		t.Fatalf("expected DurationSec only on video asset, got %+v", mixedAssets)
	}
}

type orderRecordingLedger struct {
	*ledger.SQLiteLedger
	onClose func()
}

func (l *orderRecordingLedger) Close() error {
	if l.onClose != nil {
		l.onClose()
	}
	return l.SQLiteLedger.Close()
}

func TestRuntimeBuildSQLiteDoctorAndShutdownOrderWithActiveSSE(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "difflo-app.db")

	sqlLedger, err := ledger.NewSQLiteLedger(dbPath)
	if err != nil {
		t.Fatalf("NewSQLiteLedger: %v", err)
	}
	if err := sqlLedger.UpsertAccount(ctx, testAccount("acc-order", "mockprov", 1, 20.0)); err != nil {
		t.Fatalf("upsert: %v", err)
	}

	var (
		orderMu sync.Mutex
		order   []string
		record  = func(step string) {
			orderMu.Lock()
			order = append(order, step)
			orderMu.Unlock()
		}
	)

	enteredPoll := make(chan struct{})
	var enteredOnce sync.Once
	fake := &controllableAdapter{
		name: "mockprov",
		pollFn: func(pollCtx context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
			enteredOnce.Do(func() { close(enteredPoll) })
			<-pollCtx.Done()
			record("engine")
			return adapter.UpstreamStatus{}, pollCtx.Err()
		},
	}

	wrappedLedger := &orderRecordingLedger{
		SQLiteLedger: sqlLedger,
		onClose: func() {
			record("ledger")
		},
	}

	rt, err := Build(Config{
		Version:  "0.1.0-test",
		DBPath:   dbPath,
		Ledger:   wrappedLedger,
		Adapters: map[string]adapter.ProviderAdapter{"mockprov": fake},
		EngineConfig: engine.Config{
			PollInterval:         5 * time.Millisecond,
			DefaultEstimatedCost: 3.0,
		},
	})
	if err != nil {
		t.Fatalf("Build runtime: %v", err)
	}
	rt.HTTPServer.RegisterOnShutdown(func() {
		record("http")
	})

	doc, err := rt.Doctor(ctx)
	if err != nil {
		t.Fatalf("Doctor: %v", err)
	}
	if !doc.Ready || doc.Status != "ok" || doc.Version != "0.1.0-test" || doc.AdapterCount != 1 || len(doc.Adapters) != 1 || doc.Adapters[0] != "mockprov" || doc.AccountCount != 1 {
		t.Fatalf("unexpected doctor report: %+v", doc)
	}

	pipeLn := newMemPipeListener("127.0.0.1:3426")
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- rt.Serve(pipeLn)
	}()

	transport := &http.Transport{DialContext: pipeLn.DialContext}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport}

	created, err := rt.JobService.SubmitJob(ctx, domain.JobSpec{
		Kind:   domain.MediaImage,
		Model:  "flux-pro",
		Prompt: "shutdown ordering with open SSE check",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}
	<-enteredPoll

	sseResp, err := client.Get("http://difflo.local/v1/media/jobs/" + created.JobID + "/events")
	if err != nil {
		t.Fatalf("open SSE stream: %v", err)
	}
	sseDrainDone := make(chan struct{})
	go func() {
		defer close(sseDrainDone)
		_, _ = io.Copy(io.Discard, sseResp.Body)
		_ = sseResp.Body.Close()
	}()

	closeCtx, closeCancel := context.WithTimeout(ctx, 2*time.Second)
	defer closeCancel()
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("rt.Close with open SSE stream failed: %v", err)
	}
	<-sseDrainDone
	if err := rt.Close(closeCtx); err != nil {
		t.Fatalf("idempotent second rt.Close: %v", err)
	}
	if serveErr := <-serveErrCh; serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
		t.Fatalf("unexpected Serve error: %v", serveErr)
	}

	orderMu.Lock()
	gotOrder := slices.Clone(order)
	orderMu.Unlock()
	wantOrder := []string{"http", "engine", "ledger"}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("expected shutdown order %v, got %v", wantOrder, gotOrder)
	}

	reopened, err := Build(Config{DBPath: dbPath})
	if err != nil {
		t.Fatalf("reopen SQLite runtime via DBPath: %v", err)
	}
	defer func() { _ = reopened.Close(ctx) }()

	if reopened.LedgerBackend != LedgerBackendSQLite {
		t.Fatalf("expected sqlite backend, got %q", reopened.LedgerBackend)
	}
	snaps, err := reopened.Ledger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("reopened snapshot: %v", err)
	}
	if len(snaps) != 1 || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 20.0 {
		t.Fatalf("expected engine shutdown before ledger close to release SQLite slot cleanly, got %+v", snaps)
	}
}
