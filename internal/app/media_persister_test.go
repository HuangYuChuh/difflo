package app

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"image"
	"image/color"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
	"github.com/HuangYuChuh/difflo/internal/staging"
)

func makeTestPNG(t *testing.T) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, 8, 8))
	img.Set(1, 1, color.RGBA{R: 30, G: 180, B: 220, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode png: %v", err)
	}
	return buf.Bytes()
}

type staticMediaAdapter struct {
	name      string
	mediaURLs []string
	cost      float64
}

func (a *staticMediaAdapter) Name() string                { return a.name }
func (a *staticMediaAdapter) Channel() domain.ChannelKind { return domain.ChannelOfficialAPI }
func (a *staticMediaAdapter) Capabilities() domain.CapabilitySet {
	return domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}}
}
func (a *staticMediaAdapter) Prepare(_ context.Context, accountID string, spec domain.JobSpec) (adapter.PreparedPayload, error) {
	return adapter.PreparedPayload{Provider: a.name, AccountID: accountID, Params: map[string]any{"prompt": spec.Prompt}}, nil
}
func (a *staticMediaAdapter) Submit(_ context.Context, prepared adapter.PreparedPayload) (adapter.UpstreamReceipt, error) {
	return adapter.UpstreamReceipt{Provider: a.name, AccountID: prepared.AccountID, UpstreamJobID: "up_1"}, nil
}
func (a *staticMediaAdapter) Poll(_ context.Context, _ adapter.UpstreamReceipt) (adapter.UpstreamStatus, error) {
	return adapter.UpstreamStatus{
		Phase:      domain.PhaseSucceeded,
		Progress:   100,
		MediaURLs:  a.mediaURLs,
		CreditCost: a.cost,
	}, nil
}
func (a *staticMediaAdapter) Reconcile(_ context.Context, _ string, _ string) (adapter.UpstreamStatus, error) {
	return adapter.UpstreamStatus{Phase: domain.PhaseSucceeded, Progress: 100, MediaURLs: a.mediaURLs, CreditCost: a.cost}, nil
}
func (a *staticMediaAdapter) Quota(_ context.Context, _ string) (adapter.QuotaSnapshot, error) {
	return adapter.QuotaSnapshot{}, adapter.ErrQuotaUnsupported
}

func newOfflineOrLocalHTTPServer(t *testing.T, addr string, h http.Handler) (*httptest.Server, *memPipeListener) {
	t.Helper()
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
		srv := &httptest.Server{Listener: ln, Config: &http.Server{Handler: h}}
		srv.Start()
		t.Cleanup(srv.Close)
		return srv, nil
	}
	pl := newMemPipeListener(addr)
	srv := &httptest.Server{Listener: pl, Config: &http.Server{Handler: h}}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, pl
}

func TestPersistOutputsEndToEndSurvivesUpstreamShutdown(t *testing.T) {
	pngBytes := makeTestPNG(t)
	upstream, upPipe := newOfflineOrLocalHTTPServer(t, "127.0.0.1:46001", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(pngBytes)
	}))

	var ln net.Listener
	var rtPipe *memPipeListener
	if tcpLn, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
		ln = tcpLn
	} else {
		rtPipe = newMemPipeListener("127.0.0.1:46002")
		ln = rtPipe
	}

	dialer := &net.Dialer{Timeout: 5 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if upPipe != nil && addr == "127.0.0.1:46001" {
				return upPipe.DialContext(ctx, network, addr)
			}
			if rtPipe != nil && addr == "127.0.0.1:46002" {
				return rtPipe.DialContext(ctx, network, addr)
			}
			return dialer.DialContext(ctx, network, addr)
		},
	}
	defer transport.CloseIdleConnections()
	httpClient := &http.Client{Transport: transport, Timeout: 5 * time.Second}

	memLedger := ledger.NewMemoryLedger()
	if err := memLedger.UpsertAccount(context.Background(), domain.AccountState{
		ID:             "acc-1",
		Provider:       "stub",
		Enabled:        true,
		MaxConcurrency: 2,
		Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	engCfg := engine.DefaultConfig()
	engCfg.PollInterval = 10 * time.Millisecond

	rt, err := Build(Config{
		Addr:            "127.0.0.1:0",
		Ledger:          memLedger,
		AssetStore:      staging.NewMemoryAssetStore(),
		PersistOutputs:  true,
		MediaHTTPClient: httpClient,
		Adapters: map[string]adapter.ProviderAdapter{
			"stub": &staticMediaAdapter{name: "stub", mediaURLs: []string{upstream.URL + "/temp-signed.png?x-expires=1"}, cost: 6},
		},
		EngineConfig: engCfg,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	go func() { _ = rt.Serve(ln) }()

	// Wait briefly for Serve to bind rt.Addr.
	time.Sleep(20 * time.Millisecond)

	rec, err := rt.JobService.SubmitJob(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "ceramic teacup",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	var stableURL string
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, err := rt.JobService.GetJob(context.Background(), rec.JobID)
		if err != nil {
			t.Fatalf("GetJob: %v", err)
		}
		if got.Phase == domain.PhaseSucceeded {
			if len(got.MediaURLs) != 1 {
				t.Fatalf("expected 1 media url, got %v", got.MediaURLs)
			}
			stableURL = got.MediaURLs[0]
			break
		}
		if got.Phase == domain.PhaseFailed {
			t.Fatalf("job failed unexpectedly: %+v", got.Error)
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(stableURL, "/v1/media/assets/ast_") {
		t.Fatalf("expected persisted local asset URL, got %q", stableURL)
	}
	stored, err := rt.Engine.Get(rec.JobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(stored.MediaURLs) != 1 || !strings.HasPrefix(stored.MediaURLs[0], assetURLPathPrefix) ||
		stableURL != rt.effectivePublicBaseURL()+stored.MediaURLs[0] {
		t.Fatalf("任务应保存素材路径，查询应返回当前网址，实际得到 %v 和 %q", stored.MediaURLs, stableURL)
	}

	// Shut down upstream server to prove Difflo's persisted URL stays downloadable independently.
	upstream.Close()

	resp, err := httpClient.Get(stableURL)
	if err != nil {
		t.Fatalf("GET persisted asset URL %q: %v", stableURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("persisted URL status = %d, want 200", resp.StatusCode)
	}
	gotBytes, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read persisted bytes: %v", err)
	}
	if !bytes.Equal(gotBytes, pngBytes) {
		t.Fatalf("persisted PNG bytes mismatch: got %d want %d", len(gotBytes), len(pngBytes))
	}
}

func TestStagingPersisterDataURIAndPublicBaseURL(t *testing.T) {
	pngBytes := makeTestPNG(t)
	dataURI := "data:image/png;base64," + base64.StdEncoding.EncodeToString(pngBytes)

	store := staging.NewMemoryAssetStore()
	persister := NewStagingPersister(store, func() string { return "https://media.difflo.example/" }, nil)

	urls, err := persister(context.Background(), domain.MediaImage, []string{dataURI})
	if err != nil {
		t.Fatalf("persister data URI: %v", err)
	}
	if len(urls) != 1 || !strings.HasPrefix(urls[0], "https://media.difflo.example/v1/media/assets/ast_") {
		t.Fatalf("unexpected persisted URL: %v", urls)
	}

	// Idempotent passthrough for already-staged asset URLs.
	again, err := persister(context.Background(), domain.MediaImage, urls)
	if err != nil || len(again) != 1 || again[0] != urls[0] {
		t.Fatalf("expected idempotent passthrough, got %v (err=%v)", again, err)
	}
}

func TestPersistFailureFailsLoudlyAndCommitsLedger(t *testing.T) {
	badUpstream, badPipe := newOfflineOrLocalHTTPServer(t, "127.0.0.1:46003", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	var httpClient *http.Client
	if badPipe != nil {
		tr := &http.Transport{DialContext: badPipe.DialContext}
		defer tr.CloseIdleConnections()
		httpClient = &http.Client{Transport: tr, Timeout: 5 * time.Second}
	}

	memLedger := ledger.NewMemoryLedger()
	if err := memLedger.UpsertAccount(context.Background(), domain.AccountState{
		ID:             "acc-1",
		Provider:       "stub",
		Enabled:        true,
		MaxConcurrency: 2,
		Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	engCfg := engine.DefaultConfig()
	engCfg.PollInterval = 10 * time.Millisecond

	rt, err := Build(Config{
		Addr:            "127.0.0.1:0",
		Ledger:          memLedger,
		AssetStore:      staging.NewMemoryAssetStore(),
		PersistOutputs:  true,
		MediaHTTPClient: httpClient,
		Adapters: map[string]adapter.ProviderAdapter{
			"stub": &staticMediaAdapter{name: "stub", mediaURLs: []string{badUpstream.URL + "/broken.png"}, cost: 10},
		},
		EngineConfig: engCfg,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	rec, err := rt.JobService.SubmitJob(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "broken download",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, err := rt.JobService.GetJob(context.Background(), rec.JobID)
		if err != nil {
			t.Fatalf("GetJob: %v", err)
		}
		if got.Phase == domain.PhaseFailed {
			if got.Error == nil || got.Error.Code != "media_persist_failed" {
				t.Fatalf("expected media_persist_failed, got %+v", got.Error)
			}
			snap, err := memLedger.Snapshot(context.Background())
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			if snap[0].Buckets[0].Remaining != 90 || snap[0].ActiveSlots != 0 {
				t.Fatalf("expected ledger committed (remaining=90, slots=0), got %+v", snap[0])
			}
			return
		}
		if got.Phase == domain.PhaseSucceeded {
			t.Fatalf("expected failure when media download fails")
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for job failure")
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestStagingPersisterTransientRetrySucceedsOnThirdAttempt(t *testing.T) {
	pngBytes := makeTestPNG(t)
	var attempts atomic.Int32

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempt := attempts.Add(1)
			switch attempt {
			case 1:
				return &http.Response{StatusCode: http.StatusBadGateway, Body: io.NopCloser(strings.NewReader("bad gateway")), Header: make(http.Header)}, nil
			case 2:
				return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader("not found")), Header: make(http.Header)}, nil
			default:
				hdr := make(http.Header)
				hdr.Set("Content-Type", "image/png")
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(bytes.NewReader(pngBytes)), Header: hdr}, nil
			}
		}),
	}

	base := "http://" + "127.0.0.1:3426"
	store := staging.NewMemoryAssetStore()
	persister := NewStagingPersisterWithOptions(store, func() string { return base }, client, MediaPersistOptions{
		MaxAttempts: 3,
		Backoff:     func(int) time.Duration { return time.Millisecond },
	})

	urls, err := persister(context.Background(), domain.MediaImage, []string{"https://" + "media.difflo.example/out/image.png"})
	if err != nil {
		t.Fatalf("expected retry to succeed on 3rd attempt, got err=%v", err)
	}
	if attempts.Load() != 3 {
		t.Fatalf("expected 3 attempts, got %d", attempts.Load())
	}
	if len(urls) != 1 || !strings.HasPrefix(urls[0], base+"/v1/media/assets/ast_") {
		t.Fatalf("unexpected persisted URL: %v", urls)
	}
	id := strings.TrimPrefix(urls[0], base+"/v1/media/assets/")
	loaded, err := store.Load(context.Background(), id)
	if err != nil {
		t.Fatalf("store.Load: %v", err)
	}
	if !bytes.Equal(loaded.Data, pngBytes) {
		t.Fatalf("persisted PNG mismatch")
	}
}

func TestStagingPersisterDeterministicFailuresDoNotRetry(t *testing.T) {
	t.Run("http_403_401_400", func(t *testing.T) {
		for _, code := range []int{http.StatusBadRequest, http.StatusUnauthorized, http.StatusForbidden} {
			var attempts atomic.Int32
			client := &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					attempts.Add(1)
					return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader("denied")), Header: make(http.Header)}, nil
				}),
			}
			persister := NewStagingPersisterWithOptions(staging.NewMemoryAssetStore(), nil, client, MediaPersistOptions{
				MaxAttempts: 3,
				Backoff:     func(int) time.Duration { return time.Millisecond },
			})
			_, err := persister(context.Background(), domain.MediaImage, []string{"https://" + "media.difflo.example/denied.png"})
			if err == nil {
				t.Fatalf("HTTP %d: expected error", code)
			}
			if attempts.Load() != 1 {
				t.Fatalf("HTTP %d: expected 1 attempt (no retry), got %d", code, attempts.Load())
			}
		}
	})

	t.Run("invalid_scheme_and_oversized_and_canceled", func(t *testing.T) {
		var attempts atomic.Int32
		client := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				attempts.Add(1)
				return &http.Response{
					StatusCode:    http.StatusOK,
					ContentLength: staging.MaxVideoBytes + 1,
					Body:          io.NopCloser(strings.NewReader("")),
					Header:        make(http.Header),
				}, nil
			}),
		}
		persister := NewStagingPersisterWithOptions(staging.NewMemoryAssetStore(), nil, client, MediaPersistOptions{
			MaxAttempts: 3,
			Backoff:     func(int) time.Duration { return time.Millisecond },
		})

		if _, err := persister(context.Background(), domain.MediaImage, []string{"ftp://" + "media.difflo.example/a.png"}); err == nil {
			t.Fatal("expected error for unsupported scheme")
		}
		if attempts.Load() != 0 {
			t.Fatalf("expected 0 HTTP attempts for invalid scheme, got %d", attempts.Load())
		}

		if _, err := persister(context.Background(), domain.MediaVideo, []string{"https://" + "media.difflo.example/huge.mp4"}); err == nil || !strings.Contains(err.Error(), "exceeds") {
			t.Fatalf("expected size limit error, got %v", err)
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 1 attempt for oversized asset, got %d", attempts.Load())
		}

		cctx, cancel := context.WithCancel(context.Background())
		cancel()
		if _, err := persister(cctx, domain.MediaImage, []string{"https://" + "media.difflo.example/cancel.png"}); err == nil {
			t.Fatal("expected error for canceled context")
		}
		if attempts.Load() != 1 {
			t.Fatalf("expected 0 extra attempts for canceled context, got %d", attempts.Load())
		}
	})
}

func TestStagingPersisterExhaustedRetriesAndLedgerCommit(t *testing.T) {
	var attempts atomic.Int32
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			n := attempts.Add(1)
			if n == 1 {
				return nil, errors.New("temporary dial error")
			}
			return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: io.NopCloser(strings.NewReader("unavailable")), Header: make(http.Header)}, nil
		}),
	}

	memLedger := ledger.NewMemoryLedger()
	if err := memLedger.UpsertAccount(context.Background(), domain.AccountState{
		ID:             "acc-1",
		Provider:       "stub",
		Enabled:        true,
		MaxConcurrency: 2,
		Capabilities:   domain.CapabilitySet{MediaKinds: []domain.MediaKind{domain.MediaImage}},
		Buckets:        []domain.CreditBucket{{Kind: domain.BucketMonthlySub, Remaining: 100, KnownExact: true}},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	store := staging.NewMemoryAssetStore()
	engCfg := engine.DefaultConfig()
	engCfg.PollInterval = 10 * time.Millisecond
	engCfg.MediaPersister = NewStagingPersisterWithOptions(store, func() string { return "http://" + "127.0.0.1:3426" }, client, MediaPersistOptions{
		MaxAttempts: 3,
		Backoff:     func(int) time.Duration { return time.Millisecond },
	})

	rt, err := Build(Config{
		Addr:           "127.0.0.1:0",
		Ledger:         memLedger,
		AssetStore:     store,
		PersistOutputs: true,
		Adapters: map[string]adapter.ProviderAdapter{
			"stub": &staticMediaAdapter{name: "stub", mediaURLs: []string{"https://" + "media.difflo.example/flaky.png"}, cost: 10},
		},
		EngineConfig: engCfg,
	})
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	rec, err := rt.JobService.SubmitJob(context.Background(), domain.JobSpec{
		Kind:   domain.MediaImage,
		Prompt: "flaky download",
	})
	if err != nil {
		t.Fatalf("SubmitJob: %v", err)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got, err := rt.JobService.GetJob(context.Background(), rec.JobID)
		if err != nil {
			t.Fatalf("GetJob: %v", err)
		}
		if got.Phase == domain.PhaseFailed {
			if got.Error == nil || got.Error.Code != "media_persist_failed" {
				t.Fatalf("expected media_persist_failed, got %+v", got.Error)
			}
			if attempts.Load() != 3 {
				t.Fatalf("expected 3 attempts before exhaustion, got %d", attempts.Load())
			}
			snap, err := memLedger.Snapshot(context.Background())
			if err != nil {
				t.Fatalf("Snapshot: %v", err)
			}
			if snap[0].Buckets[0].Remaining != 90 || snap[0].ActiveSlots != 0 {
				t.Fatalf("expected ledger committed (remaining=90, slots=0), got %+v", snap[0])
			}
			return
		}
		if got.Phase == domain.PhaseSucceeded {
			t.Fatalf("expected failure when retries are exhausted")
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for exhausted retry job failure")
}
