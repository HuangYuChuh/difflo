package e2e

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/app"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/gateway"
)

const sseMaxTokenBytes = 4 * 1024 * 1024

var (
	pngMagicHeader = []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}
	virtualPortSeq atomic.Int32
)

type memAddr string

func (a memAddr) Network() string { return "tcp" }
func (a memAddr) String() string  { return string(a) }

type memListener struct {
	addr   net.Addr
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newMemListener(addr string) *memListener {
	return &memListener{
		addr:   memAddr(addr),
		conns:  make(chan net.Conn),
		closed: make(chan struct{}),
	}
}

func (l *memListener) Accept() (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	default:
	}
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case c := <-l.conns:
		return c, nil
	}
}

func (l *memListener) Close() error {
	l.once.Do(func() { close(l.closed) })
	return nil
}

func (l *memListener) Addr() net.Addr { return l.addr }

func (l *memListener) dial(ctx context.Context) (net.Conn, error) {
	select {
	case <-l.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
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

type testNetwork struct {
	mu        sync.RWMutex
	listeners map[string]*memListener
	client    *http.Client
}

func newTestNetwork(t *testing.T, timeout time.Duration) *testNetwork {
	t.Helper()
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	tn := &testNetwork{
		listeners: make(map[string]*memListener),
	}
	dialer := &net.Dialer{Timeout: 10 * time.Second}
	var transport *http.Transport
	if base, ok := http.DefaultTransport.(*http.Transport); ok {
		transport = base.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.Proxy = func(req *http.Request) (*url.URL, error) {
		host := req.URL.Host
		tn.mu.RLock()
		_, isVirtual := tn.listeners[host]
		tn.mu.RUnlock()
		if isVirtual || strings.HasPrefix(host, "127.0.0.1:") || strings.HasPrefix(host, "localhost:") {
			return nil, nil
		}
		return http.ProxyFromEnvironment(req)
	}
	transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		tn.mu.RLock()
		ln, ok := tn.listeners[addr]
		tn.mu.RUnlock()
		if ok {
			return ln.dial(ctx)
		}
		return dialer.DialContext(ctx, network, addr)
	}
	tn.client = &http.Client{
		Timeout:   timeout,
		Transport: transport,
	}
	t.Cleanup(tn.client.CloseIdleConnections)
	return tn
}

func (tn *testNetwork) listen(t *testing.T) net.Listener {
	t.Helper()
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err == nil {
		t.Cleanup(func() { _ = ln.Close() })
		return ln
	}
	port := 45000 + int(virtualPortSeq.Add(1))
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	ml := newMemListener(addr)
	tn.mu.Lock()
	tn.listeners[addr] = ml
	tn.mu.Unlock()
	t.Cleanup(func() {
		_ = ml.Close()
		tn.mu.Lock()
		delete(tn.listeners, addr)
		tn.mu.Unlock()
	})
	return ml
}

func (tn *testNetwork) newHTTPTestServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	ln := tn.listen(t)
	srv := &httptest.Server{
		Listener: ln,
		Config:   &http.Server{Handler: handler},
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv
}

func registerRuntimeCleanup(t *testing.T, rt *app.Runtime) {
	t.Helper()
	t.Cleanup(func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := rt.Close(closeCtx); err != nil {
			t.Errorf("close runtime: %v", err)
		}
	})
}

func (tn *testNetwork) startRuntimeServer(ctx context.Context, t *testing.T, rt *app.Runtime) string {
	t.Helper()
	ln := tn.listen(t)
	baseURL := "http://" + ln.Addr().String()
	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- rt.Serve(ln)
	}()

	t.Cleanup(func() {
		tn.client.CloseIdleConnections()
		closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := rt.Close(closeCtx); err != nil {
			t.Errorf("close runtime: %v", err)
		}
		if err := <-serveErrCh; err != nil && !errors.Is(err, http.ErrServerClosed) && !errors.Is(err, net.ErrClosed) {
			t.Errorf("runtime serve exited with unexpected error: %v", err)
		}
	})

	waitCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for {
		req, err := http.NewRequestWithContext(waitCtx, http.MethodGet, baseURL+"/healthz", nil)
		if err != nil {
			t.Fatalf("build healthz request: %v", err)
		}
		resp, err := tn.client.Do(req)
		if err == nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return baseURL
			}
		}
		if waitCtx.Err() != nil {
			t.Fatalf("runtime HTTP server at %s did not become ready: %v", baseURL, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func newSSEScanner(r io.Reader) *bufio.Scanner {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), sseMaxTokenBytes)
	return sc
}

func encodeSamplePNG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewNRGBA(image.Rect(0, 0, width, height))
	for y := 0; y < height; y++ {
		for x := 0; x < width; x++ {
			img.SetNRGBA(x, y, color.NRGBA{
				R: uint8((x * 255) / max(width, 1)),
				G: uint8((y * 255) / max(height, 1)),
				B: 180,
				A: 255,
			})
		}
	}
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("encode sample PNG: %v", err)
	}
	return buf.Bytes()
}

func assertValidPNGBytes(t *testing.T, data []byte) image.Config {
	t.Helper()
	if len(data) <= len(pngMagicHeader) {
		t.Fatalf("expected non-empty PNG payload, got %d byte(s)", len(data))
	}
	if !bytes.HasPrefix(data, pngMagicHeader) {
		t.Fatalf("missing PNG magic header in payload prefix %x", data[:min(len(data), 16)])
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("decode PNG config: %v", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		t.Fatalf("invalid PNG dimensions: %dx%d", cfg.Width, cfg.Height)
	}
	return cfg
}

func validateAnyImageBytes(data []byte) (string, int, int, error) {
	if len(data) < 20 {
		return "", 0, 0, fmt.Errorf("image payload too short (%d bytes)", len(data))
	}
	if bytes.HasPrefix(data, []byte("RIFF")) && bytes.Equal(data[8:12], []byte("WEBP")) {
		riffSize := binary.LittleEndian.Uint32(data[4:8])
		if riffSize < 12 || uint64(riffSize)+8 > uint64(len(data)) {
			return "", 0, 0, fmt.Errorf("truncated WEBP payload: riff_size=%d actual=%d", riffSize, len(data))
		}
		chunk := string(data[12:16])
		if chunk == "VP8 " || chunk == "VP8L" || chunk == "VP8X" {
			return "webp", 0, 0, nil
		}
		return "", 0, 0, fmt.Errorf("invalid WEBP chunk header %q", chunk)
	}
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return "", 0, 0, fmt.Errorf("decode image header: %w", err)
	}
	if cfg.Width <= 0 || cfg.Height <= 0 {
		return "", 0, 0, fmt.Errorf("invalid image dimensions %dx%d", cfg.Width, cfg.Height)
	}
	return format, cfg.Width, cfg.Height, nil
}

func findAccountBucket(accounts []domain.AccountState, accountID string, kind domain.BucketKind) (domain.AccountState, domain.CreditBucket, bool) {
	for _, acc := range accounts {
		if acc.ID != accountID {
			continue
		}
		for _, b := range acc.Buckets {
			if b.Kind == kind {
				return acc, b, true
			}
		}
		return acc, domain.CreditBucket{}, false
	}
	return domain.AccountState{}, domain.CreditBucket{}, false
}

func resolveGoBinary(t *testing.T) string {
	t.Helper()
	exeSuffix := ""
	if runtime.GOOS == "windows" {
		exeSuffix = ".exe"
	}
	if goroot := runtime.GOROOT(); goroot != "" {
		candidate := filepath.Join(goroot, "bin", "go"+exeSuffix)
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
	}
	path, err := exec.LookPath("go" + exeSuffix)
	if err != nil {
		t.Fatalf("locate go toolchain binary: %v", err)
	}
	return path
}

func submitRESTImageJob(ctx context.Context, t *testing.T, client *http.Client, baseURL string, payload map[string]any) gateway.JobRecord {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal job request: %v", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/media/jobs", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build POST /v1/media/jobs: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST /v1/media/jobs failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d: %s", resp.StatusCode, string(raw))
	}
	var created gateway.JobRecord
	if err := json.Unmarshal(raw, &created); err != nil || created.JobID == "" {
		t.Fatalf("decode created job record: err=%v body=%s", err, string(raw))
	}
	return created
}

func readJobSSEStream(ctx context.Context, client *http.Client, baseURL, jobID string, connected chan<- struct{}) ([]gateway.JobEvent, error) {
	var once sync.Once
	markConnected := func() {
		once.Do(func() { close(connected) })
	}
	defer markConnected()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/media/jobs/"+jobID+"/events", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("unexpected SSE status %d: %s", resp.StatusCode, string(raw))
	}
	markConnected()

	var events []gateway.JobEvent
	var prevSeq int64
	scanner := newSSEScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, "data: ") {
			continue
		}
		var ev gateway.JobEvent
		if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &ev); err != nil {
			return nil, fmt.Errorf("decode SSE event: %w", err)
		}
		if ev.Sequence <= prevSeq {
			return nil, fmt.Errorf("non-monotonic SSE sequence %d after %d", ev.Sequence, prevSeq)
		}
		prevSeq = ev.Sequence
		events = append(events, ev)
	}
	return events, scanner.Err()
}

func pollJobUntilSucceeded(ctx context.Context, t *testing.T, client *http.Client, baseURL, jobID string, pollEvery time.Duration) gateway.JobRecord {
	t.Helper()
	if pollEvery <= 0 {
		pollEvery = 40 * time.Millisecond
	}
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/v1/media/jobs/"+jobID, nil)
		if err != nil {
			t.Fatalf("build GET job request: %v", err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("GET /v1/media/jobs/%s failed: %v", jobID, err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("expected 200 OK polling job %s, got %d: %s", jobID, resp.StatusCode, string(raw))
		}
		var rec gateway.JobRecord
		if err := json.Unmarshal(raw, &rec); err != nil {
			t.Fatalf("decode polled job: %v", err)
		}
		switch rec.Phase {
		case domain.PhaseSucceeded:
			return rec
		case domain.PhaseFailed, domain.PhaseCanceled:
			t.Fatalf("job %s ended in unexpected terminal phase %s: %+v", jobID, rec.Phase, rec.Error)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("timed out polling job %s: last phase=%s", jobID, rec.Phase)
		case <-time.After(pollEvery):
		}
	}
}

func downloadBytes(ctx context.Context, t *testing.T, client *http.Client, mediaURL string) []byte {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, mediaURL, nil)
	if err != nil {
		t.Fatalf("build media GET request: %v", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("download media %q: %v", mediaURL, err)
	}
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read media response %q: %v", mediaURL, err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("download media %q returned status %d", mediaURL, resp.StatusCode)
	}
	return data
}
