package dreamina

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
	"github.com/HuangYuChuh/difflo/internal/domain"
	"github.com/HuangYuChuh/difflo/internal/engine"
	"github.com/HuangYuChuh/difflo/internal/ledger"
)

type recordedCall struct {
	Binary string
	Args   []string
	Env    []string
}

type fakeRunner struct {
	mu    sync.Mutex
	calls []recordedCall
	fn    func(ctx context.Context, binary string, args []string, env []string) (ExecResult, error)
}

func (f *fakeRunner) Run(ctx context.Context, binary string, args []string, env []string) (ExecResult, error) {
	f.mu.Lock()
	f.calls = append(f.calls, recordedCall{
		Binary: binary,
		Args:   slices.Clone(args),
		Env:    slices.Clone(env),
	})
	f.mu.Unlock()
	return f.fn(ctx, binary, args, env)
}

func (f *fakeRunner) allCalls() []recordedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func readFixture(t *testing.T, name string) []byte {
	t.Helper()
	path := filepath.Join("..", "..", "..", "docs", "fixtures", "dreamina", name)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read dreamina fixture %s: %v", path, err)
	}
	return raw
}

func envLookup(env []string, key string) (string, bool) {
	for _, item := range env {
		k, v, ok := strings.Cut(item, "=")
		if ok && strings.EqualFold(k, key) {
			return v, true
		}
	}
	return "", false
}

func TestQuotaDecodesStdoutIgnoringStderrNoiseAndChecksIsolation(t *testing.T) {
	creditFixture := readFixture(t, "user_credit.json")
	runner := &fakeRunner{
		fn: func(_ context.Context, _ string, args []string, _ []string) (ExecResult, error) {
			if len(args) != 1 || args[0] != "user_credit" {
				t.Fatalf("unexpected args: %v", args)
			}
			return ExecResult{
				Stdout: creditFixture,
				Stderr: []byte("检测到本地文件版本文件缺失，建议升级 dreamina CLI\n"),
			}, nil
		},
	}

	homeDir := filepath.Join(t.TempDir(), "acc-main")
	adp := New(Config{
		Binary: "dreamina",
		Runner: runner,
		Accounts: map[string]AccountConfig{
			"acc-main": {
				HomeDir:        homeDir,
				ExpectedUserID: 1000000000000001,
			},
		},
	})

	snap, err := adp.Quota(context.Background(), "acc-main")
	if err != nil {
		t.Fatalf("Quota failed: %v", err)
	}
	if snap.AccountID != "acc-main" || len(snap.Buckets) != 1 {
		t.Fatalf("unexpected quota snapshot: %+v", snap)
	}
	if snap.Buckets[0].Remaining != 7125 || !snap.Buckets[0].KnownExact {
		t.Fatalf("expected exact remaining 7125, got %+v", snap.Buckets[0])
	}

	calls := runner.allCalls()
	if len(calls) != 1 {
		t.Fatalf("expected 1 CLI call, got %d", len(calls))
	}
	if gotHome, ok := envLookup(calls[0].Env, "HOME"); !ok || gotHome != filepath.Clean(homeDir) {
		t.Fatalf("expected isolated HOME=%q, got %q (ok=%v)", homeDir, gotHome, ok)
	}
	if gotProf, ok := envLookup(calls[0].Env, "USERPROFILE"); !ok || gotProf != filepath.Clean(homeDir) {
		t.Fatalf("expected isolated USERPROFILE=%q, got %q (ok=%v)", homeDir, gotProf, ok)
	}
}

func TestPrepareValidatesParametersAndUserIDIsolation(t *testing.T) {
	creditFixture := readFixture(t, "user_credit.json")
	runner := &fakeRunner{
		fn: func(_ context.Context, _ string, args []string, _ []string) (ExecResult, error) {
			return ExecResult{Stdout: creditFixture}, nil
		},
	}

	adp := New(Config{
		Runner: runner,
		Accounts: map[string]AccountConfig{
			"acc-valid":    {HomeDir: t.TempDir(), ExpectedUserID: 1000000000000001},
			"acc-mismatch": {HomeDir: t.TempDir(), ExpectedUserID: 9999999999999999},
		},
	})

	// 1. Unsupported resolution for 5.0 (only 2k|4k allowed).
	_, err := adp.Prepare(context.Background(), "acc-valid", domain.JobSpec{
		Kind:       domain.MediaImage,
		Model:      "5.0",
		Prompt:     "sunset mountain",
		Resolution: "1k",
	})
	if !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected ErrInvalidParameter for 5.0 + 1k, got %v", err)
	}

	// 2. Unsupported aspect ratio.
	_, err = adp.Prepare(context.Background(), "acc-valid", domain.JobSpec{
		Kind:        domain.MediaImage,
		Model:       "5.0Pro",
		Prompt:      "sunset mountain",
		Resolution:  "1.5k",
		AspectRatio: "5:4",
	})
	if !errors.Is(err, ErrInvalidParameter) {
		t.Fatalf("expected ErrInvalidParameter for ratio 5:4, got %v", err)
	}

	// 3. ExpectedUserID mismatch must fail loudly before any charge.
	_, err = adp.Prepare(context.Background(), "acc-mismatch", domain.JobSpec{
		Kind:        domain.MediaImage,
		Model:       "5.0Pro",
		Prompt:      "sunset mountain",
		Resolution:  "1.5k",
		AspectRatio: "16:9",
	})
	if !errors.Is(err, ErrUserIDMismatch) {
		t.Fatalf("expected ErrUserIDMismatch, got %v", err)
	}

	// 4. Valid 5.0Pro + 1.5k + 16:9 produces --poll 0 args.
	prepared, err := adp.Prepare(context.Background(), "acc-valid", domain.JobSpec{
		IdempotencyKey: "idem-dreamina-1",
		Kind:           domain.MediaImage,
		Model:          "5.0Pro",
		Prompt:         "minimalist ceramic vase",
		Resolution:     "1.5k",
		AspectRatio:    "16:9",
	})
	if err != nil {
		t.Fatalf("Prepare valid spec failed: %v", err)
	}
	args, ok := prepared.Params["args"].([]string)
	if !ok {
		t.Fatalf("missing args in prepared payload: %+v", prepared.Params)
	}
	wantArgs := []string{
		"text2image", "--prompt", "minimalist ceramic vase",
		"--model_version", "5.0Pro", "--resolution_type", "1.5k",
		"--poll", "0", "--ratio", "16:9",
	}
	if !slices.Equal(args, wantArgs) {
		t.Fatalf("args mismatch:\ngot:  %v\nwant: %v", args, wantArgs)
	}
}

func TestSubmitPollReconcileFixturesAndSecretRedaction(t *testing.T) {
	creditFixture := readFixture(t, "user_credit.json")
	queryFixture := readFixture(t, "query_result.json")
	listFixture := readFixture(t, "list_task.json")

	runner := &fakeRunner{
		fn: func(_ context.Context, _ string, args []string, _ []string) (ExecResult, error) {
			switch args[0] {
			case "user_credit":
				return ExecResult{Stdout: creditFixture}, nil
			case "text2image":
				return ExecResult{Stdout: []byte(`{"submit_id":"00000000-0000-4000-8000-000000000001"}`)}, nil
			case "query_result":
				return ExecResult{Stdout: queryFixture}, nil
			case "list_task":
				return ExecResult{Stdout: listFixture}, nil
			default:
				return ExecResult{
					Stderr: []byte(`auth failed Authorization: Bearer secret_dreamina_tok_999`),
				}, errors.New("exit status 1")
			}
		},
	}

	adp := New(Config{
		Runner: runner,
		Accounts: map[string]AccountConfig{
			"acc-1": {HomeDir: t.TempDir(), ExpectedUserID: 1000000000000001},
		},
	})

	prepared, err := adp.Prepare(context.Background(), "acc-1", domain.JobSpec{
		IdempotencyKey: "idem-fixture-1",
		Kind:           domain.MediaImage,
		Model:          "5.0",
		Prompt:         "cyberpunk garden",
		Resolution:     "2k",
	})
	if err != nil {
		t.Fatalf("Prepare: %v", err)
	}

	receipt, err := adp.Submit(context.Background(), prepared)
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}
	if receipt.Provider != ProviderName || receipt.AccountID != "acc-1" || receipt.UpstreamJobID != "00000000-0000-4000-8000-000000000001" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	status, err := adp.Poll(context.Background(), receipt)
	if err != nil {
		t.Fatalf("Poll: %v", err)
	}
	if status.Phase != domain.PhaseSucceeded || status.CreditCost != 6 || len(status.MediaURLs) != 1 {
		t.Fatalf("unexpected poll status: %+v", status)
	}

	// Reconcile when submit_id was NOT cached (simulating Submit timeout before receipt returned).
	reconciled, err := adp.Reconcile(context.Background(), "acc-1", "uncached-timeout-key")
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if reconciled.Phase != domain.PhaseSucceeded || reconciled.CreditCost != 6 || len(reconciled.MediaURLs) != 1 {
		t.Fatalf("unexpected reconciled status: %+v", reconciled)
	}

	// Verify stderr secrets are redacted on CLI failure.
	_, err = adp.runJSONCommand(context.Background(), AccountConfig{}, []string{"unknown_cmd"})
	if err == nil {
		t.Fatalf("expected error from unknown_cmd")
	}
	if strings.Contains(err.Error(), "secret_dreamina_tok_999") {
		t.Fatalf("secret leaked in error: %v", err)
	}
}

func TestDreaminaAdapterIntegratedWithEngineAndLedger(t *testing.T) {
	creditFixture := readFixture(t, "user_credit.json")
	queryFixture := readFixture(t, "query_result.json")

	runner := &fakeRunner{
		fn: func(_ context.Context, _ string, args []string, _ []string) (ExecResult, error) {
			switch args[0] {
			case "user_credit":
				return ExecResult{Stdout: creditFixture}, nil
			case "text2image":
				return ExecResult{Stdout: []byte(`{"submit_id":"00000000-0000-4000-8000-000000000001"}`)}, nil
			case "query_result":
				return ExecResult{Stdout: queryFixture}, nil
			default:
				return ExecResult{}, errors.New("unexpected command: " + args[0])
			}
		},
	}

	adp := New(Config{
		Runner: runner,
		Accounts: map[string]AccountConfig{
			"dreamina-pro-1": {HomeDir: t.TempDir(), ExpectedUserID: 1000000000000001},
		},
	})

	ctx := context.Background()
	quotaSnap, err := adp.Quota(ctx, "dreamina-pro-1")
	if err != nil {
		t.Fatalf("Quota: %v", err)
	}

	memLedger := ledger.NewMemoryLedger()
	if err := memLedger.UpsertAccount(ctx, domain.AccountState{
		ID:             "dreamina-pro-1",
		Provider:       adp.Name(),
		Alias:          "即梦主号",
		Channel:        adp.Channel(),
		Enabled:        true,
		Priority:       1,
		MaxConcurrency: 2,
		Capabilities:   adp.Capabilities(),
		Buckets:        quotaSnap.Buckets,
		Health:         domain.HealthSnapshot{SuccessRate: 1.0, EWMALatency: 3 * time.Second},
	}); err != nil {
		t.Fatalf("UpsertAccount: %v", err)
	}

	eng := engine.New(memLedger, map[string]adapter.ProviderAdapter{adp.Name(): adp}, engine.Config{
		PollInterval:         5 * time.Millisecond,
		DefaultEstimatedCost: 4.0,
	})
	defer func() { _ = eng.Close(context.Background()) }()

	job, err := eng.Submit(ctx, domain.JobSpec{
		IdempotencyKey: "dreamina-e2e-1",
		Kind:           domain.MediaImage,
		Model:          "5.0",
		Prompt:         "autumn lake reflection",
		Resolution:     "2k",
		AspectRatio:    "1:1",
	})
	if err != nil {
		t.Fatalf("engine.Submit: %v", err)
	}

	events, unsub, err := eng.Subscribe(job.ID)
	if err != nil {
		t.Fatalf("engine.Subscribe: %v", err)
	}
	defer unsub()
	for range events {
	}

	finalJob, err := eng.Get(job.ID)
	if err != nil {
		t.Fatalf("engine.Get: %v", err)
	}
	if finalJob.Phase != domain.PhaseSucceeded || finalJob.CreditCost != 6 || len(finalJob.MediaURLs) != 1 {
		t.Fatalf("unexpected final job: %+v", finalJob)
	}

	snaps, err := memLedger.Snapshot(ctx)
	if err != nil {
		t.Fatalf("ledger.Snapshot: %v", err)
	}
	// 7125 (from user_credit.json) - 6 (actual credit_count from query_result.json) = 7119.
	if len(snaps) != 1 || snaps[0].ActiveSlots != 0 || snaps[0].Buckets[0].Remaining != 7119 {
		t.Fatalf("expected active=0 remaining=7119, got %+v", snaps)
	}
}
