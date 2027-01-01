package flow

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

type funcCaptchaSolver struct {
	validate func() error
	solve    func(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error)
}

func (f *funcCaptchaSolver) ValidateConfigured() error {
	if f.validate != nil {
		return f.validate()
	}
	return nil
}

func (f *funcCaptchaSolver) Solve(ctx context.Context, req CaptchaRequest) (CaptchaSolution, error) {
	return f.solve(ctx, req)
}

func intPtr(v int) *int    { return &v }
func boolPtr(v bool) *bool { return &v }

func TestCaptchaPoolBalancedConcurrentDistribution(t *testing.T) {
	var hitsA, hitsB atomic.Int64
	pool, err := NewCaptchaPool(CaptchaPoolConfig{
		Strategy: CaptchaStrategyBalanced,
		Entries: []CaptchaPoolEntry{
			{ID: "a", Provider: CaptchaProviderYesCaptcha, Weight: 1, Solver: &funcCaptchaSolver{
				solve: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					hitsA.Add(1)
					return CaptchaSolution{Token: "tok-a"}, nil
				},
			}},
			{ID: "b", Provider: CaptchaProviderTwoCaptcha, Weight: 1, Solver: &funcCaptchaSolver{
				solve: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					hitsB.Add(1)
					return CaptchaSolution{Token: "tok-b"}, nil
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("NewCaptchaPool: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := pool.Solve(context.Background(), CaptchaRequest{}); err != nil {
				t.Errorf("Solve failed: %v", err)
			}
		}()
	}
	wg.Wait()

	if hitsA.Load() == 0 || hitsB.Load() == 0 {
		t.Fatalf("expected traffic on both providers, got a=%d b=%d", hitsA.Load(), hitsB.Load())
	}
	if hitsA.Load() != 20 || hitsB.Load() != 20 {
		t.Fatalf("expected balanced 20/20 split, got a=%d b=%d", hitsA.Load(), hitsB.Load())
	}
}

func TestCaptchaPoolFailoverSameSolveAndCooldownClassification(t *testing.T) {
	now := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	const secretKey = "SUPER_SECRET_CAP_KEY_12345"
	const secretTok = "TOK_SENSITIVE_XYZ987"

	// Real httptest server returning 404 for primary yescaptcha and valid token for backup 2captcha.
	srv404 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "route missing key="+secretKey+" token="+secretTok, http.StatusNotFound)
	}))
	defer srv404.Close()

	var backupCalls atomic.Int64
	srvOK := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		backupCalls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(r.URL.Path, "createTask") {
			_, _ = fmt.Fprint(w, `{"errorId":0,"taskId":9001}`)
			return
		}
		_, _ = fmt.Fprint(w, `{"errorId":0,"status":"ready","solution":{"token":"tok-from-backup"}}`)
	}))
	defer srvOK.Close()

	pool, err := NewCaptchaPool(CaptchaPoolConfig{
		Strategy:      CaptchaStrategyFailover,
		Clock:         clock,
		ShortCooldown: 60 * time.Second,
		LongCooldown:  10 * time.Minute,
		Entries: []CaptchaPoolEntry{
			{
				ID:       "primary-yes",
				Name:     "Primary Yes",
				Provider: CaptchaProviderYesCaptcha,
				Priority: intPtr(0),
				Config: CaptchaConfig{
					Provider:        CaptchaProviderYesCaptcha,
					BaseURL:         srv404.URL,
					APIKey:          secretKey,
					PollInterval:    time.Millisecond,
					MaxPollAttempts: 2,
				},
			},
			{
				ID:       "backup-2cap",
				Name:     "Backup 2Captcha",
				Provider: CaptchaProviderTwoCaptcha,
				Priority: intPtr(1),
				Config: CaptchaConfig{
					Provider:        CaptchaProviderTwoCaptcha,
					BaseURL:         srvOK.URL,
					APIKey:          "BACKUP_KEY_999",
					PollInterval:    time.Millisecond,
					MaxPollAttempts: 2,
				},
			},
			{
				ID:       "disabled-cap",
				Name:     "Disabled CapSolver",
				Provider: CaptchaProviderCapSolver,
				Priority: intPtr(2),
				Enabled:  boolPtr(false),
			},
		},
	})
	if err != nil {
		t.Fatalf("NewCaptchaPool: %v", err)
	}

	sol, err := pool.Solve(context.Background(), CaptchaRequest{})
	if err != nil {
		t.Fatalf("expected transparent failover to succeed, got %v", err)
	}
	if sol.Token != "tok-from-backup" || sol.ProviderID != "backup-2cap" {
		t.Fatalf("unexpected solution: %+v", sol)
	}

	status := pool.Status()
	if status.Strategy != CaptchaStrategyFailover {
		t.Fatalf("expected failover strategy, got %q", status.Strategy)
	}
	p0 := status.Providers[0]
	if p0.Status != CaptchaStateCooldown || p0.CooldownRemainingS != 60 {
		t.Fatalf("expected primary short 60s cooldown, got %+v", p0)
	}
	if strings.Contains(p0.CooldownReason, secretKey) || strings.Contains(p0.CooldownReason, secretTok) {
		t.Fatalf("secret leaked in cooldown reason: %q", p0.CooldownReason)
	}
	if status.Providers[2].Status != CaptchaStateDisabled {
		t.Fatalf("expected disabled status, got %+v", status.Providers[2])
	}

	// Advance clock past short cooldown -> auto-recovery.
	now = now.Add(61 * time.Second)
	status = pool.Status()
	if status.Providers[0].Status != CaptchaStateActive || status.Providers[0].CooldownRemainingS != 0 {
		t.Fatalf("expected primary auto-recovered to active, got %+v", status.Providers[0])
	}

	// Long cooldown on ERROR_ZERO_BALANCE.
	pLong, err := NewCaptchaPool(CaptchaPoolConfig{
		Strategy:      CaptchaStrategyFailover,
		Clock:         clock,
		ShortCooldown: 60 * time.Second,
		LongCooldown:  10 * time.Minute,
		Entries: []CaptchaPoolEntry{
			{ID: "zero", Provider: CaptchaProviderYesCaptcha, Config: CaptchaConfig{APIKey: secretKey}, Solver: &funcCaptchaSolver{
				solve: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					return CaptchaSolution{}, captchaProviderErrorf("yescaptcha createTask errorId=1 code=ERROR_ZERO_BALANCE: key=%s", secretKey)
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("NewCaptchaPool long: %v", err)
	}
	_, err = pLong.Solve(context.Background(), CaptchaRequest{})
	if !errors.Is(err, ErrCaptchaProviderFailed) || !errors.Is(err, adapter.ErrExternalInfraFailed) {
		t.Fatalf("expected ErrCaptchaProviderFailed & ErrExternalInfraFailed, got %v", err)
	}
	stLong := pLong.Status().Providers[0]
	if stLong.Status != CaptchaStateCooldown || stLong.CooldownRemainingS != 600 {
		t.Fatalf("expected 600s long cooldown, got %+v", stLong)
	}
	if strings.Contains(stLong.CooldownReason, secretKey) {
		t.Fatalf("secret leaked in long cooldown reason: %q", stLong.CooldownReason)
	}
}

func TestCaptchaPoolUnusualActivityRotatesProvider(t *testing.T) {
	var seen []string
	var mu sync.Mutex
	pool, err := NewCaptchaPool(CaptchaPoolConfig{
		Strategy: CaptchaStrategyFailover,
		Entries: []CaptchaPoolEntry{
			{ID: "p1", Provider: CaptchaProviderYesCaptcha, Priority: intPtr(0), Solver: &funcCaptchaSolver{
				solve: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					mu.Lock()
					seen = append(seen, "p1")
					mu.Unlock()
					return CaptchaSolution{Token: "tok-p1"}, nil
				},
			}},
			{ID: "p2", Provider: CaptchaProviderTwoCaptcha, Priority: intPtr(1), Solver: &funcCaptchaSolver{
				solve: func(context.Context, CaptchaRequest) (CaptchaSolution, error) {
					mu.Lock()
					seen = append(seen, "p2")
					mu.Unlock()
					return CaptchaSolution{Token: "tok-p2"}, nil
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("NewCaptchaPool: %v", err)
	}

	var secretsMu sync.Mutex
	var secrets []string
	var attempt int
	res, err := retryOnCaptchaRejection(context.Background(), pool, CaptchaRequest{}, &secretsMu, &secrets, func(sol CaptchaSolution) (string, error) {
		attempt++
		if attempt == 1 {
			return "", newUnusualActivityAPIError(http.StatusForbidden, unusualActivityErrorCode, false)
		}
		return sol.ProviderID + ":" + sol.Token, nil
	})
	if err != nil {
		t.Fatalf("retryOnCaptchaRejection failed: %v", err)
	}
	if res != "p2:tok-p2" {
		t.Fatalf("expected retry to rotate to p2, got %q (seen=%v)", res, seen)
	}
}

func TestCaptchaPoolCallerCancelDoesNotCooldown(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	pool, err := NewCaptchaPool(CaptchaPoolConfig{
		Entries: []CaptchaPoolEntry{
			{ID: "p1", Provider: CaptchaProviderYesCaptcha, Solver: &funcCaptchaSolver{
				solve: func(ctx context.Context, _ CaptchaRequest) (CaptchaSolution, error) {
					return CaptchaSolution{}, ctx.Err()
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("NewCaptchaPool: %v", err)
	}
	_, err = pool.Solve(ctx, CaptchaRequest{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if pool.Status().Providers[0].Status != CaptchaStateActive {
		t.Fatalf("caller cancel must not cooldown provider")
	}
}
