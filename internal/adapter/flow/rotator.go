package flow

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/HuangYuChuh/difflo/internal/vault"
)

// RotationStatus 表示单个 Flow 账号的后台 Cookie 轮换状态。
type RotationStatus string

const (
	RotationStatusHealthy    RotationStatus = "healthy"
	RotationStatusBackingOff RotationStatus = "backing_off"
	RotationStatusExpired    RotationStatus = "expired"
)

// AccountRotationState 记录单个 Flow 账号的最近轮换状态与退避进度。
type AccountRotationState struct {
	AccountID           string         `json:"account_id,omitempty"`
	Email               string         `json:"email"`
	VaultKey            string         `json:"vault_key"`
	Status              RotationStatus `json:"status"`
	ConsecutiveFailures int            `json:"consecutive_failures"`
	NextAttemptAt       time.Time      `json:"next_attempt_at,omitempty"`
	LastAttemptAt       time.Time      `json:"last_attempt_at,omitempty"`
	LastSuccessAt       time.Time      `json:"last_success_at,omitempty"`
	LastError           string         `json:"last_error,omitempty"`
	ExpiredRevision     time.Time      `json:"expired_revision,omitempty"`
}

// RotationResult 表示单次针对单个 Flow 账号的轮换结果。
type RotationResult struct {
	AccountID     string         `json:"account_id,omitempty"`
	Email         string         `json:"email"`
	VaultKey      string         `json:"vault_key"`
	Status        RotationStatus `json:"status"`
	Updated       bool           `json:"updated"`
	NextAttemptAt time.Time      `json:"next_attempt_at,omitempty"`
	Err           error          `json:"-"`
}

// BackoffDuration 计算溢出安全的指数退避时长。
func BackoffDuration(consecutiveFailures int, initial, max time.Duration) time.Duration {
	if initial <= 0 {
		initial = DefaultInitialBackoff
	}
	if max <= 0 {
		max = DefaultMaxBackoff
	}
	if max < initial {
		max = initial
	}
	if consecutiveFailures <= 1 {
		return initial
	}
	delay := initial
	for i := 1; i < consecutiveFailures; i++ {
		if delay >= max/2 {
			return max
		}
		delay *= 2
	}
	if delay > max {
		return max
	}
	return delay
}

// RotateDue 轮换所有已到期（含首次轮换及退避到期）的启用 Flow 账号 Cookie。
func (m *SessionManager) RotateDue(ctx context.Context) []RotationResult {
	return m.rotate(ctx, false, m.interval, m.now)
}

// RotateAll 立即轮换所有启用的 Flow 账号 Cookie（忽略到期时间，跳过已在执行中的账号）。
func (m *SessionManager) RotateAll(ctx context.Context) []RotationResult {
	return m.rotate(ctx, true, m.interval, m.now)
}

type rotationJob struct {
	rec      SessionRecord
	vaultKey string
	target   resolvedTarget
}

func (m *SessionManager) rotate(ctx context.Context, forceAll bool, effectiveInterval time.Duration, clock func() time.Time) []RotationResult {
	if ctx == nil {
		ctx = context.Background()
	}
	if clock == nil {
		clock = m.now
	}
	if effectiveInterval <= 0 {
		effectiveInterval = m.interval
	}
	effectiveMaxBackoff := m.maxBackoff
	if effectiveInterval < effectiveMaxBackoff {
		effectiveMaxBackoff = effectiveInterval
	}
	effectiveInitialBackoff := m.initialBackoff
	if effectiveMaxBackoff < effectiveInitialBackoff {
		effectiveInitialBackoff = effectiveMaxBackoff
	}

	sessions, err := ListSessions(m.vault)
	if err != nil {
		return []RotationResult{{
			Status: RotationStatusBackingOff,
			Err:    fmt.Errorf("%w: list flow sessions: %s", ErrTransient, vault.Redact(err.Error())),
		}}
	}

	now := clock().UTC()
	jobs := make([]rotationJob, 0, len(sessions))
	seenKeys := make(map[string]struct{}, len(sessions))

	for _, rec := range sessions {
		vaultKey, keyErr := SessionVaultKey(rec.Email)
		if keyErr != nil {
			continue
		}
		if _, dup := seenKeys[vaultKey]; dup {
			continue
		}
		seenKeys[vaultKey] = struct{}{}

		rt, matched := m.matchTarget(vaultKey, rec)

		m.mu.Lock()
		if m.isTargetDisabledLocked(matched, rt, rec) {
			m.mu.Unlock()
			continue
		}
		if m.inFlight[vaultKey] {
			m.mu.Unlock()
			continue
		}
		recUpdatedUTC := rec.UpdatedAt.UTC()
		if m.clearExpiredOnReimportLocked(vaultKey, recUpdatedUTC) && !forceAll {
			m.mu.Unlock()
			continue
		}
		st, hasState := m.states[vaultKey]
		if !forceAll && hasState && !st.NextAttemptAt.IsZero() && now.Before(st.NextAttemptAt) {
			m.mu.Unlock()
			continue
		}
		m.inFlight[vaultKey] = true
		m.mu.Unlock()

		jobs = append(jobs, rotationJob{
			rec:      rec,
			vaultKey: vaultKey,
			target:   rt,
		})
	}

	m.mu.Lock()
	for key := range m.states {
		if _, exists := seenKeys[key]; !exists && !m.inFlight[key] {
			delete(m.states, key)
		}
	}
	m.mu.Unlock()

	if len(jobs) == 0 {
		return nil
	}

	results := make([]RotationResult, len(jobs))
	completed := make([]bool, len(jobs))
	sem := make(chan struct{}, defaultRotationConcurrency)
	var wg sync.WaitGroup

	for i, job := range jobs {
		wg.Add(1)
		go func(idx int, j rotationJob) {
			defer wg.Done()
			defer m.clearInFlight(j.vaultKey)

			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}

			results[idx] = m.rotateOne(ctx, j, effectiveInterval, effectiveInitialBackoff, effectiveMaxBackoff, clock)
			completed[idx] = true
		}(i, job)
	}
	wg.Wait()

	out := make([]RotationResult, 0, len(jobs))
	for i, ok := range completed {
		if ok {
			out = append(out, results[i])
		}
	}
	slices.SortFunc(out, func(a, b RotationResult) int {
		return strings.Compare(a.VaultKey, b.VaultKey)
	})
	return out
}

func (m *SessionManager) rotateOne(
	ctx context.Context,
	job rotationJob,
	interval time.Duration,
	initialBackoff time.Duration,
	maxBackoff time.Duration,
	clock func() time.Time,
) RotationResult {
	rec := job.rec
	vaultKey := job.vaultKey
	accountID := firstNonEmpty(rec.AccountID, job.target.target.AccountID)
	email := CanonicalEmail(rec.Email)

	baseURL := firstNonEmpty(job.target.target.BaseURL, m.defaultBaseURL)
	rotateURL := firstNonEmpty(job.target.target.RotateCookiesURL, m.rotateCookiesURL)
	client := job.target.client
	if client == nil {
		client = m.defaultClient
	}

	validator := &Validator{
		BaseURL:          baseURL,
		RotateCookiesURL: rotateURL,
		HTTPClient:       client,
		Now:              clock,
	}

	validated, err := validator.RenewCookies(ctx, rec.Cookies)
	attemptAt := clock().UTC()

	if err == nil && CanonicalEmail(validated.Email) != email {
		err = fmt.Errorf("%w: rotated session email mismatch (%w)", ErrSessionExpired, ErrSessionInvalid)
	}

	if err == nil {
		saved, saveErr := SaveRotatedSession(m.vault, vaultKey, rec.UpdatedAt, SessionRecord{
			Email:     email,
			AccountID: accountID,
			Cookies:   validated.Cookies,
		}, attemptAt)
		if saveErr != nil {
			return m.recordTransientFailure(vaultKey, accountID, email, attemptAt, saveErr, rec.Cookies, job.target.target.ProxyURL, initialBackoff, maxBackoff)
		}

		nextAt := attemptAt.Add(interval)
		m.mu.Lock()
		m.states[vaultKey] = AccountRotationState{
			AccountID:           accountID,
			Email:               email,
			VaultKey:            vaultKey,
			Status:              RotationStatusHealthy,
			ConsecutiveFailures: 0,
			NextAttemptAt:       nextAt,
			LastAttemptAt:       attemptAt,
			LastSuccessAt:       attemptAt,
			LastError:           "",
			ExpiredRevision:     time.Time{},
		}
		m.mu.Unlock()
		m.logRotation(RotationStatusHealthy, accountID, email, vaultKey, saved, "", nextAt, 0)

		return RotationResult{
			AccountID:     accountID,
			Email:         email,
			VaultKey:      vaultKey,
			Status:        RotationStatusHealthy,
			Updated:       saved,
			NextAttemptAt: nextAt,
		}
	}

	if errors.Is(err, ErrSessionExpired) {
		cleanErr := redactFlowErrorWithProxy(err, rec.Cookies, job.target.target.ProxyURL)
		m.mu.Lock()
		prev := m.states[vaultKey]
		failures := prev.ConsecutiveFailures
		m.states[vaultKey] = AccountRotationState{
			AccountID:           accountID,
			Email:               email,
			VaultKey:            vaultKey,
			Status:              RotationStatusExpired,
			ConsecutiveFailures: failures,
			NextAttemptAt:       time.Time{},
			LastAttemptAt:       attemptAt,
			LastSuccessAt:       prev.LastSuccessAt,
			LastError:           cleanErr,
			ExpiredRevision:     rec.UpdatedAt.UTC(),
		}
		m.mu.Unlock()
		m.logRotation(RotationStatusExpired, accountID, email, vaultKey, false, cleanErr, time.Time{}, failures)

		return RotationResult{
			AccountID: accountID,
			Email:     email,
			VaultKey:  vaultKey,
			Status:    RotationStatusExpired,
			Updated:   false,
			Err:       sanitizedRotationError(err, cleanErr),
		}
	}

	return m.recordTransientFailure(vaultKey, accountID, email, attemptAt, err, rec.Cookies, job.target.target.ProxyURL, initialBackoff, maxBackoff)
}

func (m *SessionManager) recordTransientFailure(
	vaultKey string,
	accountID string,
	email string,
	attemptAt time.Time,
	err error,
	cookies []StoredCookie,
	proxyURL string,
	initialBackoff time.Duration,
	maxBackoff time.Duration,
) RotationResult {
	cleanErr := redactFlowErrorWithProxy(err, cookies, proxyURL)
	m.mu.Lock()
	prev := m.states[vaultKey]
	failures := prev.ConsecutiveFailures + 1
	delay := BackoffDuration(failures, initialBackoff, maxBackoff)
	nextAt := attemptAt.Add(delay)
	m.states[vaultKey] = AccountRotationState{
		AccountID:           accountID,
		Email:               email,
		VaultKey:            vaultKey,
		Status:              RotationStatusBackingOff,
		ConsecutiveFailures: failures,
		NextAttemptAt:       nextAt,
		LastAttemptAt:       attemptAt,
		LastSuccessAt:       prev.LastSuccessAt,
		LastError:           cleanErr,
		ExpiredRevision:     time.Time{},
	}
	m.mu.Unlock()
	m.logRotation(RotationStatusBackingOff, accountID, email, vaultKey, false, cleanErr, nextAt, failures)

	return RotationResult{
		AccountID:     accountID,
		Email:         email,
		VaultKey:      vaultKey,
		Status:        RotationStatusBackingOff,
		Updated:       false,
		NextAttemptAt: nextAt,
		Err:           sanitizedRotationError(err, cleanErr),
	}
}

// NextWakeup 返回距离下一次到期轮换（含退避重试）的最短正延迟，且不超过默认轮换间隔。
func (m *SessionManager) NextWakeup(now time.Time) time.Duration {
	return m.nextWakeupBounded(now, m.interval)
}

func (m *SessionManager) nextWakeupBounded(now time.Time, maxInterval time.Duration) time.Duration {
	if maxInterval <= 0 {
		maxInterval = m.interval
	}
	if now.IsZero() {
		now = m.now().UTC()
	} else {
		now = now.UTC()
	}

	wait := maxInterval
	floor := minWakeupDelay
	if maxInterval < floor {
		floor = maxInterval
	}

	m.mu.RLock()
	for _, st := range m.states {
		if st.Status == RotationStatusExpired || st.NextAttemptAt.IsZero() {
			continue
		}
		delta := st.NextAttemptAt.Sub(now)
		if delta <= 0 {
			m.mu.RUnlock()
			return floor
		}
		if delta < wait {
			wait = delta
		}
	}
	m.mu.RUnlock()

	if wait < floor {
		return floor
	}
	return wait
}

// Run 按默认周期在后台持续轮换所有到期 Flow 会话，直到 ctx 取消。
func (m *SessionManager) Run(ctx context.Context) {
	m.RunWithInterval(ctx, m.interval, m.now)
}

// RunWithInterval 按指定周期与时钟在后台持续轮换 Flow 会话，并在退避到期时按需提前唤醒。
func (m *SessionManager) RunWithInterval(ctx context.Context, interval time.Duration, clock func() time.Time) {
	if ctx == nil {
		ctx = context.Background()
	}
	if interval <= 0 {
		return
	}
	if clock == nil {
		clock = m.now
	}

	timer := time.NewTimer(interval)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if ctx.Err() != nil {
				return
			}
			m.rotate(ctx, false, interval, clock)
			if ctx.Err() != nil {
				return
			}
			nextWait := m.nextWakeupBounded(clock().UTC(), interval)
			timer.Reset(nextWait)
		}
	}
}

// States 返回所有已追踪 Flow 账号的轮换状态快照，按 VaultKey 升序排列。
func (m *SessionManager) States() []AccountRotationState {
	m.mu.RLock()
	out := make([]AccountRotationState, 0, len(m.states))
	for _, st := range m.states {
		out = append(out, st)
	}
	m.mu.RUnlock()

	slices.SortFunc(out, func(a, b AccountRotationState) int {
		return strings.Compare(a.VaultKey, b.VaultKey)
	})
	return out
}

func (m *SessionManager) clearInFlight(vaultKey string) {
	m.mu.Lock()
	delete(m.inFlight, vaultKey)
	m.mu.Unlock()
}
