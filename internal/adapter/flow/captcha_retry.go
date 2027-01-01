package flow

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/HuangYuChuh/difflo/internal/adapter"
)

const (
	// maxCaptchaRejectionRetries is the maximum number of fresh-token retries
	// after an initial PUBLIC_ERROR_UNUSUAL_ACTIVITY rejection (3 total attempts).
	maxCaptchaRejectionRetries = 2

	unusualActivityErrorCode = "PUBLIC_ERROR_UNUSUAL_ACTIVITY"
	captchaFailedErrorCode   = "flow_captcha_failed"
)

type captchaRetryCounterKey struct{}

// WithCaptchaRetryCounter attaches a request-scoped atomic counter for tracking
// fresh-token captcha retries triggered by PUBLIC_ERROR_UNUSUAL_ACTIVITY.
// If ctx already carries a counter, it is reused so callers share one count.
func WithCaptchaRetryCounter(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Value(captchaRetryCounterKey{}).(*atomic.Int64); ok {
		return ctx
	}
	return context.WithValue(ctx, captchaRetryCounterKey{}, &atomic.Int64{})
}

// CaptchaRetriesFromContext returns the non-negative count of fresh-token
// captcha retries recorded on ctx.
func CaptchaRetriesFromContext(ctx context.Context) int {
	if ctx == nil {
		return 0
	}
	counter, ok := ctx.Value(captchaRetryCounterKey{}).(*atomic.Int64)
	if !ok || counter == nil {
		return 0
	}
	v := counter.Load()
	if v < 0 {
		return 0
	}
	return int(v)
}

func incrementCaptchaRetry(ctx context.Context) {
	if ctx == nil {
		return
	}
	if counter, ok := ctx.Value(captchaRetryCounterKey{}).(*atomic.Int64); ok && counter != nil {
		counter.Add(1)
	}
}

func isUnusualActivitySignal(text string) bool {
	if text == "" {
		return false
	}
	return strings.Contains(strings.ToUpper(text), unusualActivityErrorCode)
}

func newUnusualActivityAPIError(statusCode int, message string, sent bool) *APIError {
	msg := strings.TrimSpace(message)
	if msg == "" {
		msg = unusualActivityErrorCode
	}
	return &APIError{
		Kind:       ErrCaptchaFailed,
		StatusCode: statusCode,
		Code:       captchaFailedErrorCode,
		Message:    msg,
		Sent:       sent,
	}
}

// isRetryableCaptchaRejection reports whether err represents an upstream
// PUBLIC_ERROR_UNUSUAL_ACTIVITY reCAPTCHA score rejection eligible for a
// fresh-token retry prior to job commit.
func isRetryableCaptchaRejection(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, ErrCaptchaProviderFailed) || errors.Is(err, adapter.ErrExternalInfraFailed) {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr != nil {
		if errors.Is(apiErr.Kind, ErrCaptchaFailed) &&
			(apiErr.Code == captchaFailedErrorCode || isUnusualActivitySignal(apiErr.Message)) {
			return isUnusualActivitySignal(apiErr.Message)
		}
		if isUnusualActivitySignal(apiErr.Message) {
			return true
		}
	}
	return errors.Is(err, ErrCaptchaFailed) && isUnusualActivitySignal(err.Error())
}

func appendSecretLocked(mu *sync.Mutex, secrets *[]string, value string) {
	if secrets == nil || value == "" {
		return
	}
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	*secrets = append(*secrets, value)
}

func snapshotSecretsLocked(mu *sync.Mutex, secrets *[]string) []string {
	if secrets == nil {
		return nil
	}
	if mu != nil {
		mu.Lock()
		defer mu.Unlock()
	}
	out := make([]string, len(*secrets))
	copy(out, *secrets)
	return out
}

func solveAndRecordCaptcha(
	ctx context.Context,
	solver CaptchaSolver,
	req CaptchaRequest,
	mu *sync.Mutex,
	secrets *[]string,
) (CaptchaSolution, error) {
	if solver == nil {
		return CaptchaSolution{}, captchaProviderErrorf("captcha solver is not configured")
	}
	sol, err := solver.Solve(ctx, req)
	if err != nil {
		if ctx != nil && errors.Is(ctx.Err(), context.Canceled) && !errors.Is(err, context.Canceled) {
			return CaptchaSolution{}, ctx.Err()
		}
		return CaptchaSolution{}, wrapCaptchaProviderError(err, snapshotSecretsLocked(mu, secrets)...)
	}
	if sol.Token != "" {
		appendSecretLocked(mu, secrets, sol.Token)
	}
	return sol, nil
}

// retryWithInitialCaptcha runs fn using initialSol first, and if fn fails with
// a retryable PUBLIC_ERROR_UNUSUAL_ACTIVITY rejection, solves a fresh captcha
// token and retries up to maxCaptchaRejectionRetries additional times.
func retryWithInitialCaptcha[T any](
	ctx context.Context,
	solver CaptchaSolver,
	req CaptchaRequest,
	initialSol CaptchaSolution,
	mu *sync.Mutex,
	secrets *[]string,
	fn func(CaptchaSolution) (T, error),
) (T, error) {
	sol := initialSol
	for attempt := 0; attempt <= maxCaptchaRejectionRetries; attempt++ {
		if attempt > 0 {
			if ctxErr := ctx.Err(); ctxErr != nil {
				var zero T
				return zero, ctxErr
			}
			incrementCaptchaRetry(ctx)
			attemptReq := req
			if sol.ProviderID != "" {
				attemptReq.AvoidProviderID = sol.ProviderID
			}
			fresh, err := solveAndRecordCaptcha(ctx, solver, attemptReq, mu, secrets)
			if err != nil {
				var zero T
				return zero, err
			}
			sol = fresh
		}
		res, err := fn(sol)
		if err == nil {
			return res, nil
		}
		if !isRetryableCaptchaRejection(err) || attempt == maxCaptchaRejectionRetries {
			var zero T
			return zero, err
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			var zero T
			return zero, ctxErr
		}
	}
	var zero T
	return zero, ErrCaptchaFailed
}

// retryOnCaptchaRejection solves a captcha token and executes fn, retrying with
// a fresh token up to maxCaptchaRejectionRetries times on PUBLIC_ERROR_UNUSUAL_ACTIVITY.
func retryOnCaptchaRejection[T any](
	ctx context.Context,
	solver CaptchaSolver,
	req CaptchaRequest,
	mu *sync.Mutex,
	secrets *[]string,
	fn func(CaptchaSolution) (T, error),
) (T, error) {
	if ctxErr := ctx.Err(); ctxErr != nil {
		var zero T
		return zero, ctxErr
	}
	sol, err := solveAndRecordCaptcha(ctx, solver, req, mu, secrets)
	if err != nil {
		var zero T
		return zero, err
	}
	return retryWithInitialCaptcha(ctx, solver, req, sol, mu, secrets, fn)
}
