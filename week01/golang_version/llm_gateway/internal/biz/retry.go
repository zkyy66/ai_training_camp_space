package biz

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

const (
	defaultMaxAttempts    = 3
	defaultRetryBaseDelay = 500 * time.Millisecond
)

// RetryPolicy bounds exponential backoff with jitter: attempt n waits in
// [cap/2, cap] where cap = BaseDelay * 2^(n-1), so the delay never exceeds the
// exponential cap for that attempt. MaxAttempts counts the first call.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
	// sleep and jitter are injectable for deterministic tests; nil means the
	// real timer and rand.N.
	sleep  func(context.Context, time.Duration) error
	jitter func(cap time.Duration) time.Duration
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = defaultMaxAttempts
	}
	if p.BaseDelay <= 0 {
		p.BaseDelay = defaultRetryBaseDelay
	}
	return p
}

// IsRetryable reports whether err may be retried. Only normalized upstream
// errors marked retryable qualify: gateway-side errors (validation, rate limit)
// and caller cancellations never retry.
func IsRetryable(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	var gatewayErr *GatewayError
	if errors.As(err, &gatewayErr) {
		return gatewayErr.Retryable
	}
	return false
}

// backoffDelay returns the wait before the next attempt after the given
// (1-based) failed attempt. The jitter stays inside [cap/2, cap], so a retry
// never waits longer than the exponential cap.
func (p RetryPolicy) backoffDelay(attempt int) time.Duration {
	cap := p.BaseDelay * time.Duration(1<<(attempt-1))
	if cap <= 0 {
		return 0
	}
	if p.jitter != nil {
		return p.jitter(cap)
	}
	half := cap / 2
	return half + rand.N(half+1) // [cap/2, cap]
}

func (p RetryPolicy) wait(ctx context.Context, delay time.Duration) error {
	if p.sleep != nil {
		return p.sleep(ctx, delay)
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// backoff waits for the delay of the given (1-based) failed attempt. It
// returns early with ctx.Err() if the caller goes away while waiting.
func (p RetryPolicy) backoff(ctx context.Context, attempt int) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return p.wait(ctx, p.backoffDelay(attempt))
}

// Do runs fn until it succeeds, returns a non-retryable error, or the attempt
// budget is exhausted. It returns the number of attempts actually made
// (1-based count of the last attempt).
func (p RetryPolicy) Do(ctx context.Context, fn func() error) (int, error) {
	policy := p.normalized()
	var lastErr error
	for attempt := 1; attempt <= policy.MaxAttempts; attempt++ {
		lastErr = fn()
		if lastErr == nil {
			return attempt, nil
		}
		if attempt >= policy.MaxAttempts || !IsRetryable(lastErr) {
			return attempt, lastErr
		}
		if err := policy.backoff(ctx, attempt); err != nil {
			// The caller is gone; report the failure that triggered the retry so
			// the trace still shows the upstream cause.
			return attempt, lastErr
		}
	}
	return policy.MaxAttempts, lastErr
}
