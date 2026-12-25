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
	// maxRetryJitter is the upper bound of the random jitter added to every
	// backoff delay, so concurrent retries do not line up on the same instant.
	maxRetryJitter = 100 * time.Millisecond
)

// RetryPolicy bounds exponential backoff with jitter: attempt n waits
// BaseDelay * 2^(n-1) + rand[0, 100ms). MaxAttempts counts the first call.
type RetryPolicy struct {
	MaxAttempts int
	BaseDelay   time.Duration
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

// backoff waits for the delay of the given (1-based) failed attempt. It
// returns early with ctx.Err() if the caller goes away while waiting.
func (p RetryPolicy) backoff(ctx context.Context, attempt int) error {
	delay := p.BaseDelay * time.Duration(1<<(attempt-1))
	delay += rand.N(maxRetryJitter)
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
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
