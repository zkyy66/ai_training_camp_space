package biz

import (
	"math"
	"sync"
	"time"
)

// defaultRateLimitWindow is the sliding window length used when the config
// does not set llm.rate_window.
const defaultRateLimitWindow = 60 * time.Second

// ModelRateLimiter enforces a per-model requests-per-minute limit over a
// sliding window (60s by default, configurable via llm.rate_window). One token
// is consumed per gateway request before retries, so an upstream retry never
// burns extra quota. Models are tracked independently: exhausting one model's
// quota does not affect another.
type ModelRateLimiter struct {
	mu      sync.Mutex
	hits    map[string][]time.Time
	nowFunc func() time.Time
	window  time.Duration
}

// NewModelRateLimiter builds an empty limiter. A non-positive window falls back
// to 60s. A non-positive RPM disables limiting for that model.
func NewModelRateLimiter(window time.Duration) *ModelRateLimiter {
	if window <= 0 {
		window = defaultRateLimitWindow
	}
	return &ModelRateLimiter{
		hits:    make(map[string][]time.Time),
		nowFunc: time.Now,
		window:  window,
	}
}

// Acquire consumes one request slot for model. It returns a *GatewayError
// (rate_limited, 429, RetryAfter set) when the window is full.
func (l *ModelRateLimiter) Acquire(model string, rpm int) *GatewayError {
	if rpm <= 0 {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.nowFunc()
	window := l.hits[model]
	// Drop hits that have left the sliding window.
	cut := 0
	for cut < len(window) && now.Sub(window[cut]) >= l.window {
		cut++
	}
	window = window[cut:]

	if len(window) >= rpm {
		l.hits[model] = window
		remaining := l.window.Seconds() - now.Sub(window[0]).Seconds()
		retryAfter := int(math.Ceil(remaining))
		if retryAfter < 1 {
			retryAfter = 1
		}
		return RateLimited(model, rpm, retryAfter)
	}

	l.hits[model] = append(window, now)
	return nil
}
