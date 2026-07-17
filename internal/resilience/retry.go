package resilience

import (
	"context"
	"errors"
	"math/rand"
	"time"
)

// RetryConfig configures WithRetry. Zero values are replaced with
// sensible defaults.
type RetryConfig struct {
	Retries     int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
	IsRetryable func(error) bool
	// OnRetry, if set, is invoked before each retry sleep — useful for
	// logging/metrics.
	OnRetry func(attempt int, err error, delay time.Duration)
}

func (c *RetryConfig) setDefaults() {
	if c.Retries <= 0 {
		c.Retries = 3
	}
	if c.BaseDelay <= 0 {
		c.BaseDelay = 100 * time.Millisecond
	}
	if c.MaxDelay <= 0 {
		c.MaxDelay = 2 * time.Second
	}
	if c.IsRetryable == nil {
		c.IsRetryable = DefaultIsRetryable
	}
}

// NonRetryableError wraps an error to mark it as not worth retrying (e.g.
// a validation error / 4xx-equivalent). DefaultIsRetryable checks for
// this via errors.As.
type NonRetryableError struct{ Err error }

func (e NonRetryableError) Error() string { return e.Err.Error() }
func (e NonRetryableError) Unwrap() error { return e.Err }

// DefaultIsRetryable retries everything except:
//   - CircuitOpenError: the breaker already fast-failed; retrying just
//     burns time and delays the fast-fail the breaker exists to provide.
//   - NonRetryableError: explicit opt-out for e.g. validation errors.
func DefaultIsRetryable(err error) bool {
	var circuitErr *CircuitOpenError
	if errors.As(err, &circuitErr) {
		return false
	}
	var nonRetryable NonRetryableError
	if errors.As(err, &nonRetryable) {
		return false
	}
	return true
}

// WithRetry retries fn with exponential backoff and full jitter.
//
// Why jitter: if many clients retry on the exact same fixed schedule
// after a shared dependency hiccups, they all hammer it again in sync
// ("thundering herd"), which can re-trigger the very overload that caused
// the failures. "Full jitter" (a random delay in [0, cap]) is the
// AWS-recommended strategy for spreading retries out.
//
// Respects ctx cancellation both between attempts (during the backoff
// sleep) and is expected to be respected by fn itself for cancellation
// mid-attempt.
func WithRetry[T any](ctx context.Context, cfg RetryConfig, fn func(ctx context.Context) (T, error)) (T, error) {
	cfg.setDefaults()
	var zero T

	for attempt := 0; ; attempt++ {
		result, err := fn(ctx)
		if err == nil {
			return result, nil
		}

		if attempt >= cfg.Retries || !cfg.IsRetryable(err) {
			return zero, err
		}

		window := cfg.BaseDelay * time.Duration(1<<uint(attempt))
		if window > cfg.MaxDelay {
			window = cfg.MaxDelay
		}
		delay := time.Duration(rand.Int63n(int64(window) + 1)) // full jitter: uniform in [0, window]

		if cfg.OnRetry != nil {
			cfg.OnRetry(attempt+1, err, delay)
		}

		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return zero, ctx.Err()
		}
	}
}
