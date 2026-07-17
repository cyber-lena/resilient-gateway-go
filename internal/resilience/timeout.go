package resilience

import (
	"context"
	"fmt"
	"time"
)

// TimeoutError is returned when fn does not complete within the given
// duration.
type TimeoutError struct {
	Duration time.Duration
}

func (e *TimeoutError) Error() string {
	return fmt.Sprintf("operation timed out after %s", e.Duration)
}

// WithTimeout bounds fn to a maximum duration. This is critical because an
// unbounded call is the #1 cause of resource exhaustion under partial
// dependency failure (goroutines pile up blocked on I/O that will never
// return).
//
// fn receives a context that is cancelled the moment the timeout fires or
// the parent context is cancelled, so a well-behaved fn (one that respects
// ctx, e.g. via an *http.Request built with it) can abandon its own
// in-flight work promptly. If fn ignores ctx entirely, WithTimeout still
// returns promptly to the caller — but the abandoned goroutine running fn
// will leak until fn itself returns. This mirrors the same caveat present
// in every language's "cancel a call that doesn't cooperate" story; the
// fix is always to make fn context-aware, not to work around it here.
func WithTimeout[T any](ctx context.Context, d time.Duration, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T

	timeoutCtx, cancel := context.WithTimeout(ctx, d)
	defer cancel()

	type result struct {
		val T
		err error
	}
	ch := make(chan result, 1)

	go func() {
		val, err := fn(timeoutCtx)
		ch <- result{val, err}
	}()

	select {
	case r := <-ch:
		return r.val, r.err
	case <-timeoutCtx.Done():
		return zero, &TimeoutError{Duration: d}
	}
}
