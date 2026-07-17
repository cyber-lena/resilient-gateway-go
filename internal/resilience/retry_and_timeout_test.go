package resilience

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWithRetry_SucceedsWithoutRetryingOnFirstSuccess(t *testing.T) {
	calls := 0
	fn := func(ctx context.Context) (string, error) {
		calls++
		return "ok", nil
	}

	res, err := WithRetry(context.Background(), RetryConfig{Retries: 3, BaseDelay: time.Millisecond}, fn)
	if err != nil || res != "ok" {
		t.Fatalf("unexpected result: %v, err=%v", res, err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 call, got %d", calls)
	}
}

func TestWithRetry_RecoversAfterTransientFailures(t *testing.T) {
	calls := 0
	fn := func(ctx context.Context) (string, error) {
		calls++
		if calls < 3 {
			return "", errors.New("transient")
		}
		return "recovered", nil
	}

	res, err := WithRetry(context.Background(), RetryConfig{Retries: 3, BaseDelay: time.Millisecond, MaxDelay: 5 * time.Millisecond}, fn)
	if err != nil || res != "recovered" {
		t.Fatalf("unexpected result: %v, err=%v", res, err)
	}
	if calls != 3 {
		t.Fatalf("expected 3 calls, got %d", calls)
	}
}

func TestWithRetry_GivesUpAfterExhaustingRetries(t *testing.T) {
	calls := 0
	fn := func(ctx context.Context) (string, error) {
		calls++
		return "", errors.New("always fails")
	}

	_, err := WithRetry(context.Background(), RetryConfig{Retries: 2, BaseDelay: time.Millisecond}, fn)
	if err == nil {
		t.Fatal("expected error")
	}
	if calls != 3 { // 1 initial + 2 retries
		t.Fatalf("expected 3 calls, got %d", calls)
	}
}

func TestWithRetry_DoesNotRetryNonRetryableErrors(t *testing.T) {
	calls := 0
	fn := func(ctx context.Context) (string, error) {
		calls++
		return "", NonRetryableError{Err: errors.New("bad request")}
	}

	_, err := WithRetry(context.Background(), RetryConfig{Retries: 3, BaseDelay: time.Millisecond}, fn)
	if err == nil {
		t.Fatal("expected error")
	}
	if calls != 1 {
		t.Fatalf("expected 1 call (no retries), got %d", calls)
	}
}

func TestWithRetry_DoesNotRetryCircuitOpenError(t *testing.T) {
	calls := 0
	fn := func(ctx context.Context) (string, error) {
		calls++
		return "", &CircuitOpenError{Name: "test", RetryAfter: time.Second}
	}

	_, err := WithRetry(context.Background(), RetryConfig{Retries: 3, BaseDelay: time.Millisecond}, fn)
	if err == nil {
		t.Fatal("expected error")
	}
	if calls != 1 {
		t.Fatalf("expected 1 call (no retries into an open circuit), got %d", calls)
	}
}

func TestWithTimeout_ResolvesNormallyWhenFastEnough(t *testing.T) {
	fn := func(ctx context.Context) (string, error) {
		time.Sleep(10 * time.Millisecond)
		return "done", nil
	}
	res, err := WithTimeout(context.Background(), 100*time.Millisecond, fn)
	if err != nil || res != "done" {
		t.Fatalf("unexpected result: %v, err=%v", res, err)
	}
}

func TestWithTimeout_RejectsWhenTooSlow(t *testing.T) {
	fn := func(ctx context.Context) (string, error) {
		time.Sleep(100 * time.Millisecond)
		return "too late", nil
	}
	_, err := WithTimeout(context.Background(), 10*time.Millisecond, fn)

	var timeoutErr *TimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected *TimeoutError, got %v", err)
	}
}

func TestWithTimeout_PropagatesFnContextCancellation(t *testing.T) {
	fn := func(ctx context.Context) (string, error) {
		<-ctx.Done()
		return "", ctx.Err()
	}
	_, err := WithTimeout(context.Background(), 5*time.Millisecond, fn)

	var timeoutErr *TimeoutError
	if !errors.As(err, &timeoutErr) {
		t.Fatalf("expected *TimeoutError, got %v", err)
	}
}
