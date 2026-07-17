package resilience

import (
	"errors"
	"testing"
	"time"
)

func ok() (string, error)   { return "ok", nil }
func fail() (string, error) { return "", errors.New("boom") }

func TestCircuitBreaker_StartsClosedAndAllowsCalls(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{Name: "test"})
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED, got %s", cb.State())
	}

	res, err := Execute(cb, ok)
	if err != nil || res != "ok" {
		t.Fatalf("unexpected result: %v, err=%v", res, err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after success, got %s", cb.State())
	}
}

func TestCircuitBreaker_TripsOnceThresholdCrossedWithMinimumSample(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{Name: "test", FailureThreshold: 0.5, MinimumRequests: 4})

	// 3 failures shouldn't trip yet (below MinimumRequests).
	for i := 0; i < 3; i++ {
		if _, err := Execute(cb, fail); err == nil {
			t.Fatal("expected error")
		}
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected still CLOSED before minimum requests reached, got %s", cb.State())
	}

	// 4th failure reaches MinimumRequests with 100%% failure rate -> trips.
	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}
}

func TestCircuitBreaker_ShortCircuitsWithoutCallingFnWhileOpen(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{Name: "test", FailureThreshold: 0.5, MinimumRequests: 2})
	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	called := false
	_, err := Execute(cb, func() (string, error) {
		called = true
		return "should not run", nil
	})

	var openErr *CircuitOpenError
	if !errors.As(err, &openErr) {
		t.Fatalf("expected *CircuitOpenError, got %v", err)
	}
	if called {
		t.Fatal("fn must not be invoked while the circuit is OPEN")
	}
}

func TestCircuitBreaker_OpenToHalfOpenToClosedOnSuccessfulTrials(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name: "test", FailureThreshold: 0.5, MinimumRequests: 1,
		BaseResetTimeout: 20 * time.Millisecond, HalfOpenTrialCalls: 2,
	})

	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN, got %s", cb.State())
	}

	time.Sleep(30 * time.Millisecond)

	// First call after the reset timeout moves us into HALF_OPEN as a trial call.
	if _, err := Execute(cb, ok); err != nil {
		t.Fatalf("expected trial success, got %v", err)
	}
	if cb.State() != StateHalfOpen {
		t.Fatalf("expected HALF_OPEN, got %s", cb.State())
	}

	// Second successful trial call closes the circuit.
	if _, err := Execute(cb, ok); err != nil {
		t.Fatalf("expected trial success, got %v", err)
	}
	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED, got %s", cb.State())
	}
}

func TestCircuitBreaker_FailureDuringHalfOpenReopens(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name: "test", FailureThreshold: 0.5, MinimumRequests: 1,
		BaseResetTimeout: 20 * time.Millisecond, HalfOpenTrialCalls: 2,
	})

	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	time.Sleep(30 * time.Millisecond)

	if _, err := Execute(cb, fail); err == nil {
		t.Fatal("expected error")
	}
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN after half-open trial failure, got %s", cb.State())
	}
}

func TestCircuitBreaker_ExponentialBackoffOnRepeatedTrips(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{
		Name: "test", FailureThreshold: 0.5, MinimumRequests: 1,
		BaseResetTimeout: 10 * time.Millisecond, MaxResetTimeout: 1 * time.Second, HalfOpenTrialCalls: 1,
	})

	Execute(cb, fail) // trip #1, timeout ~10ms
	first := cb.Snapshot()

	time.Sleep(15 * time.Millisecond)
	Execute(cb, fail) // enters HALF_OPEN, trial fails -> trip #2, timeout ~20ms
	second := cb.Snapshot()

	if second.MsUntilNextAttempt <= first.MsUntilNextAttempt-5 {
		t.Fatalf("expected longer backoff on second trip: first=%dms second=%dms",
			first.MsUntilNextAttempt, second.MsUntilNextAttempt)
	}
	if second.Metrics.TripCount != 2 {
		t.Fatalf("expected 2 trips, got %d", second.Metrics.TripCount)
	}
}

func TestCircuitBreaker_MetricsSnapshotIsAccurate(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{Name: "metrics-test", MinimumRequests: 100})
	Execute(cb, ok)
	Execute(cb, fail)

	snap := cb.Snapshot()
	if snap.Metrics.TotalCalls != 2 {
		t.Errorf("expected TotalCalls=2, got %d", snap.Metrics.TotalCalls)
	}
	if snap.Metrics.TotalSuccesses != 1 {
		t.Errorf("expected TotalSuccesses=1, got %d", snap.Metrics.TotalSuccesses)
	}
	if snap.Metrics.TotalFailures != 1 {
		t.Errorf("expected TotalFailures=1, got %d", snap.Metrics.TotalFailures)
	}
}

func TestCircuitBreaker_ResetReturnsToCleanClosedState(t *testing.T) {
	cb := NewCircuitBreaker(CircuitBreakerConfig{Name: "test", FailureThreshold: 0.5, MinimumRequests: 1})
	Execute(cb, fail)
	if cb.State() != StateOpen {
		t.Fatalf("expected OPEN before reset")
	}

	cb.Reset()

	if cb.State() != StateClosed {
		t.Fatalf("expected CLOSED after reset, got %s", cb.State())
	}
	if _, err := Execute(cb, ok); err != nil {
		t.Fatalf("expected calls to pass through after reset, got %v", err)
	}
}
