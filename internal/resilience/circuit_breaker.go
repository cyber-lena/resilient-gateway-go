// Package resilience implements the core fault-tolerance primitives:
// timeouts, retries with jittered backoff, a circuit breaker, and a
// bulkhead for concurrency isolation. Each primitive is safe for
// concurrent use by multiple goroutines, which is the main difference
// from a single-threaded implementation: every piece of mutable state is
// protected by a mutex.
package resilience

import (
	"errors"
	"fmt"
	"math"
	"sync"
	"time"
)

// State is one of the three circuit breaker states.
type State int

const (
	StateClosed State = iota
	StateOpen
	StateHalfOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "CLOSED"
	case StateOpen:
		return "OPEN"
	case StateHalfOpen:
		return "HALF_OPEN"
	default:
		return "UNKNOWN"
	}
}

// CircuitBreakerConfig configures a CircuitBreaker. Zero values are
// replaced with sensible defaults by NewCircuitBreaker.
type CircuitBreakerConfig struct {
	Name string

	// FailureThreshold is the failure rate (0-1) over the rolling window
	// that trips the breaker.
	FailureThreshold float64

	// MinimumRequests is the minimum number of calls in the rolling
	// window before the failure rate is evaluated at all. Prevents a
	// single failure on a low-traffic route from tripping the breaker on
	// a statistically meaningless sample.
	MinimumRequests int

	// RollingWindowSize is how many recent outcomes are tracked.
	RollingWindowSize int

	// BaseResetTimeout is how long the breaker stays OPEN before allowing
	// a HALF_OPEN trial, on the first trip.
	BaseResetTimeout time.Duration

	// MaxResetTimeout caps the exponential backoff applied to
	// BaseResetTimeout on repeated trips.
	MaxResetTimeout time.Duration

	// HalfOpenTrialCalls is how many trial calls must succeed in
	// HALF_OPEN before the breaker closes again.
	HalfOpenTrialCalls int
}

func (c *CircuitBreakerConfig) setDefaults() {
	if c.FailureThreshold <= 0 {
		c.FailureThreshold = 0.5
	}
	if c.MinimumRequests <= 0 {
		c.MinimumRequests = 10
	}
	if c.RollingWindowSize <= 0 {
		c.RollingWindowSize = 20
	}
	if c.BaseResetTimeout <= 0 {
		c.BaseResetTimeout = 5 * time.Second
	}
	if c.MaxResetTimeout <= 0 {
		c.MaxResetTimeout = 60 * time.Second
	}
	if c.HalfOpenTrialCalls <= 0 {
		c.HalfOpenTrialCalls = 3
	}
}

// Metrics holds cumulative counters for a CircuitBreaker.
type Metrics struct {
	TotalCalls          int64 `json:"totalCalls"`
	TotalSuccesses      int64 `json:"totalSuccesses"`
	TotalFailures       int64 `json:"totalFailures"`
	TotalShortCircuited int64 `json:"totalShortCircuited"`
	TripCount           int64 `json:"tripCount"`
}

// Snapshot is a point-in-time, JSON-serializable view of a CircuitBreaker,
// suitable for a /health endpoint.
type Snapshot struct {
	Name               string  `json:"name"`
	State              string  `json:"state"`
	FailureRate        float64 `json:"failureRate"`
	WindowSize         int     `json:"windowSize"`
	Metrics            Metrics `json:"metrics"`
	MsUntilNextAttempt int64   `json:"msUntilNextAttempt"`
}

// CircuitOpenError is returned when a call is rejected because the
// circuit is OPEN. It deliberately does not invoke the protected
// function at all — that's the "fail fast" behaviour the breaker exists
// to provide.
type CircuitOpenError struct {
	Name       string
	RetryAfter time.Duration
}

func (e *CircuitOpenError) Error() string {
	d := e.RetryAfter
	if d < 0 {
		d = 0
	}
	return fmt.Sprintf("circuit %q is OPEN — failing fast (retry in %s)", e.Name, d)
}

// ErrCircuitOpen is the sentinel wrapped by CircuitOpenError, for use with
// errors.Is.
var ErrCircuitOpen = errors.New("circuit open")

func (e *CircuitOpenError) Unwrap() error { return ErrCircuitOpen }

// CircuitBreaker is a rolling-window circuit breaker safe for concurrent
// use. See package doc and CircuitBreakerConfig for the tunables.
//
// Design notes:
//   - A rolling window of recent outcomes (not a lifetime counter) means
//     the trip decision reflects recent behaviour, not the entire process
//     history.
//   - HALF_OPEN allows a bounded number of trial calls; any failure during
//     the trial re-opens the breaker with an exponentially longer
//     cool-down, preventing rapid open/close flapping against a degraded
//     (but not fully dead) dependency.
type CircuitBreaker struct {
	cfg CircuitBreakerConfig

	mu               sync.Mutex
	state            State
	outcomes         []bool
	consecutiveTrips int
	openedAt         time.Time
	nextAttemptAt    time.Time
	halfOpenInFlight int
	halfOpenResults  []bool
	metrics          Metrics

	// OnEvent, if set, is invoked on state transitions (open/close/half_open).
	// Intended for wiring up metrics/alerting pipelines. Invoked while NOT
	// holding the internal lock.
	OnEvent func(event string, snap Snapshot)
}

// NewCircuitBreaker constructs a CircuitBreaker, applying defaults for any
// zero-valued config fields.
func NewCircuitBreaker(cfg CircuitBreakerConfig) *CircuitBreaker {
	cfg.setDefaults()
	return &CircuitBreaker{cfg: cfg, state: StateClosed}
}

// beforeCall decides whether a call may proceed, transitioning
// OPEN -> HALF_OPEN if the reset timeout has elapsed. Returns a
// *CircuitOpenError if the call must be rejected.
func (cb *CircuitBreaker) beforeCall() (event string, snap Snapshot, err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	cb.metrics.TotalCalls++

	if cb.state == StateOpen {
		if !time.Now().Before(cb.nextAttemptAt) {
			cb.enterHalfOpenLocked()
			event = "half_open"
		} else {
			cb.metrics.TotalShortCircuited++
			return "", Snapshot{}, &CircuitOpenError{Name: cb.cfg.Name, RetryAfter: time.Until(cb.nextAttemptAt)}
		}
	}

	if cb.state == StateHalfOpen {
		if cb.halfOpenInFlight >= cb.cfg.HalfOpenTrialCalls {
			cb.metrics.TotalShortCircuited++
			return "", Snapshot{}, &CircuitOpenError{Name: cb.cfg.Name, RetryAfter: 0}
		}
		cb.halfOpenInFlight++
	}

	if event != "" {
		snap = cb.snapshotLocked()
	}
	return event, snap, nil
}

func (cb *CircuitBreaker) afterCall(success bool) (event string, snap Snapshot) {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if success {
		cb.metrics.TotalSuccesses++
	} else {
		cb.metrics.TotalFailures++
	}

	if cb.state == StateHalfOpen {
		if success {
			cb.halfOpenResults = append(cb.halfOpenResults, true)
			if len(cb.halfOpenResults) >= cb.cfg.HalfOpenTrialCalls {
				cb.closeLocked()
				return "close", cb.snapshotLocked()
			}
			return "", Snapshot{}
		}
		cb.tripLocked()
		return "open", cb.snapshotLocked()
	}

	cb.outcomes = append(cb.outcomes, success)
	if len(cb.outcomes) > cb.cfg.RollingWindowSize {
		cb.outcomes = cb.outcomes[1:]
	}

	if !success && len(cb.outcomes) >= cb.cfg.MinimumRequests && cb.failureRateLocked() >= cb.cfg.FailureThreshold {
		cb.tripLocked()
		return "open", cb.snapshotLocked()
	}

	return "", Snapshot{}
}

func (cb *CircuitBreaker) failureRateLocked() float64 {
	if len(cb.outcomes) == 0 {
		return 0
	}
	failures := 0
	for _, ok := range cb.outcomes {
		if !ok {
			failures++
		}
	}
	return float64(failures) / float64(len(cb.outcomes))
}

func (cb *CircuitBreaker) tripLocked() {
	cb.state = StateOpen
	cb.openedAt = time.Now()
	cb.consecutiveTrips++
	cb.metrics.TripCount++
	cb.nextAttemptAt = cb.openedAt.Add(cb.currentResetTimeoutLocked())
}

func (cb *CircuitBreaker) closeLocked() {
	cb.state = StateClosed
	cb.outcomes = nil
	cb.consecutiveTrips = 0
	cb.halfOpenResults = nil
}

func (cb *CircuitBreaker) enterHalfOpenLocked() {
	cb.state = StateHalfOpen
	cb.halfOpenInFlight = 0
	cb.halfOpenResults = nil
}

// currentResetTimeoutLocked computes the OPEN-state cool-down duration.
// consecutiveTrips is incremented in tripLocked BEFORE this runs, so the
// first trip (consecutiveTrips == 1) uses the base timeout (2^0), and
// each trip after that doubles it (2^1, 2^2, ...), capped at
// MaxResetTimeout.
func (cb *CircuitBreaker) currentResetTimeoutLocked() time.Duration {
	exp := cb.consecutiveTrips - 1
	if exp < 0 {
		exp = 0
	}
	backoff := time.Duration(float64(cb.cfg.BaseResetTimeout) * math.Pow(2, float64(exp)))
	if backoff > cb.cfg.MaxResetTimeout {
		return cb.cfg.MaxResetTimeout
	}
	return backoff
}

// State returns the current state.
func (cb *CircuitBreaker) State() State {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.state
}

// Reset forcibly returns the breaker to a clean CLOSED state. Intended
// for test isolation and operator-triggered manual resets — not for use
// in normal request-handling code paths.
func (cb *CircuitBreaker) Reset() {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.state = StateClosed
	cb.outcomes = nil
	cb.consecutiveTrips = 0
	cb.halfOpenInFlight = 0
	cb.halfOpenResults = nil
	cb.nextAttemptAt = time.Time{}
}

func (cb *CircuitBreaker) snapshotLocked() Snapshot {
	msLeft := int64(0)
	if cb.state == StateOpen {
		if d := time.Until(cb.nextAttemptAt); d > 0 {
			msLeft = d.Milliseconds()
		}
	}
	return Snapshot{
		Name:               cb.cfg.Name,
		State:              cb.state.String(),
		FailureRate:        round3(cb.failureRateLocked()),
		WindowSize:         len(cb.outcomes),
		Metrics:            cb.metrics,
		MsUntilNextAttempt: msLeft,
	}
}

// Snapshot returns a point-in-time view of the breaker's state and metrics.
func (cb *CircuitBreaker) Snapshot() Snapshot {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	return cb.snapshotLocked()
}

func round3(f float64) float64 {
	return math.Round(f*1000) / 1000
}

// Execute runs fn under circuit breaker protection. Go does not support
// generic methods on non-generic types, so this is a package-level
// generic function rather than a CircuitBreaker method.
//
// If the circuit is OPEN, fn is never called and a *CircuitOpenError is
// returned immediately (the "fail fast" behaviour).
func Execute[T any](cb *CircuitBreaker, fn func() (T, error)) (T, error) {
	var zero T

	event, snap, err := cb.beforeCall()
	if err != nil {
		return zero, err
	}
	if event != "" && cb.OnEvent != nil {
		cb.OnEvent(event, snap)
	}

	result, callErr := fn()

	event, snap = cb.afterCall(callErr == nil)
	if event != "" && cb.OnEvent != nil {
		cb.OnEvent(event, snap)
	}

	if callErr != nil {
		return zero, callErr
	}
	return result, nil
}
