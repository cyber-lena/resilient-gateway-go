package services

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"resilient-gateway-go/internal/resilience"
)

// ResilientClientConfig bundles the config for every resilience layer
// wrapped around a single downstream dependency.
type ResilientClientConfig struct {
	Name     string
	Timeout  time.Duration
	Retry    resilience.RetryConfig
	Circuit  resilience.CircuitBreakerConfig
	Bulkhead resilience.BulkheadConfig
}

// Result is what ResilientClient.Execute returns: either live data, or a
// degraded (cached) response, both surfaced the same way so callers must
// consciously check Degraded rather than being able to ignore it.
type Result struct {
	Data     Product `json:"data"`
	Degraded bool    `json:"degraded"`
	Source   string  `json:"source"`
	Err      string  `json:"error,omitempty"`
}

// ResilientClient wraps a call to a downstream dependency with, in order:
//
//	Bulkhead -> CircuitBreaker -> Retry -> Timeout -> actual call
//
// Why this order:
//  1. Bulkhead (outermost): decide FIRST whether there's even capacity to
//     attempt this call. No point spending retry budget or circuit
//     breaker accounting on a request that was always going to be shed.
//  2. CircuitBreaker: if the dependency is known-bad, fail fast here
//     before considering any retries (retrying into a known-open circuit
//     is wasted latency).
//  3. Retry: retries transient failures of individual attempts.
//  4. Timeout (innermost): bounds each individual attempt so a single
//     hung call can't stall the retry loop forever.
//
// On exhaustion, falls back to a cached/stale response if one is
// available — this is what turns a hard failure into graceful
// degradation for the end user.
type ResilientClient struct {
	name     string
	call     func(ctx context.Context, id string) (Product, error)
	cb       *resilience.CircuitBreaker
	bh       *resilience.Bulkhead
	retryCfg resilience.RetryConfig
	timeout  time.Duration
	logger   *slog.Logger

	cacheMu sync.RWMutex
	cache   map[string]Product
}

// NewResilientClient constructs a ResilientClient. call is the actual
// downstream invocation being protected.
func NewResilientClient(cfg ResilientClientConfig, call func(ctx context.Context, id string) (Product, error), logger *slog.Logger) *ResilientClient {
	return &ResilientClient{
		name:     cfg.Name,
		call:     call,
		cb:       resilience.NewCircuitBreaker(cfg.Circuit),
		bh:       resilience.NewBulkhead(cfg.Bulkhead),
		retryCfg: cfg.Retry,
		timeout:  cfg.Timeout,
		logger:   logger,
		cache:    make(map[string]Product),
	}
}

// SeedCache pre-populates the fallback cache, e.g. at startup, so there's
// something to degrade to even before the first successful live call.
func (rc *ResilientClient) SeedCache(key string, p Product) {
	rc.cacheMu.Lock()
	defer rc.cacheMu.Unlock()
	rc.cache[key] = p
}

// Execute runs the protected call for the given id, using cacheKey to
// store/retrieve the fallback cache entry. It only returns an error when
// the call fails AND there is no cached fallback available.
func (rc *ResilientClient) Execute(ctx context.Context, cacheKey, id string) (Result, error) {
	retryCfg := rc.retryCfg
	retryCfg.OnRetry = func(attempt int, err error, delay time.Duration) {
		rc.logger.Info("retry", "client", rc.name, "attempt", attempt, "error", err.Error(), "delayMs", delay.Milliseconds())
	}

	data, err := resilience.BulkheadExecute(ctx, rc.bh, func(ctx context.Context) (Product, error) {
		return resilience.Execute(rc.cb, func() (Product, error) {
			return resilience.WithRetry(ctx, retryCfg, func(ctx context.Context) (Product, error) {
				return resilience.WithTimeout(ctx, rc.timeout, func(ctx context.Context) (Product, error) {
					return rc.call(ctx, id)
				})
			})
		})
	})

	if err == nil {
		rc.cacheMu.Lock()
		rc.cache[cacheKey] = data
		rc.cacheMu.Unlock()
		return Result{Data: data, Degraded: false, Source: "live"}, nil
	}

	rc.logger.Warn("failure", "client", rc.name, "error", err.Error())

	rc.cacheMu.RLock()
	cached, ok := rc.cache[cacheKey]
	rc.cacheMu.RUnlock()
	if ok {
		return Result{Data: cached, Degraded: true, Source: "cache", Err: err.Error()}, nil
	}

	// No cached fallback available — surface a typed failure rather than
	// letting the raw downstream error (which may leak internal details)
	// propagate directly.
	return Result{}, fmt.Errorf("%s unavailable and no fallback cached: %w", rc.name, err)
}

// HealthSnapshot bundles the circuit breaker and bulkhead state for a
// /health endpoint.
type HealthSnapshot struct {
	Circuit      resilience.Snapshot         `json:"circuit"`
	Bulkhead     resilience.BulkheadSnapshot `json:"bulkhead"`
	CacheEntries int                         `json:"cacheEntries"`
}

// Health returns a point-in-time snapshot of the client's resilience
// layer state.
func (rc *ResilientClient) Health() HealthSnapshot {
	rc.cacheMu.RLock()
	n := len(rc.cache)
	rc.cacheMu.RUnlock()
	return HealthSnapshot{
		Circuit:      rc.cb.Snapshot(),
		Bulkhead:     rc.bh.Snapshot(),
		CacheEntries: n,
	}
}

// CircuitBreaker exposes the underlying breaker, primarily for tests and
// operator tooling (e.g. a manual reset endpoint).
func (rc *ResilientClient) CircuitBreaker() *resilience.CircuitBreaker { return rc.cb }
