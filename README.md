# Resilient Gateway (Go)

A Go resilient gateway demo.

## What's implemented

| File | Pattern |
|---|---|
| `internal/resilience/timeout.go` | Bounds a call via `context.WithTimeout`; a well-behaved `fn` observes `ctx.Done()` |
| `internal/resilience/retry.go` | Exponential backoff + full jitter; skips `CircuitOpenError` and `NonRetryableError` |
| `internal/resilience/circuit_breaker.go` | `CLOSED`/`OPEN`/`HALF_OPEN` state machine, mutex-protected rolling window, minimum-sample gating, exponential backoff on repeated trips |
| `internal/resilience/bulkhead.go` | Bounded concurrency via a counting semaphore + FIFO wait queue; sheds load past capacity |
| `internal/services/resilient_client.go` | Composes all four + an in-memory cache fallback for graceful degradation |
| `internal/services/downstream.go` | A fake dependency switchable between `healthy`/`slow`/`flaky`/`down`/`recovering` |
| `internal/api/server.go` | `net/http` gateway: business endpoint + `/health` + `/admin/mode` |
| `cmd/server/main.go` | Wires everything together, structured logging via `log/slog` |

## Why generics instead of `interface{}`

Go doesn't support generic methods on non-generic types, so `Execute`,
`WithRetry`, `WithTimeout`, and `BulkheadExecute` are **package-level
generic functions** (`func Execute[T any](cb *CircuitBreaker, fn func() (T, error)) (T, error)`)
rather than methods. This keeps the call sites fully typed — no `interface{}`
casts, no runtime type assertions — while still letting one `CircuitBreaker`
protect calls returning any type.

## Layering (same rationale as the design, mechanically enforced by composition)

```go
resilience.BulkheadExecute(ctx, bh, func(ctx) (Product, error) {
    return resilience.Execute(cb, func() (Product, error) {
        return resilience.WithRetry(ctx, retryCfg, func(ctx) (Product, error) {
            return resilience.WithTimeout(ctx, timeout, func(ctx) (Product, error) {
                return actualCall(ctx)
            })
        })
    })
})
```

- **Bulkhead outermost**: capacity check happens before any retry/circuit accounting is spent.
- **Circuit breaker before retry**: a known-bad dependency fails fast, without retrying into it.
- **Retry before timeout**: each attempt is individually time-boxed via `context.WithTimeout`.
- **Fallback (cache)** lives one layer up, in `ResilientClient.Execute`.

## Run it

```bash
go run ./cmd/server
# Gateway on :3000 (set PORT to override)
```

```bash
curl localhost:3000/api/products/1
```

### Simulate an outage and watch the circuit breaker trip

```bash
curl -X POST localhost:3000/admin/mode \
  -H "content-type: application/json" -d '{"mode":"down"}'

for i in $(seq 1 10); do curl -s localhost:3000/api/products/1 > /dev/null; done

curl -i localhost:3000/api/products/1
# X-Data-Source: cache
# X-Degraded: true

curl localhost:3000/health
# "circuit": { "state": "OPEN", ... }
```

Structured JSON logs (via `log/slog`) show every retry and every circuit
state transition as it happens.

### Watch it self-heal

```bash
curl -X POST localhost:3000/admin/mode \
  -H "content-type: application/json" -d '{"mode":"healthy"}'

sleep 5   # past the breaker's BaseResetTimeout

curl localhost:3000/api/products/1   # triggers a HALF_OPEN trial call
curl localhost:3000/health           # -> CLOSED after enough successful trials
```

### Other modes
- `slow` — exceeds the 800ms timeout (exercises `WithTimeout` + `WithRetry`)
- `flaky` — ~60% random failure rate (exercises retry recovery without necessarily tripping the breaker)
- `recovering` — fails for the first 5 calls, then succeeds (exercises the full `OPEN → HALF_OPEN → CLOSED` lifecycle)

## Tests

```bash
go test ./... -v -race
```

22 tests, including:
- Circuit breaker state transitions, minimum-sample-size gating, exponential backoff, metrics, and manual reset.
- Retry: success without retrying, recovery, exhaustion, and both non-retryable-error paths (`NonRetryableError`, `CircuitOpenError`).
- Timeout: normal resolution, timeout rejection, and `ctx` cancellation propagation into `fn`.
- Bulkhead: concurrency capping, overflow rejection, and snapshot accuracy — verified with `go test -race` since these run across real goroutines.
- Full HTTP integration tests (`net/http/httptest`) driving the real server through an outage and recovery cycle.

## Design decisions worth calling out

- **Mutex-protected state throughout**: `CircuitBreaker` and `Bulkhead`
  are safe for concurrent use by many goroutines handling many requests at
  once 
- **Bulkhead token transfer, not release-then-reacquire**: when a slot
  frees up, `release()` hands the token directly to the next queued
  waiter's channel rather than decrementing a counter for a new caller to
  race for. This avoids a window where a fresh (non-queued) request could
  jump the queue.
- **`context.Context` threaded throughout**: timeouts and cancellations
  propagate naturally through `WithTimeout` → `WithRetry` → the actual
  call, the idiomatic Go mechanism for exactly this.
- **Errors as typed values with `Unwrap()`**: `CircuitOpenError`,
  `TimeoutError`, and `DownstreamError` all support `errors.As`/`errors.Is`,
  so callers (and `DefaultIsRetryable`) can branch on error identity
  without string matching.
