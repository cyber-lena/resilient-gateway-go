package resilience

import (
	"context"
	"errors"
	"sync"
)

// BulkheadConfig configures a Bulkhead. Zero values are replaced with
// sensible defaults.
type BulkheadConfig struct {
	Name          string
	MaxConcurrent int
	MaxQueue      int
}

func (c *BulkheadConfig) setDefaults() {
	if c.MaxConcurrent <= 0 {
		c.MaxConcurrent = 10
	}
	if c.MaxQueue < 0 {
		c.MaxQueue = 0
	}
}

// BulkheadMetrics holds cumulative counters for a Bulkhead.
type BulkheadMetrics struct {
	Accepted  int64 `json:"accepted"`
	Rejected  int64 `json:"rejected"`
	Completed int64 `json:"completed"`
}

// BulkheadSnapshot is a point-in-time, JSON-serializable view of a
// Bulkhead.
type BulkheadSnapshot struct {
	Name          string          `json:"name"`
	Active        int             `json:"active"`
	Queued        int             `json:"queued"`
	MaxConcurrent int             `json:"maxConcurrent"`
	Metrics       BulkheadMetrics `json:"metrics"`
}

// ErrBulkheadRejected is returned when both the concurrency pool and the
// queue are full.
var ErrBulkheadRejected = errors.New("bulkhead full — request rejected to protect the pool")

// Bulkhead limits concurrent in-flight calls, with a bounded queue for
// overflow. This stops one slow/misbehaving dependency from exhausting a
// shared resource pool (goroutines, DB connections, outbound sockets) and
// starving calls to *other*, healthy dependencies — the classic "noisy
// neighbour" cascading failure.
//
// Implementation: a manual counting semaphore with a FIFO wait queue of
// channels. Calls beyond MaxConcurrent+MaxQueue are rejected immediately
// rather than queued unboundedly — better to fail fast than build
// unbounded memory pressure from a growing queue.
type Bulkhead struct {
	cfg BulkheadConfig

	mu      sync.Mutex
	active  int
	queue   []chan struct{}
	metrics BulkheadMetrics
}

// NewBulkhead constructs a Bulkhead, applying defaults for zero-valued
// config fields.
func NewBulkhead(cfg BulkheadConfig) *Bulkhead {
	cfg.setDefaults()
	return &Bulkhead{cfg: cfg}
}

// acquire blocks until a concurrency slot is available, the queue is
// full (returns ErrBulkheadRejected), or ctx is cancelled while waiting
// in the queue.
func (b *Bulkhead) acquire(ctx context.Context) error {
	b.mu.Lock()
	if b.active < b.cfg.MaxConcurrent {
		b.active++
		b.metrics.Accepted++
		b.mu.Unlock()
		return nil
	}
	if len(b.queue) >= b.cfg.MaxQueue {
		b.metrics.Rejected++
		b.mu.Unlock()
		return ErrBulkheadRejected
	}
	ch := make(chan struct{})
	b.queue = append(b.queue, ch)
	b.mu.Unlock()

	select {
	case <-ch:
		// A releasing goroutine transferred its slot directly to us; the
		// active count is unchanged (conserved), so just record the metric.
		b.mu.Lock()
		b.metrics.Accepted++
		b.mu.Unlock()
		return nil
	case <-ctx.Done():
		b.mu.Lock()
		for i, c := range b.queue {
			if c == ch {
				b.queue = append(b.queue[:i], b.queue[i+1:]...)
				break
			}
		}
		b.mu.Unlock()
		return ctx.Err()
	}
}

// release returns a slot to the pool, transferring it directly to the
// next queued waiter if there is one (avoiding a race where the slot
// could otherwise be grabbed by a fresh, non-queued caller).
func (b *Bulkhead) release() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.metrics.Completed++

	if len(b.queue) > 0 {
		next := b.queue[0]
		b.queue = b.queue[1:]
		close(next)
		return
	}
	b.active--
}

// Snapshot returns a point-in-time view of the bulkhead's state and
// metrics.
func (b *Bulkhead) Snapshot() BulkheadSnapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	return BulkheadSnapshot{
		Name:          b.cfg.Name,
		Active:        b.active,
		Queued:        len(b.queue),
		MaxConcurrent: b.cfg.MaxConcurrent,
		Metrics:       b.metrics,
	}
}

// BulkheadExecute runs fn under bulkhead protection. Package-level generic
// function for the same reason as circuit_breaker.Execute: Go doesn't
// support generic methods.
func BulkheadExecute[T any](ctx context.Context, b *Bulkhead, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if err := b.acquire(ctx); err != nil {
		return zero, err
	}
	defer b.release()
	return fn(ctx)
}
