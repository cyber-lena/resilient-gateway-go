package services

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"
)

// Product is the payload returned by the (simulated) downstream product
// service.
type Product struct {
	ID     string  `json:"id"`
	Name   string  `json:"name"`
	Price  float64 `json:"price"`
	Source string  `json:"source"`
}

// Mode selects the simulated failure behaviour of FlakyDownstreamService.
type Mode string

const (
	ModeHealthy    Mode = "healthy"
	ModeSlow       Mode = "slow"
	ModeFlaky      Mode = "flaky"
	ModeDown       Mode = "down"
	ModeRecovering Mode = "recovering"
)

// ErrDownstream is the sentinel wrapped by DownstreamError.
var ErrDownstream = errors.New("downstream error")

// DownstreamError represents a failure from the simulated downstream
// dependency.
type DownstreamError struct{ Msg string }

func (e *DownstreamError) Error() string { return e.Msg }
func (e *DownstreamError) Unwrap() error { return ErrDownstream }

// FlakyDownstreamService is a fake dependency you can push into different
// failure modes at runtime (via the /admin endpoint in cmd/server), so the
// resilience layer's behaviour is directly observable instead of
// theoretical.
//
// Modes:
//   - healthy:    fast, always succeeds
//   - slow:       succeeds but after a long delay (exercises timeouts)
//   - flaky:      fails ~60% of the time randomly (exercises retries)
//   - down:       always fails fast (exercises circuit breaker tripping)
//   - recovering: fails for the first few calls, then succeeds (exercises
//     the HALF_OPEN -> CLOSED transition)
type FlakyDownstreamService struct {
	mu                  sync.Mutex
	mode                Mode
	recoveringCalls     int
	recoveringThreshold int
}

// NewFlakyDownstreamService constructs a service starting in "healthy" mode.
func NewFlakyDownstreamService() *FlakyDownstreamService {
	return &FlakyDownstreamService{mode: ModeHealthy, recoveringThreshold: 5}
}

// SetMode switches the simulated failure mode and resets any
// mode-specific counters (e.g. the "recovering" call count).
func (s *FlakyDownstreamService) SetMode(m Mode) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.mode = m
	s.recoveringCalls = 0
}

// Mode returns the current simulated failure mode.
func (s *FlakyDownstreamService) Mode() Mode {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mode
}

// FetchProduct simulates fetching a product from a downstream dependency,
// behaving according to the currently configured Mode.
func (s *FlakyDownstreamService) FetchProduct(ctx context.Context, id string) (Product, error) {
	mode := s.Mode()

	switch mode {
	case ModeHealthy:
		if err := sleepCtx(ctx, jitter(20, 30)); err != nil {
			return Product{}, err
		}
		return Product{ID: id, Name: fmt.Sprintf("Product %s", id), Price: 19.99, Source: "live"}, nil

	case ModeSlow:
		if err := sleepCtx(ctx, jitter(3000, 1000)); err != nil {
			return Product{}, err
		}
		return Product{ID: id, Name: fmt.Sprintf("Product %s", id), Price: 19.99, Source: "live-slow"}, nil

	case ModeFlaky:
		if err := sleepCtx(ctx, jitter(30, 100)); err != nil {
			return Product{}, err
		}
		if rand.Float64() < 0.6 {
			return Product{}, &DownstreamError{Msg: "downstream returned 503"}
		}
		return Product{ID: id, Name: fmt.Sprintf("Product %s", id), Price: 19.99, Source: "live-flaky"}, nil

	case ModeDown:
		if err := sleepCtx(ctx, 10*time.Millisecond); err != nil {
			return Product{}, err
		}
		return Product{}, &DownstreamError{Msg: "downstream connection refused"}

	case ModeRecovering:
		s.mu.Lock()
		s.recoveringCalls++
		calls, threshold := s.recoveringCalls, s.recoveringThreshold
		s.mu.Unlock()

		if err := sleepCtx(ctx, 30*time.Millisecond); err != nil {
			return Product{}, err
		}
		if calls <= threshold {
			return Product{}, &DownstreamError{Msg: "downstream still recovering"}
		}
		return Product{ID: id, Name: fmt.Sprintf("Product %s", id), Price: 19.99, Source: "live-recovered"}, nil

	default:
		return Product{}, fmt.Errorf("unknown mode: %s", mode)
	}
}

func jitter(baseMs, spreadMs int) time.Duration {
	return time.Duration(baseMs+rand.Intn(spreadMs)) * time.Millisecond
}

// sleepCtx sleeps for d, or returns early with ctx.Err() if ctx is
// cancelled first — this is what lets a caller's timeout actually
// interrupt a "downstream call" in progress rather than just abandoning
// it after the fact.
func sleepCtx(ctx context.Context, d time.Duration) error {
	select {
	case <-time.After(d):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
