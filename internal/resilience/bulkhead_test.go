package resilience

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBulkhead_LimitsConcurrentExecutions(t *testing.T) {
	b := NewBulkhead(BulkheadConfig{Name: "test", MaxConcurrent: 2, MaxQueue: 0})

	var mu sync.Mutex
	concurrent, maxSeen := 0, 0

	task := func() {
		_, _ = BulkheadExecute(context.Background(), b, func(ctx context.Context) (string, error) {
			mu.Lock()
			concurrent++
			if concurrent > maxSeen {
				maxSeen = concurrent
			}
			mu.Unlock()

			time.Sleep(20 * time.Millisecond)

			mu.Lock()
			concurrent--
			mu.Unlock()
			return "done", nil
		})
	}

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			task()
		}()
	}
	wg.Wait()

	if maxSeen > 2 {
		t.Fatalf("expected at most 2 concurrent executions, saw %d", maxSeen)
	}
}

func TestBulkhead_RejectsCallsBeyondCapacityPlusQueue(t *testing.T) {
	b := NewBulkhead(BulkheadConfig{Name: "test", MaxConcurrent: 1, MaxQueue: 1})

	slow := func() error {
		_, err := BulkheadExecute(context.Background(), b, func(ctx context.Context) (string, error) {
			time.Sleep(50 * time.Millisecond)
			return "ok", nil
		})
		return err
	}

	start := make(chan struct{})
	results := make(chan error, 3)
	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results <- slow()
		}()
	}
	close(start)
	wg.Wait()
	close(results)

	rejected := 0
	for err := range results {
		if errors.Is(err, ErrBulkheadRejected) {
			rejected++
		}
	}
	// Exactly 1 of the 3 concurrent calls should be rejected: 1 runs
	// immediately (MaxConcurrent), 1 queues (MaxQueue), 1 is shed.
	if rejected != 1 {
		t.Fatalf("expected exactly 1 rejection, got %d", rejected)
	}
}

func TestBulkhead_SnapshotReflectsActivity(t *testing.T) {
	b := NewBulkhead(BulkheadConfig{Name: "test", MaxConcurrent: 5, MaxQueue: 5})
	release := make(chan struct{})
	started := make(chan struct{})

	go func() {
		_, _ = BulkheadExecute(context.Background(), b, func(ctx context.Context) (string, error) {
			close(started)
			<-release
			return "done", nil
		})
	}()

	<-started
	snap := b.Snapshot()
	if snap.Active != 1 {
		t.Fatalf("expected Active=1 while task in flight, got %d", snap.Active)
	}
	close(release)
}
