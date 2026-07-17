// Command server runs the resilient gateway demo: an HTTP API in front of
// a simulated, controllably-flaky downstream dependency, protected by the
// full resilience stack (bulkhead, circuit breaker, retry, timeout,
// cache fallback).
package main

import (
	"log/slog"
	"net/http"
	"os"
	"time"

	"resilient-gateway-go/internal/api"
	"resilient-gateway-go/internal/resilience"
	"resilient-gateway-go/internal/services"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	downstream := services.NewFlakyDownstreamService()

	client := services.NewResilientClient(services.ResilientClientConfig{
		Name:    "product-service",
		Timeout: 800 * time.Millisecond,
		Retry: resilience.RetryConfig{
			Retries:   2,
			BaseDelay: 100 * time.Millisecond,
			MaxDelay:  800 * time.Millisecond,
		},
		Circuit: resilience.CircuitBreakerConfig{
			Name:               "product-service",
			FailureThreshold:   0.5,
			MinimumRequests:    8,
			RollingWindowSize:  20,
			BaseResetTimeout:   4 * time.Second,
			MaxResetTimeout:    30 * time.Second,
			HalfOpenTrialCalls: 3,
		},
		Bulkhead: resilience.BulkheadConfig{
			Name:          "product-service",
			MaxConcurrent: 5,
			MaxQueue:      10,
		},
	}, downstream.FetchProduct, logger)

	// Log every circuit breaker state transition for visibility while
	// running the demo.
	client.CircuitBreaker().OnEvent = func(event string, snap resilience.Snapshot) {
		logger.Info("circuit state change", "event", event, "state", snap.State, "failureRate", snap.FailureRate)
	}

	// Warm the fallback cache so the demo has something to degrade to.
	client.SeedCache("product:1", services.Product{ID: "1", Name: "Product 1", Price: 19.99, Source: "seed-cache"})

	srv := api.NewServer(client, downstream, logger)

	addr := ":3000"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}

	logger.Info("resilient-gateway listening", "addr", addr)
	logger.Info("try", "cmd", "curl localhost"+addr+"/api/products/1")
	logger.Info("try", "cmd", `curl -X POST localhost`+addr+`/admin/mode -H "content-type: application/json" -d '{"mode":"down"}'`)

	if err := http.ListenAndServe(addr, srv); err != nil {
		logger.Error("server failed", "error", err)
		os.Exit(1)
	}
}
