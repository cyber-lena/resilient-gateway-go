package api

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"resilient-gateway-go/internal/resilience"
	"resilient-gateway-go/internal/services"
)

// newTestServer builds a gateway with short, test-friendly timeouts so the
// integration tests run quickly.
func newTestServer() (*Server, *services.ResilientClient, *services.FlakyDownstreamService) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	downstream := services.NewFlakyDownstreamService()

	client := services.NewResilientClient(services.ResilientClientConfig{
		Name:    "product-service",
		Timeout: 800 * time.Millisecond,
		Retry: resilience.RetryConfig{
			Retries: 2, BaseDelay: 10 * time.Millisecond, MaxDelay: 100 * time.Millisecond,
		},
		Circuit: resilience.CircuitBreakerConfig{
			Name: "product-service", FailureThreshold: 0.5, MinimumRequests: 8,
			RollingWindowSize: 20, BaseResetTimeout: 300 * time.Millisecond,
			MaxResetTimeout: 2 * time.Second, HalfOpenTrialCalls: 3,
		},
		Bulkhead: resilience.BulkheadConfig{Name: "product-service", MaxConcurrent: 5, MaxQueue: 10},
	}, downstream.FetchProduct, logger)

	client.SeedCache("product:1", services.Product{ID: "1", Name: "Product 1", Price: 19.99, Source: "seed-cache"})

	return NewServer(client, downstream, logger), client, downstream
}

func doGet(srv *Server, path string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

func TestGateway_HealthyDownstreamReturnsLiveData(t *testing.T) {
	srv, _, downstream := newTestServer()
	downstream.SetMode(services.ModeHealthy)

	w := doGet(srv, "/api/products/1")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}

	var body services.Result
	if err := json.NewDecoder(w.Body).Decode(&body); err != nil {
		t.Fatalf("failed to decode body: %v", err)
	}
	if body.Degraded {
		t.Fatal("expected non-degraded response")
	}
	if body.Data.Source != "live" {
		t.Fatalf("expected source=live, got %s", body.Data.Source)
	}
}

func TestGateway_DownstreamDown_CircuitTripsAndDegradesGracefully(t *testing.T) {
	srv, client, downstream := newTestServer()
	downstream.SetMode(services.ModeDown)

	// Drive enough failing requests to cross the trip threshold.
	for i := 0; i < 10; i++ {
		doGet(srv, "/api/products/1")
	}

	if client.CircuitBreaker().State() != resilience.StateOpen {
		t.Fatalf("expected circuit OPEN, got %s", client.CircuitBreaker().State())
	}

	health := doGet(srv, "/health")
	if health.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /health to report 503 while circuit is open, got %d", health.Code)
	}

	// Once open, a request for a product we've seen before should degrade
	// to cache instead of erroring out to the client.
	w := doGet(srv, "/api/products/1")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 with degraded cached data, got %d", w.Code)
	}
	if w.Header().Get("X-Degraded") != "true" {
		t.Fatal("expected X-Degraded: true")
	}
	if w.Header().Get("X-Data-Source") != "cache" {
		t.Fatalf("expected X-Data-Source: cache, got %s", w.Header().Get("X-Data-Source"))
	}
}

func TestGateway_RecoversToClosedAfterDownstreamHeals(t *testing.T) {
	srv, client, downstream := newTestServer()
	downstream.SetMode(services.ModeDown)
	for i := 0; i < 10; i++ {
		doGet(srv, "/api/products/1")
	}
	if client.CircuitBreaker().State() != resilience.StateOpen {
		t.Fatalf("expected OPEN, got %s", client.CircuitBreaker().State())
	}

	downstream.SetMode(services.ModeHealthy)
	time.Sleep(350 * time.Millisecond) // past BaseResetTimeout

	for i := 0; i < 3; i++ {
		doGet(srv, "/api/products/1")
	}

	if client.CircuitBreaker().State() != resilience.StateClosed {
		t.Fatalf("expected CLOSED after recovery, got %s", client.CircuitBreaker().State())
	}
}

func TestAdminMode_SetAndGet(t *testing.T) {
	srv, _, downstream := newTestServer()

	body := bytes.NewBufferString(`{"mode":"down"}`)
	req := httptest.NewRequest(http.MethodPost, "/admin/mode", body)
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", w.Code)
	}
	if downstream.Mode() != services.ModeDown {
		t.Fatalf("expected mode=down, got %s", downstream.Mode())
	}

	getW := doGet(srv, "/admin/mode")
	var got map[string]string
	json.NewDecoder(getW.Body).Decode(&got)
	if got["mode"] != "down" {
		t.Fatalf("expected mode=down in GET response, got %v", got)
	}
}

func TestAdminMode_RejectsInvalidMode(t *testing.T) {
	srv, _, _ := newTestServer()

	body := bytes.NewBufferString(`{"mode":"nonsense"}`)
	req := httptest.NewRequest(http.MethodPost, "/admin/mode", body)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", w.Code)
	}
}
