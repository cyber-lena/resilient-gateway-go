// Package api exposes the resilient gateway over HTTP: the business
// endpoint, a /health endpoint for observability, and /admin/mode to
// simulate downstream failure modes for demo/testing purposes.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"

	"resilient-gateway-go/internal/services"
)

// Server wires the ResilientClient and the simulated downstream service
// into an http.Handler.
type Server struct {
	mux        *http.ServeMux
	client     *services.ResilientClient
	downstream *services.FlakyDownstreamService
	logger     *slog.Logger
}

// NewServer builds a Server with all routes registered.
func NewServer(client *services.ResilientClient, downstream *services.FlakyDownstreamService, logger *slog.Logger) *Server {
	s := &Server{
		mux:        http.NewServeMux(),
		client:     client,
		downstream: downstream,
		logger:     logger,
	}
	s.routes()
	return s
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /api/products/{id}", s.handleGetProduct)
	s.mux.HandleFunc("GET /health", s.handleHealth)
	s.mux.HandleFunc("POST /admin/mode", s.handleSetMode)
	s.mux.HandleFunc("GET /admin/mode", s.handleGetMode)
}

// ServeHTTP makes Server itself an http.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) handleGetProduct(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")

	result, err := s.client.Execute(r.Context(), "product:"+id, id)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error":  "Service temporarily unavailable",
			"detail": err.Error(),
		})
		return
	}

	w.Header().Set("X-Data-Source", result.Source)
	w.Header().Set("X-Degraded", boolStr(result.Degraded))
	writeJSON(w, http.StatusOK, result)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	snap := s.client.Health()
	healthy := snap.Circuit.State != "OPEN"

	status := http.StatusOK
	statusText := "ok"
	if !healthy {
		status = http.StatusServiceUnavailable
		statusText = "degraded"
	}

	writeJSON(w, status, map[string]any{
		"status":       statusText,
		"circuit":      snap.Circuit,
		"bulkhead":     snap.Bulkhead,
		"cacheEntries": snap.CacheEntries,
	})
}

type modeRequest struct {
	Mode string `json:"mode"`
}

var validModes = map[string]bool{
	"healthy":    true,
	"slow":       true,
	"flaky":      true,
	"down":       true,
	"recovering": true,
}

func (s *Server) handleSetMode(w http.ResponseWriter, r *http.Request) {
	var req modeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	if !validModes[req.Mode] {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "mode must be one of healthy, slow, flaky, down, recovering",
		})
		return
	}

	s.downstream.SetMode(services.Mode(req.Mode))
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "mode": req.Mode})
}

func (s *Server) handleGetMode(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"mode": string(s.downstream.Mode())})
}

func boolStr(b bool) string {
	if b {
		return "true"
	}
	return "false"
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
