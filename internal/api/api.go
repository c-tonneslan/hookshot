// Package api is the HTTP interface: register endpoints, publish events,
// inspect and replay deliveries, plus health, readiness, and metrics.
package api

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/c-tonneslan/hookshot/internal/metrics"
	"github.com/c-tonneslan/hookshot/internal/store"
)

const maxBodyBytes = 1 << 20 // 1 MiB

type Server struct {
	store    *store.Store
	metrics  *metrics.Metrics
	log      *slog.Logger
	apiKey   string // empty disables auth
	draining atomic.Bool
}

func New(s *store.Store, m *metrics.Metrics, log *slog.Logger, apiKey string) *Server {
	return &Server{store: s, metrics: m, log: log, apiKey: apiKey}
}

// SetDraining makes /readyz fail so a load balancer stops sending traffic
// while the process shuts down.
func (s *Server) SetDraining() { s.draining.Store(true) }

// Handler returns the full route table. metricsHandler is mounted at /metrics.
func (s *Server) Handler(metricsHandler http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("POST /v1/endpoints", s.auth(http.HandlerFunc(s.createEndpoint)))
	mux.Handle("POST /v1/events", s.auth(http.HandlerFunc(s.createEvent)))
	mux.Handle("GET /v1/deliveries/{id}", s.auth(http.HandlerFunc(s.getDelivery)))
	mux.Handle("POST /v1/deliveries/{id}/replay", s.auth(http.HandlerFunc(s.replayDelivery)))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /readyz", s.ready)
	mux.Handle("GET /metrics", metricsHandler)
	return mux
}

func (s *Server) auth(next http.Handler) http.Handler {
	if s.apiKey == "" {
		return next
	}
	want := []byte("Bearer " + s.apiKey)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), want) != 1 {
			writeError(w, http.StatusUnauthorized, "missing or invalid API key")
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		writeError(w, http.StatusServiceUnavailable, "shutting down")
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	w.WriteHeader(http.StatusOK)
}

type createEndpointRequest struct {
	URL            string   `json:"url"`
	Secret         string   `json:"secret"`
	EventTypes     []string `json:"event_types"`
	MaxConcurrency int      `json:"max_concurrency"`
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var req createEndpointRequest
	if !decode(w, r, &req) {
		return
	}
	u, err := url.Parse(req.URL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		writeError(w, http.StatusBadRequest, "url must be an absolute http or https URL")
		return
	}
	if req.MaxConcurrency == 0 {
		req.MaxConcurrency = 4
	}
	if req.MaxConcurrency < 1 || req.MaxConcurrency > 1000 {
		writeError(w, http.StatusBadRequest, "max_concurrency must be between 1 and 1000")
		return
	}
	if req.Secret == "" {
		req.Secret = randomSecret()
	}

	ep, err := s.store.CreateEndpoint(r.Context(), store.Endpoint{
		URL: req.URL, Secret: req.Secret, EventTypes: req.EventTypes, MaxConcurrency: req.MaxConcurrency,
	})
	if err != nil {
		s.internalError(w, "create endpoint", err)
		return
	}
	// The secret is returned once, here, so the caller can configure
	// signature verification on their side.
	writeJSON(w, http.StatusCreated, ep)
}

type createEventRequest struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

func (s *Server) createEvent(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if key == "" || len(key) > 255 {
		writeError(w, http.StatusBadRequest, "Idempotency-Key header is required (max 255 chars)")
		return
	}
	var req createEventRequest
	if !decode(w, r, &req) {
		return
	}
	if req.Type == "" {
		writeError(w, http.StatusBadRequest, "type is required")
		return
	}
	if len(req.Payload) == 0 || string(req.Payload) == "null" {
		writeError(w, http.StatusBadRequest, "payload is required")
		return
	}

	ev, created, err := s.store.EnqueueEvent(r.Context(), key, req.Type, req.Payload)
	if err != nil {
		s.internalError(w, "enqueue event", err)
		return
	}
	if !created {
		// Same key seen before: the original event stands and nothing new is
		// enqueued. 200 rather than 202 lets the client tell the difference.
		writeJSON(w, http.StatusOK, ev)
		return
	}
	s.metrics.EventsEnqueued.Inc()
	writeJSON(w, http.StatusAccepted, ev)
}

func (s *Server) getDelivery(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	d, err := s.store.GetDelivery(r.Context(), id)
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, "delivery not found")
		return
	}
	if err != nil {
		s.internalError(w, "get delivery", err)
		return
	}
	writeJSON(w, http.StatusOK, d)
}

func (s *Server) replayDelivery(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	switch err := s.store.Replay(r.Context(), id); {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "delivery not found")
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, "only succeeded or dead deliveries can be replayed")
	case err != nil:
		s.internalError(w, "replay delivery", err)
	default:
		writeJSON(w, http.StatusAccepted, map[string]any{"id": id, "status": store.StatusPending})
	}
}

func (s *Server) internalError(w http.ResponseWriter, op string, err error) {
	s.log.Error(op, "err", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBodyBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+strings.TrimPrefix(err.Error(), "json: "))
		return false
	}
	return true
}

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid delivery id")
		return 0, false
	}
	return id, true
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func randomSecret() string {
	b := make([]byte, 24)
	_, _ = rand.Read(b) // crypto/rand.Read never returns an error
	return "whsec_" + hex.EncodeToString(b)
}
