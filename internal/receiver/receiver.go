// Package receiver is a deliberately unreliable webhook consumer used for
// testing hookshot. It fails a configurable fraction of requests and stalls
// on others, and it shows the receiving side of at-least-once delivery: it
// dedupes on the Idempotency-Key header so that its "application logic" runs
// exactly once per event, however many times the event arrives.
package receiver

import (
	"encoding/json"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/c-tonneslan/hookshot/internal/signing"
)

type Config struct {
	FailRate      float64       // fraction of requests answered with 500, before processing
	StallRate     float64       // fraction of requests that are processed, then stall before answering
	StallDuration time.Duration // how long a stall lasts (set it past hookshot's attempt timeout)
	Secret        string        // if set, requests with a bad signature are rejected with 401
}

type Stats struct {
	Received     int64 `json:"received"`      // every request that reached the handler
	Processed    int64 `json:"processed"`     // distinct idempotency keys whose logic ran
	Duplicates   int64 `json:"duplicates"`    // redeliveries of an already-processed key
	Failed       int64 `json:"failed"`        // injected 500s
	Stalled      int64 `json:"stalled"`       // injected stalls
	BadSignature int64 `json:"bad_signature"` // rejected signatures
}

type Receiver struct {
	cfg Config

	mu    sync.Mutex
	seen  map[string]int // idempotency key -> times received after first processing
	stats Stats
}

func New(cfg Config) *Receiver {
	return &Receiver{cfg: cfg, seen: make(map[string]int)}
}

func (rc *Receiver) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet && r.URL.Path == "/stats" {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(rc.Stats())
		return
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	key := r.Header.Get("Idempotency-Key")

	rc.mu.Lock()
	rc.stats.Received++
	rc.mu.Unlock()

	if rc.cfg.Secret != "" {
		if err := signing.Verify(rc.cfg.Secret, r.Header.Get(signing.Header), body, time.Now(), 5*time.Minute); err != nil {
			rc.count(func(s *Stats) { s.BadSignature++ })
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
	}

	if rand.Float64() < rc.cfg.FailRate {
		rc.count(func(s *Stats) { s.Failed++ })
		http.Error(w, "injected failure", http.StatusInternalServerError)
		return
	}

	// The "application logic": record the key once. A duplicate is
	// acknowledged with 200 so the sender stops retrying, but isn't processed
	// again.
	rc.mu.Lock()
	if _, dup := rc.seen[key]; dup {
		rc.seen[key]++
		rc.stats.Duplicates++
	} else {
		rc.seen[key] = 0
		rc.stats.Processed++
	}
	rc.mu.Unlock()

	if rand.Float64() < rc.cfg.StallRate {
		// Processed, but the ack arrives too late: hookshot times out and
		// retries, and the retry shows up here as a duplicate.
		rc.count(func(s *Stats) { s.Stalled++ })
		select {
		case <-time.After(rc.cfg.StallDuration):
		case <-r.Context().Done():
			return
		}
	}
	w.WriteHeader(http.StatusOK)
}

func (rc *Receiver) count(f func(*Stats)) {
	rc.mu.Lock()
	f(&rc.stats)
	rc.mu.Unlock()
}

func (rc *Receiver) Stats() Stats {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	return rc.stats
}

// Processed reports whether the key's logic has run.
func (rc *Receiver) Processed(key string) bool {
	rc.mu.Lock()
	defer rc.mu.Unlock()
	_, ok := rc.seen[key]
	return ok
}
