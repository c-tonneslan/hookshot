package worker_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/c-tonneslan/hookshot/internal/metrics"
	"github.com/c-tonneslan/hookshot/internal/signing"
	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/testdb"
	"github.com/c-tonneslan/hookshot/internal/worker"
)

func testConfig() worker.Config {
	return worker.Config{
		Concurrency:    4,
		AttemptTimeout: 2 * time.Second,
		Lease:          10 * time.Second,
		PollInterval:   20 * time.Millisecond,
		ReapInterval:   time.Second,
		MaxAttempts:    5,
		Backoff:        worker.Backoff{Base: 10 * time.Millisecond, Max: 50 * time.Millisecond},
		Breaker:        store.BreakerPolicy{Threshold: 100, Cooldown: time.Second},
	}
}

func newPool(t *testing.T, cfg worker.Config) (*worker.Pool, *store.Store) {
	t.Helper()
	p, s, _ := newPoolDB(t, cfg)
	return p, s
}

func newPoolDB(t *testing.T, cfg worker.Config) (*worker.Pool, *store.Store, *pgxpool.Pool) {
	t.Helper()
	db, _ := testdb.New(t)
	s := store.New(db)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	return worker.NewPool(s, cfg, metrics.New(prometheus.NewRegistry()), log), s, db
}

// runPool starts the pool and the store's wakeup notifier, as main does, and
// returns a function that stops both and waits.
func runPool(p *worker.Pool, s *store.Store) (stop func()) {
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Go(func() { p.Run(ctx) })
	wg.Go(func() { s.RunNotifier(ctx) })
	return func() { cancel(); wg.Wait() }
}

func waitForStatus(t *testing.T, s *store.Store, id int64, want string) store.Delivery {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		d, err := s.GetDelivery(context.Background(), id)
		if err != nil {
			t.Fatal(err)
		}
		if d.Status == want {
			return d
		}
		if time.Now().After(deadline) {
			t.Fatalf("delivery %d: status %q, want %q (%+v)", id, d.Status, want, d)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestDeliversSignedRequest(t *testing.T) {
	var gotSig, gotKey, gotBody atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		gotBody.Store(string(body))
		gotSig.Store(r.Header.Get(signing.Header))
		gotKey.Store(r.Header.Get("Idempotency-Key"))
	}))
	defer srv.Close()

	p, s := newPool(t, testConfig())
	ctx := context.Background()
	if _, err := s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "topsecret", MaxConcurrency: 2}); err != nil {
		t.Fatal(err)
	}
	ev, _, err := s.EnqueueEvent(ctx, "order-42", "order.created", []byte(`{"id":42}`))
	if err != nil {
		t.Fatal(err)
	}

	stop := runPool(p, s)
	defer stop()
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)

	body := gotBody.Load().(string)
	if err := signing.Verify("topsecret", gotSig.Load().(string), []byte(body), time.Now(), time.Minute); err != nil {
		t.Fatalf("receiver could not verify signature: %v", err)
	}
	if gotKey.Load() != "order-42" {
		t.Fatalf("Idempotency-Key = %v", gotKey.Load())
	}
}

func TestRetriesUntilSuccess(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) <= 2 {
			http.Error(w, "not yet", http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	p, s := newPool(t, testConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 1})
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))

	stop := runPool(p, s)
	defer stop()
	d := waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
	if d.Attempts != 3 || len(d.AttemptLog) != 3 {
		t.Fatalf("attempts = %d (log %d), want 3", d.Attempts, len(d.AttemptLog))
	}
	if code := d.AttemptLog[0].StatusCode; code == nil || *code != 503 {
		t.Fatalf("first attempt status = %v, want 503", code)
	}
}

func TestDeadLettersAfterMaxAttempts(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "nope", http.StatusInternalServerError)
	}))
	defer srv.Close()

	p, s := newPool(t, testConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 1})
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))

	stop := runPool(p, s)
	defer stop()
	d := waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusDead)
	if d.Attempts != 5 {
		t.Fatalf("attempts = %d, want 5", d.Attempts)
	}
}

func TestTimeoutIsAFailure(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select { // answer far too late
		case <-r.Context().Done():
		case <-time.After(3 * time.Second):
		}
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.AttemptTimeout = 100 * time.Millisecond
	cfg.MaxAttempts = 1
	p, s := newPool(t, cfg)
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 1})
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))

	stop := runPool(p, s)
	defer stop()
	d := waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusDead)
	if d.LastError == nil || d.AttemptLog[0].StatusCode != nil {
		t.Fatalf("expected a timeout error with no status code, got %+v", d)
	}
}

func TestRedirectIsNotFollowed(t *testing.T) {
	var followed atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { followed.Store(true) }))
	defer target.Close()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer srv.Close()

	cfg := testConfig()
	cfg.MaxAttempts = 1
	p, s := newPool(t, cfg)
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 1})
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))

	stop := runPool(p, s)
	defer stop()
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusDead)
	if followed.Load() {
		t.Fatal("redirect was followed")
	}
}

func TestGracefulShutdownDrainsInFlight(t *testing.T) {
	started := make(chan struct{}, 10)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		started <- struct{}{}
		time.Sleep(500 * time.Millisecond) // slow but within the attempt timeout
	}))
	defer srv.Close()

	p, s := newPool(t, testConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})
	var ids []int64
	for i := range 3 {
		ev, _, _ := s.EnqueueEvent(ctx, fmt.Sprint("k", i), "t", []byte(`{}`))
		ids = append(ids, ev.DeliveryIDs...)
	}

	stop := runPool(p, s)
	for range 3 {
		<-started
	}
	stop() // cancel while all three are mid-request; returns only after they finish

	for _, id := range ids {
		d, err := s.GetDelivery(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if d.Status != store.StatusSucceeded {
			t.Fatalf("delivery %d is %s after shutdown, want succeeded", id, d.Status)
		}
	}
}
