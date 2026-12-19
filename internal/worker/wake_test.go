package worker_test

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/worker"
)

// notifyOnlyConfig makes both polls so slow that, within a test, only a
// notification (or a timer armed by one) can get a delivery claimed.
func notifyOnlyConfig() worker.Config {
	cfg := testConfig()
	cfg.PollInterval = 30 * time.Second
	cfg.FallbackPollInterval = time.Minute
	return cfg
}

func waitUntil(t *testing.T, d time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// waitIdle waits until the pool is listening and its workers have had time to
// find the queue empty and go to sleep.
func waitIdle(t *testing.T, p *worker.Pool) {
	t.Helper()
	waitUntil(t, 5*time.Second, "listener to connect", p.Listening)
	time.Sleep(200 * time.Millisecond)
}

func okServer(t *testing.T, calls *atomic.Int32) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	t.Cleanup(srv.Close)
	return srv
}

func TestEnqueueNotificationWakesIdleWorker(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	p, s := newPool(t, notifyOnlyConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	waitIdle(t, p)

	start := time.Now()
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("idle delivery took %v; the notification should have woken a worker", took)
	}
}

func TestBurstAfterIdleIsFullyDelivered(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	p, s := newPool(t, notifyOnlyConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	waitIdle(t, p)

	// One notification covers many rows: the worker that wakes passes the
	// token on after each successful claim, so the whole burst drains
	// without any polling.
	var ids []int64
	for i := range 50 {
		ev, _, _ := s.EnqueueEvent(ctx, fmt.Sprint("burst-", i), "t", []byte(`{}`))
		ids = append(ids, ev.DeliveryIDs...)
	}
	for _, id := range ids {
		waitForStatus(t, s, id, store.StatusSucceeded)
	}
}

func TestRetryWakesWorkerWhenDue(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			http.Error(w, "later", http.StatusInternalServerError)
		}
	}))
	defer srv.Close()

	cfg := notifyOnlyConfig()
	cfg.Backoff = worker.Backoff{Base: 300 * time.Millisecond, Max: 300 * time.Millisecond}
	p, s := newPool(t, cfg)
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	waitIdle(t, p)

	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	d := waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
	gap := d.AttemptLog[1].StartedAt.Sub(d.AttemptLog[0].StartedAt)
	if gap < 150*time.Millisecond || gap > 2*time.Second {
		t.Fatalf("retry ran %v after the first attempt; want about the 150-300ms backoff", gap)
	}
}

func TestReplayNotificationWakesIdleWorker(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	p, s := newPool(t, notifyOnlyConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	waitIdle(t, p)
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
	time.Sleep(200 * time.Millisecond) // idle again

	if err := s.Replay(ctx, ev.DeliveryIDs[0]); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, "replayed delivery to arrive", func() bool { return calls.Load() == 2 })
}

// listenerPID returns the backend pid of the pool's LISTEN connection, or 0.
func listenerPID(t *testing.T, db *pgxpool.Pool) int32 {
	t.Helper()
	var pid int32
	err := db.QueryRow(context.Background(), `
		SELECT coalesce((SELECT pid FROM pg_stat_activity
		                 WHERE application_name = 'hookshot-listener:' || current_schema()), 0)`).Scan(&pid)
	if err != nil {
		t.Fatal(err)
	}
	return pid
}

func TestListenerReconnectsAfterConnectionLoss(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	p, s, db := newPoolDB(t, notifyOnlyConfig())
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	waitIdle(t, p)

	oldPID := listenerPID(t, db)
	if oldPID == 0 {
		t.Fatal("listener connection not found in pg_stat_activity")
	}
	if _, err := db.Exec(ctx, `SELECT pg_terminate_backend($1)`, oldPID); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 5*time.Second, "listener to reconnect", func() bool {
		pid := listenerPID(t, db)
		return pid != 0 && pid != oldPID && p.Listening()
	})
	time.Sleep(200 * time.Millisecond)

	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	start := time.Now()
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("delivery after reconnect took %v; notifications should be flowing again", took)
	}
}

func TestFallbackPollDeliversWhenNotificationsAreLost(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	cfg := testConfig()
	cfg.FallbackPollInterval = 200 * time.Millisecond
	p, s := newPool(t, cfg)
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	// Run the pool but not the store's notifier, so no NOTIFY is ever sent:
	// every wakeup is lost and only the fallback poll can find the work.
	ctx2, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { p.Run(ctx2); close(done) }()
	defer func() { cancel(); <-done }()
	waitIdle(t, p)

	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
}

func TestPollsWhenListenDisabled(t *testing.T) {
	var calls atomic.Int32
	srv := okServer(t, &calls)
	cfg := testConfig()
	cfg.DisableListen = true
	cfg.FallbackPollInterval = time.Minute // irrelevant: not listening means PollInterval applies
	p, s := newPool(t, cfg)
	ctx := context.Background()
	_, _ = s.CreateEndpoint(ctx, store.Endpoint{URL: srv.URL, Secret: "k", MaxConcurrency: 4})

	stop := runPool(p, s)
	defer stop()
	time.Sleep(200 * time.Millisecond)
	if p.Listening() {
		t.Fatal("listening although DisableListen is set")
	}
	ev, _, _ := s.EnqueueEvent(ctx, "k1", "t", []byte(`{}`))
	waitForStatus(t, s, ev.DeliveryIDs[0], store.StatusSucceeded)
}
