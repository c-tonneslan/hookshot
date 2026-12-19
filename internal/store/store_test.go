package store_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/testdb"
)

var breaker = store.BreakerPolicy{Threshold: 3, Cooldown: time.Hour}

func setup(t *testing.T) (*store.Store, *pgxpool.Pool) {
	t.Helper()
	pool, _ := testdb.New(t)
	return store.New(pool), pool
}

func mustEndpoint(t *testing.T, s *store.Store, maxConc int, types ...string) store.Endpoint {
	t.Helper()
	ep, err := s.CreateEndpoint(context.Background(), store.Endpoint{
		URL: "http://example.invalid/hook", Secret: "s", EventTypes: types, MaxConcurrency: maxConc,
	})
	if err != nil {
		t.Fatal(err)
	}
	return ep
}

func mustEnqueue(t *testing.T, s *store.Store, key string) store.Event {
	t.Helper()
	ev, _, err := s.EnqueueEvent(context.Background(), key, "order.created", []byte(`{"n":1}`))
	if err != nil {
		t.Fatal(err)
	}
	return ev
}

func mustClaim(t *testing.T, s *store.Store) *store.Job {
	t.Helper()
	job, err := s.Claim(context.Background(), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if job == nil {
		t.Fatal("expected a job, got none")
	}
	return job
}

func TestEnqueueIsIdempotent(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	mustEndpoint(t, s, 4)
	mustEndpoint(t, s, 4)

	first, created, err := s.EnqueueEvent(ctx, "key-1", "order.created", []byte(`{"n":1}`))
	if err != nil || !created {
		t.Fatalf("first enqueue: created=%v err=%v", created, err)
	}
	if len(first.DeliveryIDs) != 2 {
		t.Fatalf("expected 2 deliveries (one per endpoint), got %d", len(first.DeliveryIDs))
	}

	again, created, err := s.EnqueueEvent(ctx, "key-1", "order.created", []byte(`{"n":2}`))
	if err != nil || created {
		t.Fatalf("duplicate enqueue: created=%v err=%v", created, err)
	}
	if again.ID != first.ID || len(again.DeliveryIDs) != 2 {
		t.Fatalf("duplicate returned %+v, want original %+v", again, first)
	}
}

func TestEnqueueRespectsEventTypeFilter(t *testing.T) {
	s, _ := setup(t)
	mustEndpoint(t, s, 4, "invoice.paid")
	all := mustEndpoint(t, s, 4)

	ev := mustEnqueue(t, s, "k")
	if len(ev.DeliveryIDs) != 1 {
		t.Fatalf("expected only the catch-all endpoint to subscribe, got %d deliveries", len(ev.DeliveryIDs))
	}
	d, err := s.GetDelivery(context.Background(), ev.DeliveryIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if d.EndpointID != all.ID {
		t.Fatalf("delivery went to endpoint %d, want %d", d.EndpointID, all.ID)
	}
}

func TestClaimCompleteSuccess(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	mustEndpoint(t, s, 4)
	ev := mustEnqueue(t, s, "k")

	job := mustClaim(t, s)
	if job.Attempt != 1 || job.IdempotencyKey != "k" || string(job.Payload) != `{"n": 1}` {
		t.Fatalf("unexpected job %+v (payload %s)", job, job.Payload)
	}
	if again, _ := s.Claim(ctx, time.Minute); again != nil {
		t.Fatal("an in-flight delivery must not be claimed twice")
	}

	_, err := s.Complete(ctx, job, store.Result{Success: true, StatusCode: 200, StartedAt: time.Now()}, breaker)
	if err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDelivery(ctx, ev.DeliveryIDs[0])
	if d.Status != store.StatusSucceeded || d.CompletedAt == nil || len(d.AttemptLog) != 1 {
		t.Fatalf("unexpected delivery after success: %+v", d)
	}
}

func TestFailureSchedulesRetryThenDeadLetters(t *testing.T) {
	s, pool := setup(t)
	ctx := context.Background()
	mustEndpoint(t, s, 4)
	ev := mustEnqueue(t, s, "k")

	job := mustClaim(t, s)
	retryAt := time.Now().Add(time.Hour)
	if _, err := s.Complete(ctx, job, store.Result{StatusCode: 503, Error: "HTTP 503", StartedAt: time.Now(), RetryAt: retryAt}, breaker); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDelivery(ctx, ev.DeliveryIDs[0])
	if d.Status != store.StatusPending || d.Attempts != 1 || d.NextAttemptAt.Before(retryAt.Add(-time.Second)) {
		t.Fatalf("expected pending retry in an hour, got %+v", d)
	}
	if j, _ := s.Claim(ctx, time.Minute); j != nil {
		t.Fatal("a delivery must not be claimed before next_attempt_at")
	}

	// Make it due again and fail it terminally.
	if err := s.Replay(ctx, d.ID); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("replay of pending delivery: got %v, want ErrConflict", err)
	}
	forceDue(t, pool, d.ID)
	job = mustClaim(t, s)
	if job.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2", job.Attempt)
	}
	if _, err := s.Complete(ctx, job, store.Result{Error: "boom", StartedAt: time.Now(), Dead: true}, breaker); err != nil {
		t.Fatal(err)
	}
	d, _ = s.GetDelivery(ctx, d.ID)
	if d.Status != store.StatusDead || len(d.AttemptLog) != 2 {
		t.Fatalf("expected dead with 2 attempts logged, got %+v", d)
	}

	// Replay gives it a fresh budget.
	if err := s.Replay(ctx, d.ID); err != nil {
		t.Fatal(err)
	}
	job = mustClaim(t, s)
	if job.Attempt != 1 {
		t.Fatalf("after replay attempt = %d, want 1", job.Attempt)
	}
}

func TestExpiredLeaseIsReclaimedAndStaleResultRejected(t *testing.T) {
	s, pool := setup(t)
	ctx := context.Background()
	mustEndpoint(t, s, 1)
	ev := mustEnqueue(t, s, "k")

	// Worker A claims, then "hangs" past its lease.
	stale, err := s.Claim(ctx, 50*time.Millisecond)
	if err != nil || stale == nil {
		t.Fatalf("claim: %v %v", stale, err)
	}
	time.Sleep(100 * time.Millisecond)

	n, err := s.ReapExpired(ctx, 10)
	if err != nil || n != 1 {
		t.Fatalf("ReapExpired = %d, %v; want 1", n, err)
	}

	// The slot was returned (max_concurrency is 1), so worker B can claim.
	fresh := mustClaim(t, s)
	if fresh.Attempt != 2 {
		t.Fatalf("reclaimed attempt = %d, want 2 (the crashed attempt counts)", fresh.Attempt)
	}

	// Worker A wakes up and tries to report. Its lease is gone.
	_, err = s.Complete(ctx, stale, store.Result{Success: true, StartedAt: time.Now()}, breaker)
	if !errors.Is(err, store.ErrLeaseLost) {
		t.Fatalf("stale Complete = %v, want ErrLeaseLost", err)
	}
	// B's completion is the one that counts.
	if _, err := s.Complete(ctx, fresh, store.Result{Success: true, StartedAt: time.Now()}, breaker); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDelivery(ctx, ev.DeliveryIDs[0])
	if d.Status != store.StatusSucceeded {
		t.Fatalf("status = %s", d.Status)
	}
	assertInFlight(t, pool, 0)
}

func TestReapDeadLettersWhenOutOfAttempts(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	mustEndpoint(t, s, 1)
	ev := mustEnqueue(t, s, "k")

	if _, err := s.Claim(ctx, time.Millisecond); err != nil {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond)
	if _, err := s.ReapExpired(ctx, 1); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GetDelivery(ctx, ev.DeliveryIDs[0])
	if d.Status != store.StatusDead {
		t.Fatalf("status = %s, want dead", d.Status)
	}
}

func TestPerEndpointConcurrencyLimitIsStrict(t *testing.T) {
	s, pool := setup(t)
	ctx := context.Background()
	limited := mustEndpoint(t, s, 3)
	for i := range 20 {
		mustEnqueue(t, s, "k"+string(rune('a'+i)))
	}

	// 20 goroutines race to claim. Exactly 3 may win.
	var wg sync.WaitGroup
	var mu sync.Mutex
	claimed := 0
	for range 20 {
		wg.Go(func() {
			job, err := s.Claim(ctx, time.Minute)
			if err != nil {
				t.Error(err)
				return
			}
			if job != nil {
				mu.Lock()
				claimed++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if claimed != 3 {
		t.Fatalf("claimed %d deliveries concurrently, want exactly 3", claimed)
	}
	var inFlight int
	if err := pool.QueryRow(ctx, `SELECT in_flight FROM endpoint_state WHERE endpoint_id = $1`, limited.ID).Scan(&inFlight); err != nil {
		t.Fatal(err)
	}
	if inFlight != 3 {
		t.Fatalf("endpoint_state.in_flight = %d, want 3", inFlight)
	}
}

func TestCircuitBreakerOpensAndResets(t *testing.T) {
	s, pool := setup(t)
	ctx := context.Background()
	ep := mustEndpoint(t, s, 10)
	for _, k := range []string{"a", "b", "c", "d"} {
		mustEnqueue(t, s, k)
	}

	fail := store.Result{Error: "down", StartedAt: time.Now(), RetryAt: time.Now().Add(time.Hour)}
	for i := 1; i <= breaker.Threshold; i++ {
		job := mustClaim(t, s)
		c, err := s.Complete(ctx, job, fail, breaker)
		if err != nil {
			t.Fatal(err)
		}
		if wantOpen := i == breaker.Threshold; c.CircuitOpened != wantOpen {
			t.Fatalf("failure %d: CircuitOpened = %v, want %v", i, c.CircuitOpened, wantOpen)
		}
	}
	// Delivery "d" is due, but the circuit is open.
	if job, _ := s.Claim(ctx, time.Minute); job != nil {
		t.Fatal("claimed from an endpoint with an open circuit")
	}

	// Cooldown passes; the next attempt succeeds and closes the circuit.
	if _, err := pool.Exec(ctx, `UPDATE endpoint_state SET circuit_open_until = now() - interval '1s' WHERE endpoint_id = $1`, ep.ID); err != nil {
		t.Fatal(err)
	}
	job := mustClaim(t, s)
	if _, err := s.Complete(ctx, job, store.Result{Success: true, StartedAt: time.Now()}, breaker); err != nil {
		t.Fatal(err)
	}
	var failures int
	var openUntil *time.Time
	if err := pool.QueryRow(ctx, `SELECT consecutive_failures, circuit_open_until FROM endpoint_state WHERE endpoint_id = $1`, ep.ID).Scan(&failures, &openUntil); err != nil {
		t.Fatal(err)
	}
	if failures != 0 || openUntil != nil {
		t.Fatalf("after success: failures=%d open_until=%v, want reset", failures, openUntil)
	}
}

func TestQueueDepth(t *testing.T) {
	s, _ := setup(t)
	mustEndpoint(t, s, 4)
	mustEnqueue(t, s, "a")
	mustEnqueue(t, s, "b")
	mustClaim(t, s)
	depth, err := s.QueueDepth(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if depth[store.StatusPending] != 1 || depth[store.StatusInFlight] != 1 || depth[store.StatusDead] != 0 {
		t.Fatalf("depth = %v", depth)
	}
}

func forceDue(t *testing.T, pool *pgxpool.Pool, id int64) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), `UPDATE deliveries SET next_attempt_at = now() WHERE id = $1`, id); err != nil {
		t.Fatal(err)
	}
}

func assertInFlight(t *testing.T, pool *pgxpool.Pool, want int) {
	t.Helper()
	var got int
	if err := pool.QueryRow(context.Background(), `SELECT coalesce(sum(in_flight), 0) FROM endpoint_state`).Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("total endpoint_state.in_flight = %d, want %d", got, want)
	}
}

func TestWakeupsReachListener(t *testing.T) {
	s, _ := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	l, err := s.Listen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close(context.Background()) //nolint:errcheck // test cleanup

	// Quiet connection: Wait times out, pings, and reports no notification.
	if _, err := l.Wait(ctx, 50*time.Millisecond); !errors.Is(err, store.ErrNoNotification) {
		t.Fatalf("Wait on a quiet channel = %v, want ErrNoNotification", err)
	}

	go s.RunNotifier(ctx)

	// Enqueueing an event that has a delivery wakes listeners for "now".
	mustEndpoint(t, s, 4)
	mustEnqueue(t, s, "k1")
	at, err := l.Wait(ctx, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !at.IsZero() {
		t.Fatalf("enqueue wakeup due at %v, want now (zero time)", at)
	}

	// A wakeup for later carries its due time (rounded up to 10ms).
	later := time.Now().Add(time.Hour)
	s.Wake(later)
	at, err = l.Wait(ctx, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if at.Before(later.Truncate(time.Millisecond)) || at.Sub(later) > 100*time.Millisecond {
		t.Fatalf("future wakeup due at %v, want %v (rounded up to 10ms, plus clock offset)", at, later)
	}
}

func TestRetryAndReplayRequestWakeups(t *testing.T) {
	s, pool := setup(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	mustEndpoint(t, s, 4)
	ev := mustEnqueue(t, s, "k1")

	l, err := s.Listen(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close(context.Background()) //nolint:errcheck // test cleanup
	go s.RunNotifier(ctx)
	next := func() time.Time {
		t.Helper()
		at, err := l.Wait(ctx, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		return at
	}

	// A failed attempt scheduled for retry wakes listeners when it's due.
	// (Notifications from one batch arrive in order, so the enqueue's "now"
	// wakeup, if it's still pending, comes first.)
	retryAt := time.Now().Add(time.Minute)
	job := mustClaim(t, s)
	if _, err := s.Complete(ctx, job, store.Result{Error: "HTTP 500", StatusCode: 500, StartedAt: time.Now(), RetryAt: retryAt}, breaker); err != nil {
		t.Fatal(err)
	}
	at := next()
	if at.IsZero() {
		at = next()
	}
	if at.Before(retryAt.Truncate(time.Millisecond)) || at.Sub(retryAt) > 100*time.Millisecond {
		t.Fatalf("retry wakeup due at %v, want %v", at, retryAt)
	}

	// Succeed it (no wakeup), then replay it: that wakes listeners for now.
	forceDue(t, pool, ev.DeliveryIDs[0])
	job = mustClaim(t, s)
	if _, err := s.Complete(ctx, job, store.Result{Success: true, StatusCode: 200, StartedAt: time.Now()}, breaker); err != nil {
		t.Fatal(err)
	}
	if err := s.Replay(ctx, ev.DeliveryIDs[0]); err != nil {
		t.Fatal(err)
	}
	if at := next(); !at.IsZero() {
		t.Fatalf("replay wakeup due at %v, want now", at)
	}
}
