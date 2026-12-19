// Package chaos runs the real hookshot binary against a flaky receiver and
// kills worker processes with SIGKILL in the middle of deliveries. It checks
// that every event is still processed exactly once by the receiver's
// application logic (which dedupes on Idempotency-Key) and that nothing is
// lost or left stuck.
package chaos

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/c-tonneslan/hookshot/internal/receiver"
	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/testdb"
)

const (
	numEvents = 2000
	secret    = "chaos-secret"
)

var binPath string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "hookshot-chaos")
	if err != nil {
		panic(err)
	}
	binPath = filepath.Join(dir, "hookshot")
	build := exec.Command("go", "build", "-race", "-o", binPath, "../../cmd/hookshot")
	build.Stdout, build.Stderr = os.Stdout, os.Stderr
	if err := build.Run(); err != nil {
		panic(fmt.Sprintf("building hookshot: %v", err))
	}
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

// proc is one running hookshot process.
type proc struct {
	name string
	cmd  *exec.Cmd
	out  *syncBuffer
	done chan error
}

func startHookshot(t *testing.T, name, dbURL string) *proc {
	t.Helper()
	p := &proc{name: name, out: &syncBuffer{}, done: make(chan error, 1)}
	p.cmd = exec.Command(binPath)
	p.cmd.Env = append(os.Environ(),
		"DATABASE_URL="+dbURL,
		"ADDR="+freeAddr(t),
		"WORKERS=16",
		"ATTEMPT_TIMEOUT=500ms",
		"LEASE=2s",
		"REAP_INTERVAL=250ms",
		"POLL_INTERVAL=20ms",
		"BACKOFF_BASE=20ms",
		"BACKOFF_MAX=500ms",
		"MAX_ATTEMPTS=50",
		"BREAKER_THRESHOLD=8",
		"BREAKER_COOLDOWN=200ms",
		"SHUTDOWN_GRACE=10s",
		"LOG_LEVEL=warn",
	)
	p.cmd.Stdout, p.cmd.Stderr = p.out, p.out
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { p.done <- p.cmd.Wait() }()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		if t.Failed() {
			t.Logf("--- %s output ---\n%s", p.name, p.out.String())
		}
	})
	return p
}

func (p *proc) kill(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGKILL); err != nil {
		t.Fatal(err)
	}
	if err := <-p.done; err == nil {
		t.Fatalf("%s exited cleanly; expected it to be killed", p.name)
	}
}

// stop sends SIGTERM and requires a clean exit, which proves graceful
// shutdown works under load.
func (p *proc) stop(t *testing.T) {
	t.Helper()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-p.done:
		if err != nil {
			t.Fatalf("%s exited uncleanly after SIGTERM: %v\n%s", p.name, err, p.out.String())
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("%s did not exit within 20s of SIGTERM", p.name)
	}
}

func TestChaosNoLossUnderCrashes(t *testing.T) {
	if testing.Short() {
		t.Skip("chaos test skipped in -short mode")
	}
	db, dbURL := testdb.New(t)
	ctx := context.Background()
	st := store.New(db)

	// 30% of requests fail with 500. 5% are processed but the ack stalls past
	// hookshot's 500ms attempt timeout, which forces a duplicate delivery.
	rc := receiver.New(receiver.Config{
		FailRate: 0.30, StallRate: 0.05, StallDuration: 1500 * time.Millisecond, Secret: secret,
	})
	recvSrv := httptest.NewServer(rc)
	defer recvSrv.Close()

	if _, err := st.CreateEndpoint(ctx, store.Endpoint{URL: recvSrv.URL, Secret: secret, MaxConcurrency: 32}); err != nil {
		t.Fatal(err)
	}
	keys := make([]string, numEvents)
	for i := range keys {
		keys[i] = fmt.Sprintf("evt-%05d", i)
		if _, _, err := st.EnqueueEvent(ctx, keys[i], "chaos.test", fmt.Appendf(nil, `{"seq":%d}`, i)); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()

	// Phase 1: a single worker process. Kill it once a quarter of events are
	// processed. Because it is the only worker, every in_flight row at that
	// moment is an orphaned lease that only the reaper can recover.
	a := startHookshot(t, "A", dbURL)
	waitUntil(t, 60*time.Second, func() bool { return rc.Stats().Processed >= numEvents/4 })
	a.kill(t)
	orphaned := countInFlight(t, db)
	t.Logf("phase 1: SIGKILLed process A with %d deliveries in flight (processed so far: %d)", orphaned, rc.Stats().Processed)
	if orphaned == 0 {
		t.Fatal("expected deliveries to be in flight at the moment of the kill")
	}

	// Phase 2: two processes compete for the queue (SKIP LOCKED across
	// processes) and pick up A's orphans once their leases expire. Kill B at
	// 60%.
	b := startHookshot(t, "B", dbURL)
	c := startHookshot(t, "C", dbURL)
	waitUntil(t, 60*time.Second, func() bool { return rc.Stats().Processed >= numEvents*6/10 })
	b.kill(t)
	t.Logf("phase 2: SIGKILLed process B with %d deliveries in flight across B and C", countInFlight(t, db))

	// Phase 3: C and a restarted B' finish the job.
	b2 := startHookshot(t, "B'", dbURL)
	waitUntil(t, 120*time.Second, func() bool {
		var open int
		if err := db.QueryRow(ctx, `SELECT count(*) FROM deliveries WHERE status <> 'succeeded'`).Scan(&open); err != nil {
			t.Fatal(err)
		}
		return open == 0
	})
	elapsed := time.Since(start)
	b2.stop(t)
	c.stop(t)

	// Every event reached the receiver's logic exactly once.
	stats := rc.Stats()
	for _, k := range keys {
		if !rc.Processed(k) {
			t.Errorf("event %s was never processed", k)
		}
	}
	if stats.Processed != numEvents {
		t.Errorf("receiver processed %d distinct events, want %d", stats.Processed, numEvents)
	}
	if stats.BadSignature != 0 {
		t.Errorf("%d requests had bad signatures", stats.BadSignature)
	}

	// The queue is fully drained and consistent.
	var dead, inFlightSlots, attemptsSpent, attemptsLogged, reclaimed int
	q := `SELECT
		(SELECT count(*) FROM deliveries WHERE status = 'dead'),
		(SELECT coalesce(sum(in_flight), 0) FROM endpoint_state),
		(SELECT sum(attempts) FROM deliveries),
		(SELECT count(*) FROM delivery_attempts),
		(SELECT count(DISTINCT d.id) FROM deliveries d
		   WHERE d.attempts > (SELECT count(*) FROM delivery_attempts a WHERE a.delivery_id = d.id))`
	if err := db.QueryRow(ctx, q).Scan(&dead, &inFlightSlots, &attemptsSpent, &attemptsLogged, &reclaimed); err != nil {
		t.Fatal(err)
	}
	if dead != 0 {
		t.Errorf("%d deliveries dead-lettered", dead)
	}
	if inFlightSlots != 0 {
		t.Errorf("endpoint in_flight counter is %d after drain, want 0 (slot leak)", inFlightSlots)
	}
	if reclaimed == 0 {
		t.Error("expected at least one delivery to be recovered from a killed worker")
	}

	t.Logf("RESULT events=%d processed_exactly_once=%d received=%d duplicates_absorbed=%d "+
		"injected_500s=%d injected_stalls=%d attempts=%d crashed_attempts=%d deliveries_recovered_from_killed_workers=%d "+
		"dead=%d elapsed=%s",
		numEvents, stats.Processed, stats.Received, stats.Duplicates, stats.Failed, stats.Stalled,
		attemptsSpent, attemptsSpent-attemptsLogged, reclaimed, dead, elapsed.Round(time.Millisecond))
}

func countInFlight(t *testing.T, db *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := db.QueryRow(context.Background(), `SELECT count(*) FROM deliveries WHERE status = 'in_flight'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("condition not met within %s", timeout)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// syncBuffer is a bytes.Buffer safe for concurrent writes from a subprocess's
// stdout and stderr.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
