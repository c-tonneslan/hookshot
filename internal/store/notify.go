package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
)

// Wakeups
//
// Idle workers block until something tells them there may be work, instead of
// each polling the queue. The signal is a Postgres NOTIFY on a channel named
// after the current schema ("hookshot:public"), so every hookshot process
// connected to the same queue hears it, and separate schemas (including the
// per-test schemas) don't wake each other.
//
// A notification's payload is "<due>,<sent>". <due> is empty when work is
// claimable now (an event was enqueued, a delivery was replayed, an expired
// lease was requeued), or a Unix time in milliseconds when it becomes
// claimable (a retry is scheduled, or a circuit breaker opened). Listeners arm
// a timer for it.
//
// Claims compare next_attempt_at with the database's clock, not the worker's,
// so a due time is a database time. <sent> is the database's clock when the
// notification was sent, which lets a listener translate <due> into its own
// clock: firing at due + (received - sent) never fires before Postgres
// considers the row due, however far the two clocks have drifted (it's late
// by the notification's transit time, a millisecond or so). Without this, a
// host clock running a few ms ahead of the database's made a retry wake find
// nothing and wait for the fallback poll.
//
// NOTIFY is only a hint. It's sent after the change commits, from a separate
// statement, so a crash in between, a dropped listener connection, or a full
// buffer can lose one. Workers therefore still poll as a fallback; see the
// worker package.

// channelPrefix plus the schema name is the LISTEN/NOTIFY channel.
const channelPrefix = "hookshot:"

// maxPendingWakeups bounds how many distinct future wake times are held while
// waiting to be sent. Beyond that they're dropped; the fallback poll covers
// them.
const maxPendingWakeups = 1024

// notifier coalesces wakeup requests and sends them in batches from one
// goroutine (RunNotifier). It is deliberately not part of the enqueue
// transaction: Postgres serializes the commits of all transactions that
// NOTIFY, so notifying inside every enqueue would put a global lock on the
// hot path. A single sender holding at most one NOTIFY in flight, coalescing
// everything that arrived meanwhile, costs one cheap statement per burst.
type notifier struct {
	mu    sync.Mutex
	now   bool
	later map[int64]struct{} // unix ms
	kick  chan struct{}
}

func newNotifier() *notifier {
	return &notifier{later: map[int64]struct{}{}, kick: make(chan struct{}, 1)}
}

// Wake asks listeners to wake a worker right away (at is zero), or once the
// database's clock reaches at. It never blocks and never fails; if
// RunNotifier isn't running, the request just waits (bounded) to be sent.
func (s *Store) Wake(at time.Time) {
	n := s.notifier
	n.mu.Lock()
	if at.IsZero() {
		n.now = true
	} else if len(n.later) < maxPendingWakeups {
		// Round up to 10ms so a burst of retries collapses into few messages.
		ms := (at.UnixMilli() + 9) / 10 * 10
		n.later[ms] = struct{}{}
	}
	n.mu.Unlock()
	select {
	case n.kick <- struct{}{}:
	default:
	}
}

func (n *notifier) take() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	var payloads []string
	if n.now {
		payloads = append(payloads, "")
		n.now = false
	}
	for ms := range n.later {
		payloads = append(payloads, strconv.FormatInt(ms, 10))
		delete(n.later, ms)
	}
	return payloads
}

// RunNotifier sends the wakeups requested with Wake until ctx is cancelled.
// Run one per process that writes to the queue.
func (s *Store) RunNotifier(ctx context.Context) {
	n := s.notifier
	for {
		select {
		case <-ctx.Done():
			// Best effort: flush what's pending so a clean shutdown doesn't
			// sit on a wakeup until someone's fallback poll.
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			_ = s.sendWakeups(flushCtx, n.take())
			cancel()
			return
		case <-n.kick:
		}
		if err := s.sendWakeups(ctx, n.take()); err != nil && ctx.Err() == nil {
			// Lost wakeups are covered by the fallback poll. Don't spin on a
			// database that is down.
			sleepCtx(ctx, 100*time.Millisecond)
		}
	}
}

func (s *Store) sendWakeups(ctx context.Context, payloads []string) error {
	if len(payloads) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx,
		`SELECT pg_notify($1 || current_schema(),
		                  p || ',' || (extract(epoch FROM clock_timestamp()) * 1000)::bigint)
		 FROM unnest($2::text[]) AS p`,
		channelPrefix, payloads)
	return err
}

// Listener holds a dedicated connection that LISTENs for wakeups. It is not
// safe for concurrent use.
type Listener struct {
	conn *pgx.Conn
}

// Listen takes a connection out of the pool, subscribes it to this schema's
// wakeup channel, and returns it. The caller must Close it. The connection's
// application_name is set to "hookshot-listener:<schema>" so it can be found
// in pg_stat_activity.
func (s *Store) Listen(ctx context.Context) (*Listener, error) {
	pc, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	// Hijack: this connection will block in WaitForNotification for long
	// stretches, so it must not count against (or be handed out by) the pool.
	conn := pc.Hijack()
	var schema string
	err = conn.QueryRow(ctx, `SELECT current_schema()`).Scan(&schema)
	if err == nil {
		_, err = conn.Exec(ctx, "LISTEN "+pgx.Identifier{channelPrefix + schema}.Sanitize())
	}
	if err == nil {
		_, err = conn.Exec(ctx, `SELECT set_config('application_name', $1, false)`, "hookshot-listener:"+schema)
	}
	if err != nil {
		_ = conn.Close(context.WithoutCancel(ctx))
		return nil, err
	}
	return &Listener{conn: conn}, nil
}

// ErrNoNotification is returned by Wait when the timeout passes quietly and
// the connection is still healthy.
var ErrNoNotification = errors.New("no notification")

// Wait blocks for the next wakeup and returns when it is due, by the local
// clock (the zero time means now). If nothing arrives within timeout, it pings the connection, so
// a silently dead connection is noticed, and returns ErrNoNotification if
// the ping succeeds. Any other error means the connection is unusable.
func (l *Listener) Wait(ctx context.Context, timeout time.Duration) (time.Time, error) {
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	n, err := l.conn.WaitForNotification(waitCtx)
	cancel()
	switch {
	case err == nil:
		return parseWakeup(n.Payload, time.Now()), nil
	case ctx.Err() != nil:
		return time.Time{}, ctx.Err()
	case errors.Is(err, context.DeadlineExceeded) && !l.conn.IsClosed():
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if err := l.conn.Ping(pingCtx); err != nil {
			return time.Time{}, fmt.Errorf("listener ping: %w", err)
		}
		return time.Time{}, ErrNoNotification
	default:
		return time.Time{}, err
	}
}

// Close closes the listener's connection.
func (l *Listener) Close(ctx context.Context) error { return l.conn.Close(ctx) }

// parseWakeup turns a "<due>,<sent>" payload into a local due time; see the
// comment at the top of this file.
func parseWakeup(payload string, received time.Time) time.Time {
	dueStr, sentStr, _ := strings.Cut(payload, ",")
	due, err := strconv.ParseInt(dueStr, 10, 64)
	if err != nil {
		return time.Time{} // empty or unrecognized: treat as "now"
	}
	at := time.UnixMilli(due)
	if sent, err := strconv.ParseInt(sentStr, 10, 64); err == nil {
		at = at.Add(received.Sub(time.UnixMilli(sent)))
	}
	return at
}

func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
