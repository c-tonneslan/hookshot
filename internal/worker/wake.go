package worker

import (
	"container/heap"
	"context"
	"errors"
	"time"

	"github.com/c-tonneslan/hookshot/internal/store"
)

// How idle workers find out about new work
//
// An idle worker blocks on p.wake, a channel with room for one token, instead
// of polling the queue. Three things put a token there:
//
//   - A Postgres notification (see store.Wake): an event was enqueued, a
//     delivery replayed, a lease reclaimed, or a retry or circuit cooldown
//     has come due. Notifications for a future time arm a timer.
//   - A worker that just claimed a job passes the token on, because there may
//     be more work. Under a burst this ramps the pool up one claim at a time;
//     the first worker that finds nothing stops the chain.
//   - The fallback poll: one wake per FallbackPollInterval per process while
//     notifications work, or one per PollInterval while they don't (listener
//     disabled, not yet connected, or reconnecting). This is what keeps
//     delivery correct when a notification is lost.
//
// Only one worker wakes per token, so a single event doesn't stampede every
// idle worker into a claim query.

const (
	listenWaitTimeout = 30 * time.Second // ping the listener connection after this much quiet
	listenBackoffMin  = 100 * time.Millisecond
	listenBackoffMax  = 5 * time.Second
	maxTimers         = 10_000 // future wakeups held; beyond this, the fallback poll covers them
)

// wakeOne lets one idle worker (if any) try a claim.
func (p *Pool) wakeOne() {
	select {
	case p.wake <- struct{}{}:
	default: // a token is already waiting
	}
}

// Listening reports whether the pool currently has a working LISTEN
// connection.
func (p *Pool) Listening() bool { return p.listening.Load() }

// listenLoop keeps a LISTEN connection open, reconnecting with backoff when it
// drops, and forwards each notification's due time to dispatch.
func (p *Pool) listenLoop(ctx context.Context) {
	backoff := listenBackoffMin
	for ctx.Err() == nil {
		connCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		l, err := p.store.Listen(connCtx)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				p.log.Warn("listen failed; falling back to polling", "err", err, "retry_in", backoff)
				sleep(ctx, backoff)
				backoff = min(backoff*2, listenBackoffMax)
			}
			continue
		}
		backoff = listenBackoffMin
		p.listening.Store(true)
		p.metrics.ListenerConnected.Set(1)
		p.log.Debug("listening for wakeups")
		p.notify(time.Time{}) // anything enqueued while we weren't listening

		err = p.receive(ctx, l)

		p.listening.Store(false)
		p.metrics.ListenerConnected.Set(0)
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		_ = l.Close(closeCtx)
		cancel()
		if ctx.Err() == nil {
			p.metrics.ListenerReconnects.Inc()
			p.log.Warn("listener connection lost; reconnecting", "err", err)
		}
	}
}

func (p *Pool) receive(ctx context.Context, l *store.Listener) error {
	for {
		at, err := l.Wait(ctx, listenWaitTimeout)
		if errors.Is(err, store.ErrNoNotification) {
			continue
		}
		if err != nil {
			return err
		}
		p.notify(at)
	}
}

// notify hands a due time to dispatch without blocking the listener. If
// dispatch is backed up, wake a worker now instead: an early wake costs one
// claim, and a missed future wake is covered by the fallback poll.
func (p *Pool) notify(at time.Time) {
	select {
	case p.notes <- at:
	default:
		p.wakeOne()
	}
}

// dispatch turns notifications, timers, and the fallback poll into worker
// wakeups.
func (p *Pool) dispatch(ctx context.Context) {
	tick := time.NewTicker(p.cfg.PollInterval)
	defer tick.Stop()
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	defer timer.Stop()

	var due timeHeap
	lastWake := time.Now()
	wake := func() {
		p.wakeOne()
		lastWake = time.Now()
	}
	for {
		var timerC <-chan time.Time
		if len(due) > 0 {
			timer.Reset(time.Until(due[0]))
			timerC = timer.C
		}
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			if !p.listening.Load() || time.Since(lastWake) >= p.cfg.FallbackPollInterval {
				wake()
			}
		case at := <-p.notes:
			switch {
			case !at.After(time.Now()):
				wake()
			case len(due) < maxTimers:
				heap.Push(&due, at)
			}
		case <-timerC:
			now := time.Now()
			for len(due) > 0 && !due[0].After(now) {
				heap.Pop(&due)
			}
			wake()
		}
	}
}

// timeHeap is a min-heap of times, for future wakeups.
type timeHeap []time.Time

func (h timeHeap) Len() int           { return len(h) }
func (h timeHeap) Less(i, j int) bool { return h[i].Before(h[j]) }
func (h timeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *timeHeap) Push(x any)        { *h = append(*h, x.(time.Time)) }
func (h *timeHeap) Pop() any {
	old := *h
	t := old[len(old)-1]
	*h = old[:len(old)-1]
	return t
}
