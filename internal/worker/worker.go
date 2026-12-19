// Package worker delivers queued webhooks.
//
// A Pool runs N goroutines. Each one loops: claim a delivery, POST it, record
// the result. There is no in-memory queue between the database and the
// workers, so a crash can never lose a job that was "handed off" in memory:
// every job is either pending in Postgres or leased to a live worker.
package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/c-tonneslan/hookshot/internal/metrics"
	"github.com/c-tonneslan/hookshot/internal/signing"
	"github.com/c-tonneslan/hookshot/internal/store"
)

type Config struct {
	Concurrency    int           // number of worker goroutines
	AttemptTimeout time.Duration // per HTTP attempt, including reading the response
	// Lease is how long a claimed job is reserved for its worker. It must be
	// comfortably longer than AttemptTimeout, or slow-but-alive workers will
	// have their jobs reclaimed and delivered twice.
	Lease time.Duration
	// Idle workers wait for a Postgres notification (see wake.go) and poll
	// only as a fallback: once per FallbackPollInterval per process while
	// notifications are working, to catch any that were lost, and once per
	// PollInterval while they aren't (DisableListen, or the LISTEN connection
	// is down and reconnecting).
	PollInterval         time.Duration
	FallbackPollInterval time.Duration // default 1s
	DisableListen        bool
	ReapInterval         time.Duration // how often to look for expired leases
	MaxAttempts          int           // after this many failed attempts, a delivery is dead
	Backoff              Backoff
	Breaker              store.BreakerPolicy
}

type Pool struct {
	store   *store.Store
	cfg     Config
	client  *http.Client
	log     *slog.Logger
	metrics *metrics.Metrics

	wake      chan struct{}  // one token lets one idle worker try a claim
	notes     chan time.Time // due times from the listener, for dispatch
	listening atomic.Bool
}

func NewPool(s *store.Store, cfg Config, m *metrics.Metrics, log *slog.Logger) *Pool {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConnsPerHost = cfg.Concurrency
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 100 * time.Millisecond
	}
	if cfg.FallbackPollInterval <= 0 {
		cfg.FallbackPollInterval = time.Second
	}
	return &Pool{
		wake:  make(chan struct{}, 1),
		notes: make(chan time.Time, 1024),
		store: s,
		cfg:   cfg,
		client: &http.Client{
			Transport: transport,
			// A redirect is treated as a failed delivery rather than followed:
			// following it would send the signed payload somewhere the endpoint
			// owner never registered.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log:     log,
		metrics: m,
	}
}

// Run starts the workers and the lease reaper, and blocks until ctx is
// cancelled and every in-flight attempt has finished and been recorded.
//
// Cancelling ctx is the graceful-shutdown signal: workers stop claiming new
// jobs, but an attempt that is already running is allowed to complete (it is
// bounded by AttemptTimeout), so shutdown drains instead of abandoning work.
func (p *Pool) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for i := range p.cfg.Concurrency {
		wg.Go(func() { p.workLoop(ctx, i) })
	}
	wg.Go(func() { p.reapLoop(ctx) })
	if p.cfg.Concurrency > 0 {
		wg.Go(func() { p.dispatch(ctx) })
		if !p.cfg.DisableListen {
			wg.Go(func() { p.listenLoop(ctx) })
		}
	}
	wg.Wait()
}

func (p *Pool) workLoop(ctx context.Context, id int) {
	log := p.log.With("worker", id)
	for ctx.Err() == nil {
		job, err := p.store.Claim(ctx, p.cfg.Lease)
		if err != nil {
			if ctx.Err() == nil {
				log.Error("claim failed", "err", err)
				sleep(ctx, p.cfg.PollInterval)
			}
			continue
		}
		if job == nil {
			// Nothing claimable: wait until a notification, a timer, or the
			// fallback poll says there may be (see wake.go).
			select {
			case <-ctx.Done():
			case <-p.wake:
			}
			continue
		}
		// There may be more due work: let one idle worker look for it.
		p.wakeOne()
		// Detach from ctx so a shutdown signal doesn't abort an attempt that
		// has already started; see Run.
		p.process(context.WithoutCancel(ctx), log, job)
	}
}

func (p *Pool) process(ctx context.Context, log *slog.Logger, job *store.Job) {
	log = log.With("delivery_id", job.DeliveryID, "endpoint_id", job.EndpointID, "attempt", job.Attempt)

	res := p.attempt(ctx, job)
	outcome := "success"
	if !res.Success {
		outcome = "failure"
		// A 429 or 503 may say when to come back. Honor that instead of our
		// own backoff, but never wait longer than the backoff cap: a receiver
		// shouldn't be able to park a delivery for a day (or forever) with
		// one header. The attempt log records the header and what we did.
		if res.RetryAfterHeader != "" {
			if d, ok := parseRetryAfter(res.RetryAfterHeader, time.Now()); ok {
				d = min(d, p.cfg.Backoff.Max)
				res.RetryAfter = &d
			}
		}
		switch {
		case job.Attempt >= p.cfg.MaxAttempts:
			res.Dead = true
		case res.RetryAfter != nil:
			res.RetryAt = time.Now().Add(*res.RetryAfter)
		default:
			res.RetryAt = time.Now().Add(p.cfg.Backoff.Delay(job.Attempt))
		}
	}
	p.metrics.Attempts.WithLabelValues(outcome).Inc()
	p.metrics.AttemptDuration.WithLabelValues(outcome).Observe(res.Duration.Seconds())

	dbCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	c, err := p.store.Complete(dbCtx, job, res, p.cfg.Breaker)
	switch {
	case errors.Is(err, store.ErrLeaseLost):
		// Our lease expired and someone else owns this job now. Their result
		// wins; ours is dropped. The receiver may see this delivery twice,
		// which is why receivers must dedupe on the idempotency key.
		p.metrics.LeasesLost.Inc()
		log.Warn("lease lost, result discarded")
		return
	case err != nil:
		// We couldn't record the result. The lease will expire and the reaper
		// will requeue the job, so it will be retried, not lost.
		log.Error("complete failed", "err", err)
		return
	}

	if c.CircuitOpened {
		p.metrics.CircuitOpened.Inc()
		log.Warn("circuit opened", "cooldown", p.cfg.Breaker.Cooldown)
	}
	switch {
	case res.Success:
		p.metrics.Deliveries.WithLabelValues(store.StatusSucceeded).Inc()
		p.metrics.DeliveryLatency.Observe(time.Since(job.CreatedAt).Seconds())
		log.Debug("delivered", "status", res.StatusCode, "duration", res.Duration)
	case res.Dead:
		p.metrics.Deliveries.WithLabelValues(store.StatusDead).Inc()
		log.Warn("delivery dead-lettered", "err", res.Error)
	default:
		p.metrics.Retries.Inc()
		log.Info("attempt failed, retry scheduled", "err", res.Error, "retry_at", res.RetryAt,
			"retry_after", res.RetryAfterHeader)
	}
}

// attempt makes one HTTP POST. Any 2xx is success; everything else (network
// error, timeout, 3xx, 4xx, 5xx) is a failure to be retried.
func (p *Pool) attempt(ctx context.Context, job *store.Job) store.Result {
	ctx, cancel := context.WithTimeout(ctx, p.cfg.AttemptTimeout)
	defer cancel()

	start := time.Now()
	res := store.Result{StartedAt: start}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, job.URL, bytes.NewReader(job.Payload))
	if err != nil {
		res.Error = err.Error()
		res.Duration = time.Since(start)
		return res
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "hookshot/1.0")
	req.Header.Set("Idempotency-Key", job.IdempotencyKey)
	req.Header.Set("Hookshot-Event-Id", strconv.FormatInt(job.EventID, 10))
	req.Header.Set("Hookshot-Event-Type", job.EventType)
	req.Header.Set("Hookshot-Delivery-Id", strconv.FormatInt(job.DeliveryID, 10))
	req.Header.Set("Hookshot-Attempt", strconv.Itoa(job.Attempt))
	req.Header.Set(signing.Header, signing.Sign(job.Secret, start, job.Payload))

	resp, err := p.client.Do(req)
	if err != nil {
		res.Error = err.Error()
		res.Duration = time.Since(start)
		return res
	}
	// Read (a bounded amount of) the body so the connection can be reused,
	// and so a slow-to-finish response still counts against the timeout.
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()

	res.Duration = time.Since(start)
	res.StatusCode = resp.StatusCode
	res.Success = resp.StatusCode >= 200 && resp.StatusCode < 300
	if !res.Success {
		res.Error = fmt.Sprintf("HTTP %d: %s", resp.StatusCode, printable(snippet))
	}
	if honorsRetryAfter(resp.StatusCode) {
		if v := resp.Header.Get("Retry-After"); v != "" {
			res.RetryAfterHeader = truncate(printable([]byte(v)), 128)
		}
	}
	return res
}

func (p *Pool) reapLoop(ctx context.Context) {
	t := time.NewTicker(p.cfg.ReapInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		n, err := p.store.ReapExpired(ctx, p.cfg.MaxAttempts)
		if err != nil {
			if ctx.Err() == nil {
				p.log.Error("reap failed", "err", err)
			}
			continue
		}
		if n > 0 {
			p.metrics.LeasesReclaimed.Add(float64(n))
			p.log.Warn("reclaimed expired leases", "count", n)
		}
	}
}

// printable makes an untrusted response body safe to store in a TEXT column,
// which rejects invalid UTF-8 and NUL bytes.
func printable(b []byte) string {
	s := strings.ToValidUTF8(string(bytes.TrimSpace(b)), "?")
	return strings.ReplaceAll(s, "\x00", "")
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return strings.ToValidUTF8(s[:n], "")
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
