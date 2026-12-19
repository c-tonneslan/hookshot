package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
)

// Job is a claimed delivery plus everything a worker needs to send it.
type Job struct {
	DeliveryID     int64
	EndpointID     int64
	EventID        int64
	Attempt        int // 1-based number of this attempt
	LeaseToken     string
	URL            string
	Secret         string
	IdempotencyKey string
	EventType      string
	Payload        []byte
	CreatedAt      time.Time // when the delivery was enqueued
}

// Claim takes the oldest due delivery whose endpoint has a free concurrency
// slot and a closed circuit, marks it in_flight under a lease, and returns
// it. It returns (nil, nil) when there is nothing to do.
//
// It is one statement made of three steps:
//
//  1. candidate: pick a due row with FOR UPDATE SKIP LOCKED, so concurrent
//     workers never block on, or double-claim, the same delivery.
//  2. slot: take a slot on the endpoint (in_flight + 1) only if one is free.
//     This UPDATE locks the endpoint_state row and re-checks the condition against
//     the latest committed value, which is what makes the per-endpoint limit
//     strict across workers and processes.
//  3. claimed: mark the delivery in_flight, issue a lease token, and spend an
//     attempt. It joins on slot, so if no slot was free nothing changes and
//     the row stays pending.
//
// Doing this as a single statement matters for throughput: every claim for
// an endpoint must lock its endpoint_state row, and a single statement holds the
// lock only while Postgres executes it, not across client round trips.
//
// The attempt is spent at claim time, not at completion, so a delivery that
// keeps crashing workers still runs out of attempts.
func (s *Store) Claim(ctx context.Context, lease time.Duration) (*Job, error) {
	var job Job
	err := s.pool.QueryRow(ctx, `
		WITH candidate AS (
		    SELECT d.id, d.endpoint_id
		    FROM deliveries d
		    JOIN endpoints e ON e.id = d.endpoint_id
		    JOIN endpoint_state s ON s.endpoint_id = d.endpoint_id
		    WHERE d.status = 'pending'
		      AND d.next_attempt_at <= now()
		      AND s.in_flight < e.max_concurrency
		      AND (s.circuit_open_until IS NULL OR s.circuit_open_until <= now())
		    ORDER BY d.next_attempt_at
		    LIMIT 1
		    FOR UPDATE OF d SKIP LOCKED
		), slot AS (
		    UPDATE endpoint_state s SET in_flight = s.in_flight + 1
		    FROM candidate c, endpoints e
		    WHERE s.endpoint_id = c.endpoint_id AND e.id = c.endpoint_id
		      AND s.in_flight < e.max_concurrency
		    RETURNING e.url, e.secret
		), claimed AS (
		    UPDATE deliveries d
		    SET status = 'in_flight',
		        attempts = d.attempts + 1,
		        lease_token = gen_random_uuid(),
		        lease_expires_at = now() + $1::float8 * interval '1 millisecond',
		        updated_at = now()
		    FROM candidate c, slot
		    WHERE d.id = c.id
		    RETURNING d.id, d.endpoint_id, d.event_id, d.attempts, d.lease_token, d.created_at
		)
		SELECT cl.id, cl.endpoint_id, cl.event_id, cl.attempts, cl.lease_token::text,
		       slot.url, slot.secret, ev.idempotency_key, ev.event_type, ev.payload::text, cl.created_at
		FROM claimed cl, slot, events ev
		WHERE ev.id = cl.event_id`,
		lease.Milliseconds(),
	).Scan(&job.DeliveryID, &job.EndpointID, &job.EventID, &job.Attempt, &job.LeaseToken,
		&job.URL, &job.Secret, &job.IdempotencyKey, &job.EventType, &job.Payload, &job.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil // nothing due, or the endpoint's last slot was just taken
	}
	if err != nil {
		return nil, err
	}
	return &job, nil
}

// Result is the outcome of one delivery attempt, as decided by the worker.
type Result struct {
	Success    bool
	StatusCode int    // 0 if no HTTP response was received
	Error      string // empty on success
	StartedAt  time.Time
	Duration   time.Duration
	// For failures: either Dead is set, or RetryAt says when to try again.
	Dead    bool
	RetryAt time.Time
	// RetryAfterHeader is the raw Retry-After header of a 429 or 503
	// response, if any. RetryAfter is the delay that was honored because of
	// it (parsed, then clamped to the maximum backoff), or nil if the header
	// was absent or unusable and the normal backoff applied.
	RetryAfterHeader string
	RetryAfter       *time.Duration
}

// BreakerPolicy controls the per-endpoint circuit breaker: after Threshold
// consecutive failures the endpoint is skipped for Cooldown. After the
// cooldown, deliveries flow again; one more failure re-opens the circuit
// immediately because the failure count is still above the threshold, and a
// success resets it.
type BreakerPolicy struct {
	Threshold int
	Cooldown  time.Duration
}

// Completion reports what Complete did, for logging and metrics.
type Completion struct {
	CircuitOpened bool
}

// Complete records the attempt, moves the delivery to its next state, frees
// the endpoint's concurrency slot, and updates the circuit breaker, in one
// statement (and so one transaction). Every write hangs off the first step,
// which only matches if this worker still holds the lease: if the lease
// expired and the job was reclaimed, nothing is written and ErrLeaseLost is
// returned.
func (s *Store) Complete(ctx context.Context, job *Job, r Result, bp BreakerPolicy) (Completion, error) {
	var status string
	var nextAttempt *time.Time // nil keeps the current value
	switch {
	case r.Success:
		status = StatusSucceeded
	case r.Dead:
		status = StatusDead
	default:
		status = StatusPending
		nextAttempt = &r.RetryAt
	}
	var lastErr, statusCode, retryAfterHeader, retryAfterMS any
	if r.Error != "" {
		lastErr = r.Error
	}
	if r.RetryAfterHeader != "" {
		retryAfterHeader = r.RetryAfterHeader
	}
	if r.RetryAfter != nil {
		retryAfterMS = r.RetryAfter.Milliseconds()
	}
	if r.StatusCode != 0 {
		statusCode = r.StatusCode
	}

	var matched bool
	var c Completion
	var openUntil *time.Time
	err := s.pool.QueryRow(ctx, `
		WITH done AS (
		    UPDATE deliveries
		    SET status = $3,
		        next_attempt_at = coalesce($4, next_attempt_at),
		        last_error = $5,
		        lease_token = NULL,
		        lease_expires_at = NULL,
		        completed_at = CASE WHEN $3 IN ('succeeded', 'dead') THEN now() END,
		        updated_at = now()
		    WHERE id = $1 AND lease_token = $2::uuid AND status = 'in_flight'
		    RETURNING id, endpoint_id
		), logged AS (
		    INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms, started_at,
		                                   retry_after, retry_after_ms)
		    SELECT id, $6, $7, $5, $8, $9, $13, $14 FROM done
		), breaker AS (
		    UPDATE endpoint_state s
		    SET in_flight = s.in_flight - 1,
		        consecutive_failures = CASE WHEN $10 THEN 0 ELSE s.consecutive_failures + 1 END,
		        circuit_open_until = CASE
		            WHEN $10 THEN NULL
		            WHEN s.consecutive_failures + 1 >= $11 THEN now() + $12::float8 * interval '1 millisecond'
		            ELSE s.circuit_open_until END
		    FROM done
		    WHERE s.endpoint_id = done.endpoint_id
		    RETURNING NOT $10 AND s.consecutive_failures >= $11 AS opened, s.circuit_open_until
		)
		SELECT EXISTS (SELECT 1 FROM done), coalesce((SELECT opened FROM breaker), false),
		       (SELECT circuit_open_until FROM breaker)`,
		job.DeliveryID, job.LeaseToken, status, nextAttempt, lastErr,
		job.Attempt, statusCode, r.Duration.Milliseconds(), r.StartedAt,
		r.Success, bp.Threshold, bp.Cooldown.Milliseconds(), retryAfterHeader, retryAfterMS,
	).Scan(&matched, &c.CircuitOpened, &openUntil)
	if err != nil {
		return Completion{}, err
	}
	if !matched {
		return Completion{}, ErrLeaseLost
	}
	if status == StatusPending {
		s.Wake(r.RetryAt) // the retry becomes claimable then
	}
	if c.CircuitOpened && openUntil != nil {
		// The endpoint's pending deliveries become claimable when the circuit
		// closes.
		s.Wake(*openUntil)
	}
	return c, nil
}

// ReapExpired finds in_flight deliveries whose lease has run out (the worker
// holding them crashed, hung, or lost its database connection), returns them
// to pending so another worker can retry them right away, and gives their
// endpoint slots back. A delivery that has already used its last attempt goes
// to dead instead. It returns how many leases were reclaimed.
func (s *Store) ReapExpired(ctx context.Context, maxAttempts int) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `
		WITH expired AS (
		    UPDATE deliveries
		    SET status = CASE WHEN attempts >= $1 THEN 'dead' ELSE 'pending' END,
		        completed_at = CASE WHEN attempts >= $1 THEN now() END,
		        next_attempt_at = now(),
		        last_error = 'lease expired: worker did not report a result',
		        lease_token = NULL,
		        lease_expires_at = NULL,
		        updated_at = now()
		    WHERE status = 'in_flight' AND lease_expires_at < now()
		    RETURNING endpoint_id
		), freed AS (
		    UPDATE endpoint_state s SET in_flight = s.in_flight - x.n
		    FROM (SELECT endpoint_id, count(*) AS n FROM expired GROUP BY endpoint_id) x
		    WHERE s.endpoint_id = x.endpoint_id
		)
		SELECT count(*) FROM expired`, maxAttempts,
	).Scan(&n)
	if err == nil && n > 0 {
		s.Wake(time.Time{})
	}
	return n, err
}
