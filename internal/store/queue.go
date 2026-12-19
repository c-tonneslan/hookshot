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
// Three statements run in one transaction:
//
//  1. Pick a candidate row with FOR UPDATE SKIP LOCKED, so concurrent workers
//     never block on, or double-claim, the same delivery.
//  2. Take a slot on the endpoint (in_flight + 1) only if one is free. This
//     UPDATE locks the endpoint row and re-checks the condition against the
//     latest committed value, which is what makes the per-endpoint limit
//     strict across workers and processes.
//  3. Mark the delivery in_flight and spend one attempt.
//
// The attempt is spent at claim time, not at completion, so a delivery that
// keeps crashing workers still runs out of attempts.
func (s *Store) Claim(ctx context.Context, lease time.Duration) (*Job, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	var deliveryID, endpointID int64
	err = tx.QueryRow(ctx, `
		SELECT d.id, d.endpoint_id
		FROM deliveries d
		JOIN endpoints e ON e.id = d.endpoint_id
		WHERE d.status = 'pending'
		  AND d.next_attempt_at <= now()
		  AND e.in_flight < e.max_concurrency
		  AND (e.circuit_open_until IS NULL OR e.circuit_open_until <= now())
		ORDER BY d.next_attempt_at
		LIMIT 1
		FOR UPDATE OF d SKIP LOCKED`,
	).Scan(&deliveryID, &endpointID)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	tag, err := tx.Exec(ctx, `
		UPDATE endpoints SET in_flight = in_flight + 1
		WHERE id = $1 AND in_flight < max_concurrency`, endpointID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		// Another worker took the last slot between our SELECT and UPDATE.
		// Treat it as "nothing to do right now"; the row stays pending.
		return nil, nil
	}

	job := &Job{DeliveryID: deliveryID, EndpointID: endpointID}
	err = tx.QueryRow(ctx, `
		UPDATE deliveries d
		SET status = 'in_flight',
		    attempts = d.attempts + 1,
		    lease_token = gen_random_uuid(),
		    lease_expires_at = now() + $2::float8 * interval '1 millisecond',
		    updated_at = now()
		FROM events ev, endpoints e
		WHERE d.id = $1 AND ev.id = d.event_id AND e.id = d.endpoint_id
		RETURNING d.event_id, d.attempts, d.lease_token::text, e.url, e.secret,
		          ev.idempotency_key, ev.event_type, ev.payload::text, d.created_at`,
		deliveryID, lease.Milliseconds(),
	).Scan(&job.EventID, &job.Attempt, &job.LeaseToken, &job.URL, &job.Secret,
		&job.IdempotencyKey, &job.EventType, &job.Payload, &job.CreatedAt)
	if err != nil {
		return nil, err
	}
	return job, tx.Commit(ctx)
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
// the endpoint's concurrency slot, and updates the circuit breaker, all in one
// transaction. Every write is guarded by the lease token: if the lease
// expired and the job was reclaimed, nothing is written and ErrLeaseLost is
// returned.
func (s *Store) Complete(ctx context.Context, job *Job, r Result, bp BreakerPolicy) (Completion, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Completion{}, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	var status string
	var nextAttempt any // nil keeps the current value
	switch {
	case r.Success:
		status = StatusSucceeded
	case r.Dead:
		status = StatusDead
	default:
		status = StatusPending
		nextAttempt = r.RetryAt
	}
	var lastErr any
	if r.Error != "" {
		lastErr = r.Error
	}

	tag, err := tx.Exec(ctx, `
		UPDATE deliveries
		SET status = $3,
		    next_attempt_at = coalesce($4, next_attempt_at),
		    last_error = $5,
		    lease_token = NULL,
		    lease_expires_at = NULL,
		    completed_at = CASE WHEN $3 IN ('succeeded', 'dead') THEN now() END,
		    updated_at = now()
		WHERE id = $1 AND lease_token = $2::uuid AND status = 'in_flight'`,
		job.DeliveryID, job.LeaseToken, status, nextAttempt, lastErr)
	if err != nil {
		return Completion{}, err
	}
	if tag.RowsAffected() == 0 {
		return Completion{}, ErrLeaseLost
	}

	var statusCode any
	if r.StatusCode != 0 {
		statusCode = r.StatusCode
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO delivery_attempts (delivery_id, attempt, status_code, error, duration_ms, started_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		job.DeliveryID, job.Attempt, statusCode, lastErr, r.Duration.Milliseconds(), r.StartedAt,
	); err != nil {
		return Completion{}, err
	}

	var c Completion
	if err := tx.QueryRow(ctx, `
		UPDATE endpoints e
		SET in_flight = e.in_flight - 1,
		    consecutive_failures = CASE WHEN $2 THEN 0 ELSE e.consecutive_failures + 1 END,
		    circuit_open_until = CASE
		        WHEN $2 THEN NULL
		        WHEN e.consecutive_failures + 1 >= $3 THEN now() + $4::float8 * interval '1 millisecond'
		        ELSE e.circuit_open_until END
		WHERE e.id = $1
		RETURNING NOT $2 AND e.consecutive_failures >= $3`,
		job.EndpointID, r.Success, bp.Threshold, bp.Cooldown.Milliseconds(),
	).Scan(&c.CircuitOpened); err != nil {
		return Completion{}, err
	}
	return c, tx.Commit(ctx)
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
		    UPDATE endpoints e SET in_flight = e.in_flight - x.n
		    FROM (SELECT endpoint_id, count(*) AS n FROM expired GROUP BY endpoint_id) x
		    WHERE e.id = x.endpoint_id
		)
		SELECT count(*) FROM expired`, maxAttempts,
	).Scan(&n)
	return n, err
}
