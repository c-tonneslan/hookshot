// Package store is the Postgres layer. The deliveries table doubles as the
// job queue: workers claim rows with FOR UPDATE SKIP LOCKED and hold them
// under a time-limited lease, so a crashed worker's jobs are picked up again
// once the lease runs out.
package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Delivery statuses.
const (
	StatusPending   = "pending"
	StatusInFlight  = "in_flight"
	StatusSucceeded = "succeeded"
	StatusDead      = "dead"
)

var (
	ErrNotFound = errors.New("not found")
	// ErrConflict means the request is valid but the row is in the wrong state
	// (for example, replaying a delivery that is still pending).
	ErrConflict = errors.New("conflict")
	// ErrLeaseLost means this worker's lease expired and the job was handed to
	// someone else, so its result must not be recorded.
	ErrLeaseLost = errors.New("lease lost")
)

type Store struct {
	pool     *pgxpool.Pool
	notifier *notifier
}

func New(pool *pgxpool.Pool) *Store { return &Store{pool: pool, notifier: newNotifier()} }

func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

type Endpoint struct {
	ID             int64     `json:"id"`
	URL            string    `json:"url"`
	Secret         string    `json:"secret"`
	EventTypes     []string  `json:"event_types"`
	MaxConcurrency int       `json:"max_concurrency"`
	CreatedAt      time.Time `json:"created_at"`
}

func (s *Store) CreateEndpoint(ctx context.Context, e Endpoint) (Endpoint, error) {
	if e.EventTypes == nil {
		e.EventTypes = []string{}
	}
	err := s.pool.QueryRow(ctx, `
		WITH ep AS (
		    INSERT INTO endpoints (url, secret, event_types, max_concurrency)
		    VALUES ($1, $2, $3, $4)
		    RETURNING id, created_at
		), state AS (
		    INSERT INTO endpoint_state (endpoint_id) SELECT id FROM ep
		)
		SELECT id, created_at FROM ep`,
		e.URL, e.Secret, e.EventTypes, e.MaxConcurrency,
	).Scan(&e.ID, &e.CreatedAt)
	return e, err
}

type Event struct {
	ID             int64     `json:"id"`
	IdempotencyKey string    `json:"idempotency_key"`
	Type           string    `json:"type"`
	CreatedAt      time.Time `json:"created_at"`
	DeliveryIDs    []int64   `json:"delivery_ids"`
}

// EnqueueEvent stores an event and creates one pending delivery per subscribed
// endpoint, in a single transaction. If an event with the same idempotency key
// already exists, it returns that event with created=false and enqueues
// nothing, so a client can safely retry a POST that timed out.
func (s *Store) EnqueueEvent(ctx context.Context, key, eventType string, payload []byte) (ev Event, created bool, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Event{}, false, err
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op after commit

	ev = Event{IdempotencyKey: key, Type: eventType}
	err = tx.QueryRow(ctx, `
		INSERT INTO events (idempotency_key, event_type, payload)
		VALUES ($1, $2, $3)
		ON CONFLICT (idempotency_key) DO NOTHING
		RETURNING id, created_at`,
		key, eventType, payload,
	).Scan(&ev.ID, &ev.CreatedAt)

	switch {
	case errors.Is(err, pgx.ErrNoRows):
		// Duplicate key: report the original event.
		existing, err := s.eventByKey(ctx, key)
		return existing, false, err
	case err != nil:
		return Event{}, false, err
	}

	rows, err := tx.Query(ctx, `
		INSERT INTO deliveries (event_id, endpoint_id)
		SELECT $1, id FROM endpoints
		WHERE cardinality(event_types) = 0 OR $2 = ANY (event_types)
		RETURNING id`,
		ev.ID, eventType)
	if err != nil {
		return Event{}, false, err
	}
	ev.DeliveryIDs, err = pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return Event{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return Event{}, false, err
	}
	if len(ev.DeliveryIDs) > 0 {
		s.Wake(time.Time{})
	}
	return ev, true, nil
}

func (s *Store) eventByKey(ctx context.Context, key string) (Event, error) {
	var ev Event
	err := s.pool.QueryRow(ctx, `
		SELECT e.id, e.idempotency_key, e.event_type, e.created_at,
		       coalesce(array_agg(d.id ORDER BY d.id) FILTER (WHERE d.id IS NOT NULL), '{}')
		FROM events e LEFT JOIN deliveries d ON d.event_id = e.id
		WHERE e.idempotency_key = $1
		GROUP BY e.id`, key,
	).Scan(&ev.ID, &ev.IdempotencyKey, &ev.Type, &ev.CreatedAt, &ev.DeliveryIDs)
	if errors.Is(err, pgx.ErrNoRows) {
		return Event{}, ErrNotFound
	}
	return ev, err
}

type Delivery struct {
	ID            int64      `json:"id"`
	EventID       int64      `json:"event_id"`
	EndpointID    int64      `json:"endpoint_id"`
	Status        string     `json:"status"`
	Attempts      int        `json:"attempts"`
	NextAttemptAt time.Time  `json:"next_attempt_at"`
	LastError     *string    `json:"last_error"`
	CreatedAt     time.Time  `json:"created_at"`
	CompletedAt   *time.Time `json:"completed_at"`
	AttemptLog    []Attempt  `json:"attempt_log"`
}

type Attempt struct {
	Attempt    int       `json:"attempt"`
	StatusCode *int      `json:"status_code"`
	Error      *string   `json:"error"`
	DurationMS int       `json:"duration_ms"`
	StartedAt  time.Time `json:"started_at"`
	// Set when a 429 or 503 carried a Retry-After header: the raw value, and
	// the delay honored (after clamping to the max backoff; null if the
	// header couldn't be parsed).
	RetryAfter   *string `json:"retry_after,omitempty"`
	RetryAfterMS *int64  `json:"retry_after_ms,omitempty"`
}

func (s *Store) GetDelivery(ctx context.Context, id int64) (Delivery, error) {
	var d Delivery
	err := s.pool.QueryRow(ctx, `
		SELECT id, event_id, endpoint_id, status, attempts, next_attempt_at,
		       last_error, created_at, completed_at
		FROM deliveries WHERE id = $1`, id,
	).Scan(&d.ID, &d.EventID, &d.EndpointID, &d.Status, &d.Attempts, &d.NextAttemptAt,
		&d.LastError, &d.CreatedAt, &d.CompletedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Delivery{}, ErrNotFound
	}
	if err != nil {
		return Delivery{}, err
	}

	rows, err := s.pool.Query(ctx, `
		SELECT attempt, status_code, error, duration_ms, started_at, retry_after, retry_after_ms
		FROM delivery_attempts WHERE delivery_id = $1 ORDER BY id`, id)
	if err != nil {
		return Delivery{}, err
	}
	d.AttemptLog, err = pgx.CollectRows(rows, pgx.RowToStructByPos[Attempt])
	return d, err
}

// Replay puts a finished (succeeded or dead) delivery back in the queue with
// a fresh attempt budget.
func (s *Store) Replay(ctx context.Context, id int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE deliveries
		SET status = 'pending', attempts = 0, next_attempt_at = now(),
		    last_error = NULL, completed_at = NULL, updated_at = now()
		WHERE id = $1 AND status IN ('succeeded', 'dead')`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		s.Wake(time.Time{})
		return nil
	}
	var exists bool
	if err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM deliveries WHERE id = $1)`, id).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrNotFound
	}
	return ErrConflict
}

// QueueDepth counts deliveries that are not yet succeeded, by status. Each
// count is served by that status's partial index, so it stays cheap as
// succeeded rows pile up.
func (s *Store) QueueDepth(ctx context.Context) (map[string]int64, error) {
	var pending, inFlight, dead int64
	err := s.pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM deliveries WHERE status = 'pending'),
		       (SELECT count(*) FROM deliveries WHERE status = 'in_flight'),
		       (SELECT count(*) FROM deliveries WHERE status = 'dead')`,
	).Scan(&pending, &inFlight, &dead)
	if err != nil {
		return nil, err
	}
	return map[string]int64{StatusPending: pending, StatusInFlight: inFlight, StatusDead: dead}, nil
}
