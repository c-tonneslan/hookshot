-- Endpoints are the webhook targets. Rows are written once and not updated
-- by the delivery path.
CREATE TABLE endpoints (
    id              BIGSERIAL PRIMARY KEY,
    url             TEXT        NOT NULL,
    secret          TEXT        NOT NULL,
    event_types     TEXT[]      NOT NULL DEFAULT '{}', -- empty = all types
    max_concurrency INT         NOT NULL DEFAULT 4 CHECK (max_concurrency > 0),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Per-endpoint delivery bookkeeping, updated on every claim and completion.
-- It lives in its own table on purpose: every INSERT into deliveries takes a
-- foreign-key share lock on its endpoints row, and if that same row were also
-- being updated hundreds of times a second, Postgres would have to track the
-- overlapping lockers as MultiXacts. Under load that contention pinned
-- Postgres at ~7 cores and capped intake at ~700 events/s.
CREATE TABLE endpoint_state (
    endpoint_id          BIGINT PRIMARY KEY REFERENCES endpoints (id),
    in_flight            INT    NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
    consecutive_failures INT    NOT NULL DEFAULT 0,
    circuit_open_until   TIMESTAMPTZ
);

CREATE TABLE events (
    id              BIGSERIAL PRIMARY KEY,
    idempotency_key TEXT        NOT NULL UNIQUE,
    event_type      TEXT        NOT NULL,
    payload         JSONB       NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per (event, endpoint). This table is the queue.
CREATE TABLE deliveries (
    id               BIGSERIAL PRIMARY KEY,
    event_id         BIGINT      NOT NULL REFERENCES events (id),
    endpoint_id      BIGINT      NOT NULL REFERENCES endpoints (id),
    status           TEXT        NOT NULL DEFAULT 'pending'
                     CHECK (status IN ('pending', 'in_flight', 'succeeded', 'dead')),
    attempts         INT         NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_token      UUID,
    lease_expires_at TIMESTAMPTZ,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    completed_at     TIMESTAMPTZ,
    UNIQUE (event_id, endpoint_id)
);

-- Workers walk this in order to find due work, oldest first, and stop at the
-- first eligible row. It must be the only index covering pending rows: an
-- earlier (status) index let the planner fetch *every* pending row and sort
-- them on each claim, which collapsed throughput once a backlog built up.
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'pending';
-- The reaper scans this to find leases held by dead workers.
CREATE INDEX deliveries_lease_idx ON deliveries (lease_expires_at) WHERE status = 'in_flight';
-- Counting dead letters for the queue-depth metric without a full scan.
CREATE INDEX deliveries_dead_idx ON deliveries (id) WHERE status = 'dead';

-- Every delivery is updated at least twice (claim, complete), and each update
-- leaves a dead row version and dead index entries for the claim scan to step
-- over. Vacuum the queue after ~1% churn instead of the default 20%.
ALTER TABLE deliveries SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.01,
    autovacuum_vacuum_cost_delay = 0
);
-- Four rows updated thousands of times a second: leave room on each page so
-- updates stay HOT (in-page) and get pruned without waiting for vacuum.
ALTER TABLE endpoint_state SET (fillfactor = 20);

CREATE TABLE delivery_attempts (
    id          BIGSERIAL PRIMARY KEY,
    delivery_id BIGINT      NOT NULL REFERENCES deliveries (id),
    attempt     INT         NOT NULL,
    status_code INT,
    error       TEXT,
    duration_ms INT         NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX delivery_attempts_delivery_idx ON delivery_attempts (delivery_id);
