-- Endpoints are the webhook targets. in_flight, consecutive_failures and
-- circuit_open_until are delivery bookkeeping owned by the worker.
CREATE TABLE endpoints (
    id                   BIGSERIAL PRIMARY KEY,
    url                  TEXT        NOT NULL,
    secret               TEXT        NOT NULL,
    event_types          TEXT[]      NOT NULL DEFAULT '{}', -- empty = all types
    max_concurrency      INT         NOT NULL DEFAULT 4 CHECK (max_concurrency > 0),
    in_flight            INT         NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
    consecutive_failures INT         NOT NULL DEFAULT 0,
    circuit_open_until   TIMESTAMPTZ,
    created_at           TIMESTAMPTZ NOT NULL DEFAULT now()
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

-- Workers scan this to find due work, oldest first.
CREATE INDEX deliveries_due_idx ON deliveries (next_attempt_at) WHERE status = 'pending';
-- The reaper scans this to find leases held by dead workers.
CREATE INDEX deliveries_lease_idx ON deliveries (lease_expires_at) WHERE status = 'in_flight';
-- Queue-depth metric; succeeded rows are the bulk of the table and are excluded.
CREATE INDEX deliveries_open_status_idx ON deliveries (status) WHERE status <> 'succeeded';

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
