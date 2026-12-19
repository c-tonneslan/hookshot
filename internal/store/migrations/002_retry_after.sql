-- What the receiver asked for on a 429 or 503: the raw Retry-After header,
-- and the delay hookshot actually honored after parsing it and clamping it
-- to the maximum backoff. Both NULL when there was no usable header.
ALTER TABLE delivery_attempts
    ADD COLUMN retry_after    TEXT,
    ADD COLUMN retry_after_ms BIGINT;
