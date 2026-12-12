-- +goose Up
CREATE TABLE quote_updates (
    id              UUID PRIMARY KEY,
    currency_pair   VARCHAR(16) NOT NULL,
    status          VARCHAR(16) NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    price           NUMERIC CHECK (price > 0 AND price < 'Infinity'::numeric),
    updated_at      TIMESTAMPTZ,
    error_message   TEXT,
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE idempotency_keys (
    key           VARCHAR(128) PRIMARY KEY,
    update_id     UUID NOT NULL REFERENCES quote_updates(id) ON DELETE CASCADE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_quote_updates_pending_queue
    ON quote_updates (next_attempt_at, created_at)
    WHERE status = 'pending';

CREATE INDEX idx_quote_updates_processing_lease
    ON quote_updates (locked_until, created_at)
    WHERE status = 'processing';

CREATE INDEX idx_quote_updates_inflight_pair
    ON quote_updates (currency_pair, created_at DESC)
    WHERE status IN ('pending', 'processing');

CREATE TABLE latest_quotes (
    currency_pair VARCHAR(16) PRIMARY KEY,
    update_id     UUID NOT NULL REFERENCES quote_updates(id) ON DELETE CASCADE,
    price         NUMERIC NOT NULL CHECK (price > 0 AND price < 'Infinity'::numeric),
    updated_at    TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS latest_quotes;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS quote_updates;
