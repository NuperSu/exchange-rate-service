-- +goose Up
CREATE TABLE quote_updates (
    id              UUID PRIMARY KEY,
    currency_pair   VARCHAR(16) NOT NULL,
    base_currency   CHAR(3) NOT NULL,
    quote_currency  CHAR(3) NOT NULL,
    status          VARCHAR(16) NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
    price           NUMERIC(20, 8),
    updated_at      TIMESTAMPTZ,
    error_message   TEXT,
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_until    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE idempotency_keys (
    key           VARCHAR(128) PRIMARY KEY,
    currency_pair VARCHAR(16) NOT NULL,
    update_id     UUID NOT NULL REFERENCES quote_updates(id) ON DELETE CASCADE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_quote_updates_worker_queue
    ON quote_updates (next_attempt_at, created_at)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_quote_updates_inflight_pair
    ON quote_updates (currency_pair, created_at DESC)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_quote_updates_pair_updated
    ON quote_updates (currency_pair, updated_at DESC)
    WHERE status = 'completed';

CREATE TABLE latest_quotes (
    currency_pair VARCHAR(16) PRIMARY KEY,
    update_id     UUID NOT NULL REFERENCES quote_updates(id) ON DELETE CASCADE,
    price         NUMERIC(20, 8) NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL
);

-- +goose Down
DROP TABLE IF EXISTS latest_quotes;
DROP TABLE IF EXISTS idempotency_keys;
DROP TABLE IF EXISTS quote_updates;
