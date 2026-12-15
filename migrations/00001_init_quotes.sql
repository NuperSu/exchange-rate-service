-- +goose Up
CREATE TYPE quote_status AS ENUM ('pending', 'processing', 'completed', 'failed');

CREATE TABLE quote_updates (
    id              UUID PRIMARY KEY,
    currency_pair   TEXT NOT NULL,
    status          quote_status NOT NULL DEFAULT 'pending',

    price           NUMERIC,
    fetched_at      TIMESTAMPTZ,
    error_message   TEXT,

    attempts        INTEGER NOT NULL DEFAULT 0,
    available_at    TIMESTAMPTZ DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_currency_pair CHECK (
        currency_pair COLLATE "C" ~ '^[A-Z]{3}/[A-Z]{3}$'
        AND left(currency_pair, 3) <> right(currency_pair, 3)
    ),
    CONSTRAINT valid_price CHECK (price > 0 AND price < 'Infinity'::numeric),
    CONSTRAINT valid_attempts CHECK (
        attempts >= 0 AND (status = 'pending' OR attempts > 0)
    ),
    CONSTRAINT valid_availability CHECK (
        (status IN ('pending', 'processing')) = (available_at IS NOT NULL)
    ),
    CONSTRAINT valid_result CHECK (
        (status = 'completed') = (price IS NOT NULL)
        AND (status = 'completed') = (fetched_at IS NOT NULL)
    ),
    CONSTRAINT valid_error CHECK (
        (status <> 'completed' OR error_message IS NULL)
        AND (status <> 'failed' OR error_message IS NOT NULL)
    )
);

CREATE TABLE idempotency_keys (
    key         TEXT PRIMARY KEY,
    update_id   UUID NOT NULL REFERENCES quote_updates(id) ON DELETE CASCADE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT valid_key_length CHECK (octet_length(key) BETWEEN 1 AND 128)
);

CREATE INDEX idx_quote_updates_queue
    ON quote_updates (available_at, created_at, id)
    WHERE status IN ('pending', 'processing');

CREATE UNIQUE INDEX idx_quote_updates_inflight_pair
    ON quote_updates (currency_pair)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_quote_updates_latest
    ON quote_updates (currency_pair, fetched_at DESC, id DESC)
    WHERE status = 'completed';

CREATE INDEX idx_idempotency_keys_update_id ON idempotency_keys (update_id);

-- +goose Down
DROP TABLE idempotency_keys;
DROP TABLE quote_updates;
DROP TYPE quote_status;
