-- +goose Up
DROP INDEX IF EXISTS idx_quote_updates_pair_updated;
DROP INDEX IF EXISTS idx_quote_updates_worker_queue;

CREATE INDEX idx_quote_updates_pending_queue
    ON quote_updates (next_attempt_at, created_at)
    WHERE status = 'pending';

CREATE INDEX idx_quote_updates_processing_lease
    ON quote_updates (locked_until, created_at)
    WHERE status = 'processing';

-- +goose Down
DROP INDEX IF EXISTS idx_quote_updates_processing_lease;
DROP INDEX IF EXISTS idx_quote_updates_pending_queue;

CREATE INDEX idx_quote_updates_worker_queue
    ON quote_updates (next_attempt_at, created_at)
    WHERE status IN ('pending', 'processing');

CREATE INDEX idx_quote_updates_pair_updated
    ON quote_updates (currency_pair, updated_at DESC)
    WHERE status = 'completed';
