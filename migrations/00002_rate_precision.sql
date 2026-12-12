-- +goose Up
ALTER TABLE quote_updates
    ALTER COLUMN price TYPE NUMERIC,
    ADD CONSTRAINT quote_updates_positive_price CHECK (price > 0 AND price < 'Infinity'::numeric) NOT VALID;

ALTER TABLE latest_quotes
    ALTER COLUMN price TYPE NUMERIC,
    ADD CONSTRAINT latest_quotes_positive_price CHECK (price > 0 AND price < 'Infinity'::numeric) NOT VALID;

-- +goose Down
ALTER TABLE latest_quotes
    DROP CONSTRAINT latest_quotes_positive_price,
    ALTER COLUMN price TYPE NUMERIC(20, 8);
ALTER TABLE quote_updates
    DROP CONSTRAINT quote_updates_positive_price,
    ALTER COLUMN price TYPE NUMERIC(20, 8);
