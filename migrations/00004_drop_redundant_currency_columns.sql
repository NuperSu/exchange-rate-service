-- +goose Up
ALTER TABLE quote_updates
    DROP COLUMN base_currency,
    DROP COLUMN quote_currency;

-- +goose Down
ALTER TABLE quote_updates
    ADD COLUMN base_currency CHAR(3),
    ADD COLUMN quote_currency CHAR(3);

UPDATE quote_updates
SET base_currency = split_part(currency_pair, '/', 1),
    quote_currency = split_part(currency_pair, '/', 2);

ALTER TABLE quote_updates
    ALTER COLUMN base_currency SET NOT NULL,
    ALTER COLUMN quote_currency SET NOT NULL;
