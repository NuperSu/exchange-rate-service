package domain

import "errors"

var (
	// ErrLeaseLost indicates the claimed processing attempt is no longer current.
	ErrLeaseLost = errors.New("processing lease lost")

	// ErrNotFound indicates a requested quote update or latest quote does not exist.
	ErrNotFound = errors.New("not found")

	// ErrInvalidCurrencyPair indicates malformed currency pair input (e.g., missing slash or identical base/quote).
	ErrInvalidCurrencyPair = errors.New("invalid currency pair")

	// ErrUnsupportedCurrency indicates a well-formed currency code that is not enabled in the service.
	ErrUnsupportedCurrency = errors.New("unsupported currency")

	// ErrIdempotencyConflict indicates an Idempotency-Key was reused with a different currency pair.
	ErrIdempotencyConflict = errors.New("idempotency key reused with different request parameters")

	// ErrInvalidIdempotencyKey indicates an Idempotency-Key header exceeds allowed length or contains invalid characters.
	ErrInvalidIdempotencyKey = errors.New("invalid idempotency key")
)
