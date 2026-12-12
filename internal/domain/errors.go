package domain

import "errors"

var (
	ErrLeaseLost             = errors.New("processing lease lost")
	ErrNotFound              = errors.New("not found")
	ErrInvalidCurrencyPair   = errors.New("invalid currency pair")
	ErrUnsupportedCurrency   = errors.New("unsupported currency")
	ErrIdempotencyConflict   = errors.New("idempotency key reused with different request parameters")
	ErrInvalidIdempotencyKey = errors.New("invalid idempotency key")
)
