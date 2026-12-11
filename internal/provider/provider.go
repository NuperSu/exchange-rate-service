package provider

import (
	"context"
	"errors"
	"fmt"

	"github.com/shopspring/decimal"
)

// RateProvider fetches the current exchange rate for a directed currency pair.
type RateProvider interface {
	GetRate(ctx context.Context, base, quote string) (decimal.Decimal, error)
}

// Error classifies external provider failures into transient (retryable) and permanent errors.
type Error struct {
	Temporary  bool
	StatusCode int
	Message    string
	Err        error
}

func (e *Error) Error() string {
	if e.StatusCode > 0 {
		if e.Err != nil {
			return fmt.Sprintf("rate provider error (status %d): %s: %v", e.StatusCode, e.Message, e.Err)
		}
		return fmt.Sprintf("rate provider error (status %d): %s", e.StatusCode, e.Message)
	}
	if e.Err != nil {
		return fmt.Sprintf("rate provider error: %s: %v", e.Message, e.Err)
	}
	return fmt.Sprintf("rate provider error: %s", e.Message)
}

func (e *Error) Unwrap() error {
	return e.Err
}

// IsTemporary reports whether an error returned by a RateProvider is likely transient and safe to retry.
func IsTemporary(err error) bool {
	if err == nil {
		return false
	}
	var pErr *Error
	if errors.As(err, &pErr) {
		return pErr.Temporary
	}
	return false
}
