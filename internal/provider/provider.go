package provider

import (
	"context"
	"errors"
	"fmt"

	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

type RateProvider interface {
	GetRate(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error)
}

type Error struct {
	Temporary  bool
	StatusCode int
	Message    string
	Err        error
}

func (e *Error) Error() string {
	message := e.Message
	if e.StatusCode > 0 {
		message = fmt.Sprintf("status %d: %s", e.StatusCode, message)
	}
	if e.Err != nil {
		message += ": " + e.Err.Error()
	}
	return "rate provider error: " + message
}

func (e *Error) Unwrap() error {
	return e.Err
}

func IsTemporary(err error) bool {
	pErr, ok := errors.AsType[*Error](err)
	return ok && pErr.Temporary
}
