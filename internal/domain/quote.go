package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

// UpdateStatus represents the lifecycle state of an asynchronous quote update job.
type UpdateStatus string

const (
	StatusPending    UpdateStatus = "pending"
	StatusProcessing UpdateStatus = "processing"
	StatusCompleted  UpdateStatus = "completed"
	StatusFailed     UpdateStatus = "failed"
)

// QuoteUpdate represents a single asynchronous quote update request and its result.
type QuoteUpdate struct {
	ID            uuid.UUID
	CurrencyPair  string
	BaseCurrency  string
	QuoteCurrency string
	Status        UpdateStatus
	Price         *decimal.Decimal
	UpdatedAt     *time.Time
	ErrorMessage  *string
	Attempts      int
	NextAttemptAt time.Time
	LockedUntil   *time.Time
	CreatedAt     time.Time
}

// LatestQuote represents the most recently completed quote for a currency pair.
type LatestQuote struct {
	UpdateID     uuid.UUID
	CurrencyPair string
	Price        decimal.Decimal
	UpdatedAt    time.Time
}

// FormatPrice keeps the provider's fractional digits, including trailing zeros.
func FormatPrice(price decimal.Decimal) string {
	return price.StringFixed(max(0, -price.Exponent()))
}
