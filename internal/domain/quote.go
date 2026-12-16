package domain

import (
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
)

type UpdateStatus string

const (
	StatusPending    UpdateStatus = "pending"
	StatusProcessing UpdateStatus = "processing"
	StatusCompleted  UpdateStatus = "completed"
	StatusFailed     UpdateStatus = "failed"
)

// QuoteUpdate includes a price and database timestamp only after completion.
type QuoteUpdate struct {
	ID           uuid.UUID
	CurrencyPair CurrencyPair
	Status       UpdateStatus
	Price        *decimal.Decimal
	FetchedAt    *time.Time
	CreatedAt    time.Time
}

// ClaimedJob identifies the attempt allowed to write the result.
type ClaimedJob struct {
	ID           uuid.UUID
	CurrencyPair CurrencyPair
	Attempts     int
}

type LatestQuote struct {
	UpdateID     uuid.UUID
	CurrencyPair CurrencyPair
	Price        decimal.Decimal
	FetchedAt    time.Time
}

// FormatPrice preserves the decimal scale of the price, including trailing zeros.
func FormatPrice(price decimal.Decimal) string {
	return price.StringFixed(max(0, -price.Exponent()))
}
