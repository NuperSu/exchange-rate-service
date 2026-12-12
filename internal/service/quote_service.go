package service

import (
	"context"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"exchange-rate-service/internal/domain"
)

const maxIdempotencyKeyLen = 128

// QuoteStore defines persistence operations required by QuoteService.
type QuoteStore interface {
	EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, idempotencyKey string, dedupInFlight bool) (domain.QuoteUpdate, bool, error)
	GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error)
}

// JobNotifier wakes background workers when a new quote update job is persisted.
type JobNotifier interface {
	Notify()
}

// QuoteService orchestrates quote update requests and quote lookups.
type QuoteService struct {
	store                QuoteStore
	validator            *domain.CurrencyValidator
	notifier             JobNotifier
	inFlightDedupEnabled bool
}

// NewQuoteService constructs a QuoteService.
func NewQuoteService(
	store QuoteStore,
	validator *domain.CurrencyValidator,
	notifier JobNotifier,
	inFlightDedupEnabled bool,
) *QuoteService {
	return &QuoteService{
		store:                store,
		validator:            validator,
		notifier:             notifier,
		inFlightDedupEnabled: inFlightDedupEnabled,
	}
}

// RequestUpdate validates the pair and optional idempotency key, persists a pending update job,
// signals background workers, and returns immediately without calling external APIs.
func (s *QuoteService) RequestUpdate(ctx context.Context, rawPair, rawIdempotencyKey string) (domain.QuoteUpdate, error) {
	pair, err := s.validator.Parse(rawPair)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	key, err := sanitizeIdempotencyKey(rawIdempotencyKey)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	update, created, err := s.store.EnqueueUpdate(ctx, pair, key, s.inFlightDedupEnabled)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	if created && s.notifier != nil {
		s.notifier.Notify()
	}

	return update, nil
}

// GetUpdateByID returns a quote update (including status, price, and update time) by its update ID.
func (s *QuoteService) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	return s.store.GetUpdateByID(ctx, id)
}

// GetLatestQuote validates the currency pair and returns the most recently completed quote.
func (s *QuoteService) GetLatestQuote(ctx context.Context, rawPair string) (domain.LatestQuote, error) {
	pair, err := s.validator.Parse(rawPair)
	if err != nil {
		return domain.LatestQuote{}, err
	}
	return s.store.GetLatestByPair(ctx, pair)
}

func sanitizeIdempotencyKey(raw string) (string, error) {
	if !utf8.ValidString(raw) {
		return "", fmt.Errorf("%w: value must be valid UTF-8", domain.ErrInvalidIdempotencyKey)
	}
	key := strings.TrimSpace(raw)
	if key == "" {
		return "", nil
	}
	if len(key) > maxIdempotencyKeyLen {
		return "", fmt.Errorf("%w: length exceeds %d bytes", domain.ErrInvalidIdempotencyKey, maxIdempotencyKeyLen)
	}
	for _, r := range key {
		if unicode.IsControl(r) {
			return "", fmt.Errorf("%w: control characters are not allowed", domain.ErrInvalidIdempotencyKey)
		}
	}
	return key, nil
}
