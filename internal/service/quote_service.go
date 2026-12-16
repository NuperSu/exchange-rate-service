package service

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"exchange-rate-service/internal/domain"
)

const maxIdempotencyKeyLen = 128

type QuoteStore interface {
	EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, idempotencyKey string) (domain.QuoteUpdate, bool, error)
	GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error)
}

type JobNotifier interface {
	Notify()
}

type QuoteService struct {
	store     QuoteStore
	supported []string
	notifier  JobNotifier
}

func NewQuoteService(
	store QuoteStore,
	supported []string,
	notifier JobNotifier,
) *QuoteService {
	return &QuoteService{
		store:     store,
		supported: slices.Clone(supported),
		notifier:  notifier,
	}
}

func (s *QuoteService) RequestUpdate(ctx context.Context, rawPair, rawIdempotencyKey string) (domain.QuoteUpdate, error) {
	pair, err := domain.ParseSupportedPair(rawPair, s.supported)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	key, err := sanitizeIdempotencyKey(rawIdempotencyKey)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	update, created, err := s.store.EnqueueUpdate(ctx, pair, key)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}

	if created && s.notifier != nil {
		s.notifier.Notify()
	}

	return update, nil
}

func (s *QuoteService) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	return s.store.GetUpdateByID(ctx, id)
}

func (s *QuoteService) GetLatestQuote(ctx context.Context, rawPair string) (domain.LatestQuote, error) {
	pair, err := domain.ParseSupportedPair(rawPair, s.supported)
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
