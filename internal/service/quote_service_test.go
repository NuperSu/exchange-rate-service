package service

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

type fakeQuoteStore struct {
	enqueueFn   func(ctx context.Context, pair domain.CurrencyPair, key string, dedup bool) (domain.QuoteUpdate, bool, error)
	getByIDFn   func(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	getLatestFn func(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error)
}

func (f *fakeQuoteStore) EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, key string, dedup bool) (domain.QuoteUpdate, bool, error) {
	return f.enqueueFn(ctx, pair, key, dedup)
}

func (f *fakeQuoteStore) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	return f.getByIDFn(ctx, id)
}

func (f *fakeQuoteStore) GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	return f.getLatestFn(ctx, pair)
}

type fakeNotifier struct {
	count int
}

func (n *fakeNotifier) Notify() {
	n.count++
}

func TestRequestUpdateSuccessAndNotify(t *testing.T) {
	wantID := uuid.New()
	var gotPair domain.CurrencyPair
	var gotKey string
	var gotDedup bool

	store := &fakeQuoteStore{
		enqueueFn: func(_ context.Context, pair domain.CurrencyPair, key string, dedup bool) (domain.QuoteUpdate, bool, error) {
			gotPair = pair
			gotKey = key
			gotDedup = dedup
			return domain.QuoteUpdate{
				ID:           wantID,
				CurrencyPair: pair,
				Status:       domain.StatusPending,
			}, true, nil
		},
	}
	notifier := &fakeNotifier{}
	svc := NewQuoteService(store, domain.NewCurrencyValidator([]string{"USD", "EUR", "MXN"}), notifier, true)

	got, err := svc.RequestUpdate(context.Background(), "eur/mxn", "  idem-123  ")
	if err != nil {
		t.Fatalf("RequestUpdate() unexpected error: %v", err)
	}
	if got.ID != wantID {
		t.Errorf("ID = %v, want %v", got.ID, wantID)
	}
	if gotPair.String() != "EUR/MXN" {
		t.Errorf("pair = %q, want EUR/MXN", gotPair.String())
	}
	if gotKey != "idem-123" {
		t.Errorf("key = %q, want idem-123", gotKey)
	}
	if !gotDedup {
		t.Errorf("dedup = false, want true")
	}
	if notifier.count != 1 {
		t.Errorf("notifier.count = %d, want 1", notifier.count)
	}
}

func TestRequestUpdateDoesNotNotifyOnReplayOrDedup(t *testing.T) {
	store := &fakeQuoteStore{
		enqueueFn: func(_ context.Context, pair domain.CurrencyPair, _ string, _ bool) (domain.QuoteUpdate, bool, error) {
			return domain.QuoteUpdate{
				ID:           uuid.New(),
				CurrencyPair: pair,
				Status:       domain.StatusPending,
			}, false, nil
		},
	}
	notifier := &fakeNotifier{}
	svc := NewQuoteService(store, domain.NewCurrencyValidator([]string{"USD", "EUR", "MXN"}), notifier, true)

	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", "idem-1"); err != nil {
		t.Fatalf("RequestUpdate() unexpected error: %v", err)
	}
	if notifier.count != 0 {
		t.Errorf("notifier.count = %d, want 0 when reusing existing job", notifier.count)
	}
}

func TestRequestUpdateValidationErrors(t *testing.T) {
	svc := NewQuoteService(&fakeQuoteStore{}, domain.NewCurrencyValidator([]string{"USD", "EUR", "MXN"}), nil, true)

	if _, err := svc.RequestUpdate(context.Background(), "GBP/MXN", ""); !errors.Is(err, domain.ErrUnsupportedCurrency) {
		t.Errorf("expected ErrUnsupportedCurrency, got %v", err)
	}
	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", strings.Repeat("a", 129)); !errors.Is(err, domain.ErrInvalidIdempotencyKey) {
		t.Errorf("expected ErrInvalidIdempotencyKey for long key, got %v", err)
	}
	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", "bad\nkey"); !errors.Is(err, domain.ErrInvalidIdempotencyKey) {
		t.Errorf("expected ErrInvalidIdempotencyKey for control char, got %v", err)
	}
	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", string([]byte{0xff})); !errors.Is(err, domain.ErrInvalidIdempotencyKey) {
		t.Errorf("expected ErrInvalidIdempotencyKey for invalid UTF-8, got %v", err)
	}
	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", strings.Repeat("é", 65)); !errors.Is(err, domain.ErrInvalidIdempotencyKey) {
		t.Errorf("expected ErrInvalidIdempotencyKey for key over 128 bytes, got %v", err)
	}
}

func TestGetLatestQuoteNormalizesPair(t *testing.T) {
	now := time.Now().UTC()
	wantPrice := decimal.RequireFromString("21.45")
	var capturedPair domain.CurrencyPair

	store := &fakeQuoteStore{
		getLatestFn: func(_ context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
			capturedPair = pair
			return domain.LatestQuote{
				UpdateID:     uuid.New(),
				CurrencyPair: pair,
				Price:        wantPrice,
				UpdatedAt:    now,
			}, nil
		},
	}
	svc := NewQuoteService(store, domain.NewCurrencyValidator([]string{"USD", "EUR", "MXN"}), nil, true)

	got, err := svc.GetLatestQuote(context.Background(), " usd/mxn ")
	if err != nil {
		t.Fatalf("GetLatestQuote() unexpected error: %v", err)
	}
	if capturedPair.String() != "USD/MXN" {
		t.Errorf("capturedPair = %q, want USD/MXN", capturedPair.String())
	}
	if !got.Price.Equal(wantPrice) {
		t.Errorf("Price = %s, want %s", got.Price, wantPrice)
	}
}
