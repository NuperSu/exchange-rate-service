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
	enqueueFn   func(ctx context.Context, pair domain.CurrencyPair, key string) (domain.QuoteUpdate, bool, error)
	getByIDFn   func(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	getLatestFn func(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error)
}

func (f *fakeQuoteStore) EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, key string) (domain.QuoteUpdate, bool, error) {
	return f.enqueueFn(ctx, pair, key)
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

	store := &fakeQuoteStore{
		enqueueFn: func(_ context.Context, pair domain.CurrencyPair, key string) (domain.QuoteUpdate, bool, error) {
			gotPair = pair
			gotKey = key
			return domain.QuoteUpdate{
				ID:           wantID,
				CurrencyPair: pair,
				Status:       domain.StatusPending,
			}, true, nil
		},
	}
	notifier := &fakeNotifier{}
	svc := NewQuoteService(store, []string{"USD", "EUR", "MXN"}, notifier)

	wantKey := strings.Repeat("é", 64) // 128 bytes after trimming.
	got, err := svc.RequestUpdate(t.Context(), "eur/mxn", "  "+wantKey+"  ")
	if err != nil {
		t.Fatalf("RequestUpdate() unexpected error: %v", err)
	}
	if got.ID != wantID {
		t.Errorf("ID = %v, want %v", got.ID, wantID)
	}
	if gotPair.String() != "EUR/MXN" {
		t.Errorf("pair = %q, want EUR/MXN", gotPair.String())
	}
	if gotKey != wantKey {
		t.Errorf("key = %q, want %q", gotKey, wantKey)
	}
	if notifier.count != 1 {
		t.Errorf("notifier.count = %d, want 1", notifier.count)
	}
}

func TestRequestUpdateDoesNotNotifyOnReplayOrDedup(t *testing.T) {
	store := &fakeQuoteStore{
		enqueueFn: func(_ context.Context, pair domain.CurrencyPair, _ string) (domain.QuoteUpdate, bool, error) {
			return domain.QuoteUpdate{
				ID:           uuid.New(),
				CurrencyPair: pair,
				Status:       domain.StatusPending,
			}, false, nil
		},
	}
	notifier := &fakeNotifier{}
	svc := NewQuoteService(store, []string{"USD", "EUR", "MXN"}, notifier)

	if _, err := svc.RequestUpdate(context.Background(), "EUR/MXN", "idem-1"); err != nil {
		t.Fatalf("RequestUpdate() unexpected error: %v", err)
	}
	if notifier.count != 0 {
		t.Errorf("notifier.count = %d, want 0 when reusing existing job", notifier.count)
	}
}

func TestRequestUpdateEnqueueErrorDoesNotNotify(t *testing.T) {
	wantErr := errors.New("enqueue failed")
	store := &fakeQuoteStore{
		enqueueFn: func(context.Context, domain.CurrencyPair, string) (domain.QuoteUpdate, bool, error) {
			return domain.QuoteUpdate{}, false, wantErr
		},
	}
	notifier := &fakeNotifier{}
	svc := NewQuoteService(store, []string{"USD", "EUR", "MXN"}, notifier)

	_, err := svc.RequestUpdate(context.Background(), "EUR/MXN", "idem-1")
	if !errors.Is(err, wantErr) {
		t.Errorf("RequestUpdate() error = %v, want %v", err, wantErr)
	}
	if notifier.count != 0 {
		t.Errorf("notifier.count = %d, want 0", notifier.count)
	}
}

func TestRequestUpdateValidationErrors(t *testing.T) {
	svc := NewQuoteService(&fakeQuoteStore{}, []string{"USD", "EUR", "MXN"}, nil)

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
				FetchedAt:    now,
			}, nil
		},
	}
	svc := NewQuoteService(store, []string{"USD", "EUR", "MXN"}, nil)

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
