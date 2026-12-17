package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

type store struct {
	QuoteStore
	id            uuid.UUID
	key           string
	created       bool
	err           error
	notifications int
}

func (s *store) Notify() { s.notifications++ }
func (s *store) EnqueueUpdate(_ context.Context, pair domain.CurrencyPair, key string) (domain.QuoteUpdate, bool, error) {
	s.key = key
	return domain.QuoteUpdate{ID: s.id, CurrencyPair: pair}, s.created, s.err
}
func (s *store) GetLatestByPair(_ context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	return domain.LatestQuote{CurrencyPair: pair, Price: decimal.RequireFromString("21.45")}, nil
}

func TestQuoteService(t *testing.T) {
	db := &store{id: uuid.New(), created: true}
	svc := NewQuoteService(db, []string{"USD", "EUR", "MXN"}, db)
	ctx := t.Context()
	key := strings.Repeat("é", 64)
	got, err := svc.RequestUpdate(ctx, "eur/mxn", "  "+key+"  ")
	require.NoError(t, err)
	require.Equal(t, db.id, got.ID)
	require.Equal(t, "EUR/MXN", got.CurrencyPair.String())
	require.Equal(t, key, db.key)
	require.Equal(t, 1, db.notifications)
	db.created = false
	_, err = svc.RequestUpdate(ctx, "EUR/MXN", key)
	require.NoError(t, err)
	db.created, db.err = true, errors.New("enqueue failed")
	got, err = svc.RequestUpdate(ctx, "EUR/MXN", key)
	require.ErrorIs(t, err, db.err)
	require.Zero(t, got)
	require.Equal(t, 1, db.notifications)

	_, err = svc.RequestUpdate(ctx, "GBP/MXN", "")
	require.ErrorIs(t, err, domain.ErrUnsupportedCurrency)
	for _, bad := range []string{strings.Repeat("a", 129), "bad\nkey", "\xff", strings.Repeat("é", 65)} {
		_, err = svc.RequestUpdate(ctx, "EUR/MXN", bad)
		require.ErrorIs(t, err, domain.ErrInvalidIdempotencyKey)
	}
	latest, err := svc.GetLatestQuote(ctx, " usd/mxn ")
	require.NoError(t, err)
	require.Equal(t, "USD/MXN", latest.CurrencyPair.String())
	require.Equal(t, "21.45", latest.Price.String())
}
