package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

var eurUSD = domain.CurrencyPair{Base: "EUR", Quote: "USD"}
var gbpUSD = domain.CurrencyPair{Base: "GBP", Quote: "USD"}

func enqueue(t *testing.T, r *QuoteRepository, pair domain.CurrencyPair, key string, created bool) domain.QuoteUpdate {
	t.Helper()
	u, got, err := r.EnqueueUpdate(t.Context(), pair, key)
	require.NoError(t, err)
	require.Equal(t, created, got)
	return u
}

func claim(t *testing.T, r *QuoteRepository, id uuid.UUID) *domain.ClaimedJob {
	t.Helper()
	j, err := r.ClaimNext(t.Context(), time.Minute)
	require.NoError(t, err)
	require.NotNil(t, j)
	require.Equal(t, id, j.ID)
	return j
}

func TestIntegrationIdempotencyKeyReplayAndConflict(t *testing.T) {
	r, pool := setupTestRepo(t)
	ctx := t.Context()
	first := enqueue(t, r, eurUSD, "older", true)
	require.Equal(t, first.ID, enqueue(t, r, eurUSD, "separate", false).ID)
	require.Equal(t, first.ID, enqueue(t, r, eurUSD, "", false).ID)
	job := claim(t, r, first.ID)
	require.NoError(t, r.CompleteUpdate(ctx, job.ID, job.Attempts, decimal.RequireFromString("21.45230000")))
	var available *time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT available_at FROM quote_updates").Scan(&available))
	require.Nil(t, available)
	replay := enqueue(t, r, eurUSD, "older", false)
	require.Equal(t, first.ID, replay.ID)
	require.Equal(t, domain.StatusCompleted, replay.Status)
	_, _, err := r.EnqueueUpdate(ctx, gbpUSD, "older")
	require.ErrorIs(t, err, domain.ErrIdempotencyConflict)

	newer := enqueue(t, r, eurUSD, "newer", true)
	require.NotEqual(t, first.ID, newer.ID)
	require.Equal(t, replay, enqueue(t, r, eurUSD, "older", false))
	require.Equal(t, newer, enqueue(t, r, eurUSD, "", false))
	var count int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM quote_updates").Scan(&count))
	require.Equal(t, 2, count)
}

func TestIntegrationFailedRefreshPreservesLatest(t *testing.T) {
	r, pool := setupTestRepo(t)
	ctx := t.Context()
	first := enqueueAndClaim(t, r, eurUSD)
	_, err := r.GetLatestByPair(ctx, eurUSD)
	require.ErrorIs(t, err, domain.ErrNotFound)
	price := decimal.RequireFromString("20.50000000")
	require.NoError(t, r.CompleteUpdate(ctx, first.ID, first.Attempts, price))
	completed, err := r.GetUpdateByID(ctx, first.ID)
	require.NoError(t, err)
	require.NotNil(t, completed.FetchedAt)
	refresh := enqueueAndClaim(t, r, eurUSD)
	require.NoError(t, r.FailUpdate(ctx, refresh.ID, refresh.Attempts, "unavailable"))
	failed, err := r.GetUpdateByID(ctx, refresh.ID)
	require.NoError(t, err)
	require.Equal(t, domain.StatusFailed, failed.Status)
	require.Nil(t, failed.Price)
	require.Nil(t, failed.FetchedAt)
	want := domain.LatestQuote{UpdateID: first.ID, CurrencyPair: eurUSD, Price: price, FetchedAt: *completed.FetchedAt}
	latest, err := r.GetLatestByPair(ctx, eurUSD)
	require.NoError(t, err)
	require.Equal(t, want, latest)

	// A larger ID with an older timestamp must also leave the latest price intact.
	older := enqueueAndClaim(t, r, eurUSD)
	require.NoError(t, r.CompleteUpdate(ctx, older.ID, older.Attempts, decimal.RequireFromString("19.99")))
	_, err = pool.Exec(ctx, "UPDATE quote_updates SET fetched_at='2000-01-01' WHERE id=$1", older.ID)
	require.NoError(t, err)
	latest, err = r.GetLatestByPair(ctx, eurUSD)
	require.NoError(t, err)
	require.Equal(t, want, latest)
	empty, err := r.ClaimNext(ctx, time.Minute)
	require.NoError(t, err)
	require.Nil(t, empty)
}

func TestIntegrationEqualFetchedTimeUsesDescendingID(t *testing.T) {
	r, pool := setupTestRepo(t)
	ctx := t.Context()
	var winner string
	for range 4 {
		job := enqueueAndClaim(t, r, eurUSD)
		winner = max(winner, job.ID.String())
		require.NoError(t, r.CompleteUpdate(ctx, job.ID, job.Attempts, decimal.NewFromInt(1)))
	}
	_, err := pool.Exec(ctx, "UPDATE quote_updates SET fetched_at=NOW()")
	require.NoError(t, err)
	latest, err := r.GetLatestByPair(ctx, eurUSD)
	require.NoError(t, err)
	require.Equal(t, winner, latest.UpdateID.String())
}

func TestIntegrationConcurrentStartupMigrations(t *testing.T) {
	pool := setupTestDatabase(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	start := make(chan struct{})
	errs := make(chan error, 6)
	for range cap(errs) {
		go func() { <-start; errs <- RunMigrations(ctx, pool) }()
	}
	close(start)
	for range cap(errs) {
		require.NoError(t, <-errs)
	}
	var versions int
	require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM goose_db_version WHERE version_id=1 AND is_applied").Scan(&versions))
	require.Equal(t, 1, versions)
	enqueue(t, NewQuoteRepository(pool), eurUSD, "startup", true)
}

func TestIntegrationConcurrentEnqueue(t *testing.T) {
	for _, tc := range []struct {
		name, key           string
		requests, conflicts int
	}{
		{"same key", "race", 10, 0}, {"unkeyed", "", 10, 0}, {"cross pair", "conflict", 2, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, pool := setupTestRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			type result struct {
				id      uuid.UUID
				created bool
				err     error
			}
			results := make(chan result, tc.requests)
			start := make(chan struct{})
			// For a cross-pair race, hold both provisional jobs at the key insert.
			var lock pgx.Tx
			if tc.conflicts > 0 {
				lock = lockTable(t, ctx, pool, "idempotency_keys")
			}
			for i := range tc.requests {
				pair := eurUSD
				if lock != nil && i == 1 {
					pair = gbpUSD
				}
				go func() {
					<-start
					u, created, err := r.EnqueueUpdate(ctx, pair, tc.key)
					results <- result{u.ID, created, err}
				}()
			}
			close(start)
			if lock != nil {
				waitForBlockedQueries(t, ctx, lock, 2)
				require.NoError(t, lock.Rollback(ctx))
			}
			var ids []uuid.UUID
			created, conflicts := 0, 0
			for range tc.requests {
				got := <-results
				if errors.Is(got.err, domain.ErrIdempotencyConflict) {
					require.False(t, got.created)
					conflicts++
					continue
				}
				require.NoError(t, got.err)
				ids = append(ids, got.id)
				if got.created {
					created++
				}
			}
			require.Equal(t, tc.conflicts, conflicts)
			require.Equal(t, 1, created)
			var stored uuid.UUID
			var jobs, keys int
			require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM quote_updates").Scan(&jobs))
			require.Equal(t, 1, jobs)
			require.NoError(t, pool.QueryRow(ctx, "SELECT id FROM quote_updates").Scan(&stored))
			for _, id := range ids {
				require.Equal(t, stored, id)
			}
			if tc.key != "" {
				var mapped uuid.UUID
				require.NoError(t, pool.QueryRow(ctx, "SELECT count(*) FROM idempotency_keys").Scan(&keys))
				require.Equal(t, 1, keys)
				require.NoError(t, pool.QueryRow(ctx, "SELECT update_id FROM idempotency_keys WHERE key=$1", tc.key).Scan(&mapped))
				require.Equal(t, stored, mapped)
			}
		})
	}
}

func TestIntegrationActivePairUniqueConstraint(t *testing.T) {
	r, pool := setupTestRepo(t)
	ctx := t.Context()
	u := enqueue(t, r, eurUSD, "", true)
	for _, status := range []string{"pending", "processing"} {
		_, err := pool.Exec(ctx, "INSERT INTO quote_updates (id,currency_pair,status,attempts) VALUES ($1,$2,$3,1)", uuid.New(), eurUSD.String(), status)
		var pgErr *pgconn.PgError
		require.ErrorAs(t, err, &pgErr)
		require.Equal(t, "23505", pgErr.Code)
	}
	job := claim(t, r, u.ID)
	require.NoError(t, r.FailUpdate(ctx, job.ID, job.Attempts, "failed"))
	var available *time.Time
	require.NoError(t, pool.QueryRow(ctx, "SELECT available_at FROM quote_updates").Scan(&available))
	require.Nil(t, available)
	require.NotEqual(t, u.ID, enqueue(t, r, eurUSD, "", true).ID)
}

func TestIntegrationClaimOrdersEligibilityCreationAndID(t *testing.T) {
	r, pool := setupTestRepo(t)
	base := time.Now().UTC().Add(-time.Hour)
	for _, row := range []struct {
		pair               string
		id                 byte
		available, created time.Duration
	}{
		{"EUR/USD", 1, time.Minute, 0}, {"GBP/USD", 4, 0, time.Minute}, {"JPY/USD", 3, 0, 0}, {"CAD/USD", 2, 0, 0}, {"CHF/USD", 5, -time.Minute, 0},
	} {
		_, err := pool.Exec(t.Context(), "INSERT INTO quote_updates (id,currency_pair,available_at,created_at) VALUES ($1,$2,$3,$4)",
			uuid.UUID{15: row.id}, row.pair, base.Add(row.available), base.Add(row.created))
		require.NoError(t, err)
	}
	for _, id := range []byte{5, 2, 3, 4, 1} {
		claim(t, r, uuid.UUID{15: id})
	}
}

func TestIntegrationQuoteConstraints(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	job := enqueue(t, repo, eurUSD, "", true)
	for _, tc := range []struct{ constraint, assignment string }{
		{"valid_currency_pair", "currency_pair = 'EUR/EUR'"},
		{"valid_currency_pair", "currency_pair = 'eur/usd'"},
		{"valid_attempts", "attempts = -1"},
		{"valid_availability", "available_at = NULL"},
		{"valid_result", "price = 1"},
		{"valid_result", "fetched_at = NOW()"},
		{"valid_error", "status = 'failed', attempts = 1, available_at = NULL"},
		{"valid_price", "status = 'completed', attempts = 1, available_at = NULL, fetched_at = NOW(), price = 'NaN'"},
	} {
		_, err := pool.Exec(ctx, "UPDATE quote_updates SET "+tc.assignment+" WHERE id = $1", job.ID)
		if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.ConstraintName != tc.constraint {
			t.Fatalf("%s: expected %s, got %v", tc.assignment, tc.constraint, err)
		}
	}
	_, err := pool.Exec(ctx, "INSERT INTO idempotency_keys (key, update_id) VALUES (repeat('é', 65), $1)", job.ID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.ConstraintName != "valid_key_length" {
		t.Fatalf("expected byte limit for multibyte key, got %v", err)
	}
}

func TestIntegrationOperationErrors(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	check := func(op string, err error) {
		t.Helper()
		require.ErrorIs(t, err, context.Canceled)
		require.True(t, strings.HasPrefix(err.Error(), op+": "), "%s: %v", op, err)
	}
	id := uuid.New()
	_, _, err := repo.EnqueueUpdate(ctx, eurUSD, "key")
	check("lookup idempotency key", err)
	_, _, err = repo.EnqueueUpdate(ctx, eurUSD, "")
	check("enqueue quote update", err)
	_, err = repo.GetUpdateByID(ctx, id)
	check("get quote update by id", err)
	check("complete update", repo.CompleteUpdate(ctx, id, 1, decimal.NewFromInt(1)))
	check("schedule retry", repo.ScheduleRetry(ctx, id, 1, time.Second, "temporary"))
	check("fail update", repo.FailUpdate(ctx, id, 1, "failed"))
	_, err = repo.GetUpdateByID(t.Context(), id)
	require.ErrorIs(t, err, domain.ErrNotFound)
}
