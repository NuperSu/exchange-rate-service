package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

func TestIntegrationStaleLeaseCannotWrite(t *testing.T) {
	for _, mode := range []string{"expired", "retry"} {
		t.Run(mode, func(t *testing.T) {
			r, pool := setupTestRepo(t)
			ctx := t.Context()
			first := enqueueAndClaim(t, r, eurUSD)
			id := first.ID
			if mode == "retry" {
				require.NoError(t, r.ScheduleRetry(ctx, id, first.Attempts, time.Hour, "temporary"))
				early, err := r.ClaimNext(ctx, time.Minute)
				require.NoError(t, err)
				require.Nil(t, early)
			}
			_, err := pool.Exec(ctx, "UPDATE quote_updates SET available_at=NOW()-INTERVAL '1 second' WHERE id=$1", id)
			require.NoError(t, err)
			second := claim(t, r, id)
			require.Equal(t, first.Attempts+1, second.Attempts)
			stale := func() {
				t.Helper()
				require.ErrorIs(t, r.CompleteUpdate(ctx, id, first.Attempts, decimal.NewFromInt(9)), domain.ErrLeaseLost)
				require.ErrorIs(t, r.FailUpdate(ctx, id, first.Attempts, "stale"), domain.ErrLeaseLost)
				require.ErrorIs(t, r.ScheduleRetry(ctx, id, first.Attempts, time.Second, "stale"), domain.ErrLeaseLost)
			}
			stale()
			require.NoError(t, r.CompleteUpdate(ctx, id, second.Attempts, decimal.RequireFromString("0.00005441700")))
			stale()
			latest, err := r.GetLatestByPair(ctx, eurUSD)
			require.NoError(t, err)
			require.Equal(t, "0.00005441700", domain.FormatPrice(latest.Price))
			current, err := r.GetUpdateByID(ctx, id)
			require.NoError(t, err)
			require.Equal(t, domain.StatusCompleted, current.Status)
		})
	}
}

func TestIntegrationLeaseStartsAfterLockWait(t *testing.T) {
	for _, mode := range []string{"claim", "retry"} {
		t.Run(mode, func(t *testing.T) {
			r, pool := setupTestRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const delay = time.Minute
			lock, err := pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = lock.Rollback(context.Background()) }()
			// Warm the claim on a separate connection so execution waits on the table lock.
			_, err = r.ClaimNext(ctx, delay)
			require.NoError(t, err)
			u := enqueue(t, r, eurUSD, "", true)
			write := func() error { _, err := r.ClaimNext(ctx, delay); return err }
			if mode == "retry" {
				job := claim(t, r, u.ID)
				write = func() error { return r.ScheduleRetry(ctx, u.ID, job.Attempts, delay, "temporary") }
			}
			_, err = lock.Exec(ctx, "LOCK TABLE quote_updates IN SHARE MODE")
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- write() }()
			waitForBlockedQueries(t, ctx, lock, 1)
			var before, until time.Time
			require.NoError(t, lock.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before))
			require.NoError(t, lock.Rollback(ctx))
			require.NoError(t, <-done)
			require.NoError(t, pool.QueryRow(ctx, "SELECT available_at FROM quote_updates WHERE id=$1", u.ID).Scan(&until))
			require.GreaterOrEqual(t, until.Sub(before), delay)
		})
	}
}

func TestIntegrationClaimSkipsLockedRow(t *testing.T) {
	r, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	first := enqueue(t, r, eurUSD, "", true)
	second := enqueue(t, r, gbpUSD, "", true)
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, "SELECT id FROM quote_updates WHERE id=$1 FOR UPDATE", first.ID)
	require.NoError(t, err)
	job, err := r.ClaimNext(ctx, time.Minute)
	require.NoError(t, err)
	require.NotNil(t, job)
	require.Equal(t, second.ID, job.ID)
}
