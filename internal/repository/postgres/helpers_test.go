package postgres

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

func setupTestRepo(t *testing.T) (*QuoteRepository, *pgxpool.Pool) {
	t.Helper()
	pool := setupTestDatabase(t)
	require.NoError(t, RunMigrations(t.Context(), pool))
	return NewQuoteRepository(pool), pool
}

func setupTestDatabase(t *testing.T) *pgxpool.Pool {
	t.Helper()
	if os.Getenv("INTEGRATION_TEST") != "1" {
		t.Skip("set INTEGRATION_TEST=1 to run PostgreSQL integration tests")
	}

	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Fatal("set TEST_DATABASE_URL to a disposable PostgreSQL URL")
	}
	u, err := url.Parse(dsn)
	if err != nil || (u.Scheme != "postgres" && u.Scheme != "postgresql") {
		t.Fatal("invalid TEST_DATABASE_URL")
	}
	ctx := context.Background()
	admin, err := NewPool(ctx, dsn, 2, 0)
	require.NoError(t, err)
	t.Cleanup(admin.Close)
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	params := u.Query()
	params.Set("search_path", schema)
	u.RawQuery = params.Encode()
	pool, err := NewPool(ctx, u.String(), 10, 1)
	require.NoError(t, err)
	t.Cleanup(pool.Close)

	return pool
}

func scalar[T any](t *testing.T, ctx context.Context, db queryRower, sql string, args ...any) T {
	t.Helper()
	var v T
	require.NoError(t, db.QueryRow(ctx, sql, args...).Scan(&v))
	return v
}

func enqueueAndClaim(t *testing.T, repo *QuoteRepository, pair domain.CurrencyPair) *domain.ClaimedJob {
	t.Helper()
	return claim(t, repo, enqueue(t, repo, pair, "", true).ID)
}

func receive[T any](t *testing.T, ch <-chan T, timeout time.Duration) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(timeout):
		t.Fatal("timed out waiting for result")
	}
	var zero T
	return zero
}

func waitForBlockedQueries(t *testing.T, ctx context.Context, lock pgx.Tx, count int) {
	t.Helper()
	for {
		blocked := scalar[int](t, ctx, lock, `
			SELECT count(DISTINCT pid)
			FROM pg_locks
			WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
		`)
		if blocked >= count {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func lockTable(t *testing.T, ctx context.Context, pool *pgxpool.Pool, table string) pgx.Tx {
	t.Helper()
	tx, err := pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	_, err = tx.Exec(ctx, "LOCK TABLE "+pgx.Identifier{table}.Sanitize()+" IN SHARE MODE")
	require.NoError(t, err)
	return tx
}
