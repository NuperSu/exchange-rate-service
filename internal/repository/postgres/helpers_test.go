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

	"exchange-rate-service/internal/domain"
)

func setupTestRepo(t *testing.T) (*QuoteRepository, *pgxpool.Pool) {
	t.Helper()
	pool := setupTestDatabase(t)
	if err := RunMigrations(context.Background(), pool); err != nil {
		t.Fatalf("run migrations: %v", err)
	}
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
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(admin.Close)
	schema := "test_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := admin.Exec(ctx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Error(err)
		}
	})
	params := u.Query()
	params.Set("search_path", schema)
	u.RawQuery = params.Encode()
	pool, err := NewPool(ctx, u.String(), 10, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	return pool
}

func enqueueAndClaim(t *testing.T, repo *QuoteRepository, pair domain.CurrencyPair) *domain.ClaimedJob {
	t.Helper()
	update, _, err := repo.EnqueueUpdate(t.Context(), pair, "")
	if err != nil {
		t.Fatal(err)
	}
	job, err := repo.ClaimNext(t.Context(), time.Minute)
	if err != nil || job == nil || job.ID != update.ID {
		t.Fatalf("claim=%+v err=%v, want id=%s", job, err, update.ID)
	}
	return job
}

func waitForBlockedQueries(t *testing.T, ctx context.Context, lock pgx.Tx, count int) {
	t.Helper()
	for {
		var blocked int
		err := lock.QueryRow(ctx, `
			SELECT count(DISTINCT pid)
			FROM pg_locks
			WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
		`).Scan(&blocked)
		if err != nil {
			t.Fatal(err)
		}
		if blocked >= count {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}
