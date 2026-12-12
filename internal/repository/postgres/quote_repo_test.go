package postgres

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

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

func TestIntegrationIdempotencyKeyReplayAndConflict(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

	first, created, err := repo.EnqueueUpdate(ctx, pair, "idem-key-1", true)
	if err != nil {
		t.Fatalf("first EnqueueUpdate: %v", err)
	}
	if !created {
		t.Fatalf("expected created=true on first enqueue")
	}

	price := decimal.RequireFromString("21.45230000")
	now := time.Now().UTC().Truncate(time.Microsecond)
	claim, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || claim == nil || claim.ID != first.ID {
		t.Fatalf("claim = %v, err = %v", claim, err)
	}
	if err := repo.CompleteUpdate(ctx, first.ID, claim.Attempts, price, now); err != nil {
		t.Fatalf("CompleteUpdate: %v", err)
	}

	replay, created, err := repo.EnqueueUpdate(ctx, pair, "idem-key-1", true)
	if err != nil {
		t.Fatalf("replay EnqueueUpdate: %v", err)
	}
	if created {
		t.Errorf("expected created=false on idempotency replay")
	}
	if replay.ID != first.ID || replay.Status != domain.StatusCompleted {
		t.Errorf("replay = %+v, want ID=%v status=completed", replay, first.ID)
	}

	otherPair := domain.CurrencyPair{Base: "USD", Quote: "MXN"}
	if _, _, err := repo.EnqueueUpdate(ctx, otherPair, "idem-key-1", true); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Errorf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestIntegrationInFlightDedupToggle(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

	u1, created1, err := repo.EnqueueUpdate(ctx, pair, "", true)
	if err != nil || !created1 {
		t.Fatalf("u1 failed: created=%v err=%v", created1, err)
	}
	u2, created2, err := repo.EnqueueUpdate(ctx, pair, "separate-key", true)
	if err != nil {
		t.Fatalf("u2 failed: %v", err)
	}
	if created2 || u2.ID != u1.ID {
		t.Errorf("expected dedup to reuse %v (created=false), got %v (created=%v)", u1.ID, u2.ID, created2)
	}

	u3, created3, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatalf("u3 failed: %v", err)
	}
	if !created3 || u3.ID == u1.ID {
		t.Errorf("expected new job when dedup=false, got id=%v created=%v", u3.ID, created3)
	}
}

func TestIntegrationClaimsAndMonotonicLatest(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "USD", Quote: "MXN"}

	j1, _, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatalf("enqueue j1: %v", err)
	}
	j2, _, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatalf("enqueue j2: %v", err)
	}

	c1, err := repo.ClaimNextPending(ctx, 30*time.Second)
	if err != nil || c1 == nil {
		t.Fatalf("claim c1: job=%v err=%v", c1, err)
	}
	c2, err := repo.ClaimNextPending(ctx, 30*time.Second)
	if err != nil || c2 == nil {
		t.Fatalf("claim c2: job=%v err=%v", c2, err)
	}
	if c1.ID == c2.ID {
		t.Fatalf("expected distinct jobs claimed, both got %v", c1.ID)
	}
	c3, err := repo.ClaimNextPending(ctx, 30*time.Second)
	if err != nil || c3 != nil {
		t.Fatalf("expected nil on empty queue, got job=%v err=%v", c3, err)
	}

	newerTime := time.Now().UTC().Truncate(time.Microsecond)
	olderTime := newerTime.Add(-5 * time.Second)

	if err := repo.CompleteUpdate(ctx, j2.ID, 1, decimal.RequireFromString("20.50000000"), newerTime); err != nil {
		t.Fatalf("complete j2: %v", err)
	}
	if err := repo.CompleteUpdate(ctx, j1.ID, 1, decimal.RequireFromString("19.99000000"), olderTime); err != nil {
		t.Fatalf("complete j1: %v", err)
	}

	latest, err := repo.GetLatestByPair(ctx, pair)
	if err != nil {
		t.Fatalf("GetLatestByPair: %v", err)
	}
	if latest.UpdateID != j2.ID || !latest.Price.Equal(decimal.RequireFromString("20.5")) {
		t.Errorf("latest = %+v, want update_id=%v price=20.5", latest, j2.ID)
	}
}

func TestIntegrationConcurrentStartupMigrations(t *testing.T) {
	pool := setupTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const instances = 6
	start := make(chan struct{})
	errs := make(chan error, instances)
	for range instances {
		go func() {
			<-start
			errs <- RunMigrations(ctx, pool)
		}()
	}
	close(start)
	for range instances {
		if err := <-errs; err != nil {
			t.Errorf("concurrent startup migration: %v", err)
		}
	}
	if t.Failed() {
		return
	}
	var versions int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM goose_db_version WHERE version_id = 1 AND is_applied`).Scan(&versions); err != nil {
		t.Fatal(err)
	}
	if versions != 1 {
		t.Fatalf("applied initial migration count = %d, want 1", versions)
	}
	repo := NewQuoteRepository(pool)
	if _, _, err := repo.EnqueueUpdate(ctx, domain.CurrencyPair{Base: "EUR", Quote: "USD"}, "startup", true); err != nil {
		t.Fatalf("enqueue after concurrent startup: %v", err)
	}
}

func TestIntegrationConcurrentEnqueue(t *testing.T) {
	for _, tc := range []struct {
		name, key string
		dedup     bool
	}{
		{"same idempotency key", "race-key", false},
		{"unkeyed in-flight deduplication", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, pool := setupTestRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
			const requests = 10
			type result struct {
				id      uuid.UUID
				created bool
				err     error
			}
			results := make(chan result, requests)
			start := make(chan struct{})
			for range requests {
				go func() {
					<-start
					u, created, err := repo.EnqueueUpdate(ctx, pair, tc.key, tc.dedup)
					results <- result{u.ID, created, err}
				}()
			}
			close(start)
			var id uuid.UUID
			createdCount := 0
			for i := range requests {
				got := <-results
				if got.err != nil {
					t.Fatal(got.err)
				}
				if i == 0 {
					id = got.id
				}
				if got.id != id {
					t.Fatalf("enqueue returned %s, want %s", got.id, id)
				}
				if got.created {
					createdCount++
				}
			}
			var count int
			if err := pool.QueryRow(ctx, `SELECT count(*) FROM quote_updates`).Scan(&count); err != nil {
				t.Fatal(err)
			}
			if count != 1 || createdCount != 1 {
				t.Fatalf("rows=%d created=%d, want 1 each", count, createdCount)
			}
		})
	}
}

func TestIntegrationFailedRefreshPreservesLatest(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := t.Context()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	first := enqueueAndClaim(t, repo, pair)
	if _, err := repo.GetLatestByPair(ctx, pair); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("latest before completion: %v", err)
	}
	price := decimal.RequireFromString("1.234500")
	fetchedAt := time.Now().UTC().Truncate(time.Microsecond)
	if err := repo.CompleteUpdate(ctx, first.ID, first.Attempts, price, fetchedAt); err != nil {
		t.Fatal(err)
	}
	refresh := enqueueAndClaim(t, repo, pair)
	if err := repo.FailUpdate(ctx, refresh.ID, refresh.Attempts, "provider unavailable"); err != nil {
		t.Fatal(err)
	}
	failed, err := repo.GetUpdateByID(ctx, refresh.ID)
	if err != nil || failed.Status != domain.StatusFailed || failed.Price != nil || failed.UpdatedAt != nil {
		t.Fatalf("failed=%+v err=%v", failed, err)
	}
	latest, err := repo.GetLatestByPair(ctx, pair)
	if err != nil || latest.UpdateID != first.ID || !latest.Price.Equal(price) || !latest.UpdatedAt.Equal(fetchedAt) {
		t.Fatalf("latest=%+v err=%v", latest, err)
	}
}

func TestIntegrationFutureRetryIsNotClaimed(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	job := enqueueAndClaim(t, repo, domain.CurrencyPair{Base: "EUR", Quote: "USD"})
	if err := repo.ScheduleRetry(ctx, job.ID, job.Attempts, time.Now().Add(time.Hour), "temporary"); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || claimed != nil {
		t.Fatalf("early claim=%+v err=%v", claimed, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE quote_updates SET next_attempt_at=NOW()-INTERVAL '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err = repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || claimed == nil || claimed.ID != job.ID || claimed.Attempts != job.Attempts+1 {
		t.Fatalf("due claim=%+v err=%v", claimed, err)
	}
}

func TestIntegrationEqualFetchedTimeUsesDescendingID(t *testing.T) {
	for _, order := range []string{"ascending", "descending"} {
		t.Run(order, func(t *testing.T) {
			repo, _ := setupTestRepo(t)
			pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
			jobs := []*domain.ClaimedJob{enqueueAndClaim(t, repo, pair), enqueueAndClaim(t, repo, pair)}
			if jobs[0].ID.String() > jobs[1].ID.String() {
				jobs[0], jobs[1] = jobs[1], jobs[0]
			}
			winner := jobs[1].ID
			if order == "descending" {
				jobs[0], jobs[1] = jobs[1], jobs[0]
			}
			fetchedAt := time.Now().UTC().Truncate(time.Microsecond)
			for _, job := range jobs {
				price := decimal.NewFromInt(1)
				if job.ID == winner {
					price = decimal.NewFromInt(2)
				}
				if err := repo.CompleteUpdate(t.Context(), job.ID, job.Attempts, price, fetchedAt); err != nil {
					t.Fatal(err)
				}
			}
			latest, err := repo.GetLatestByPair(t.Context(), pair)
			if err != nil || latest.UpdateID != winner || !latest.Price.Equal(decimal.NewFromInt(2)) {
				t.Fatalf("latest=%+v err=%v, want id=%s price=2", latest, err, winner)
			}
		})
	}
}

func enqueueAndClaim(t *testing.T, repo *QuoteRepository, pair domain.CurrencyPair) *domain.ClaimedJob {
	t.Helper()
	update, _, err := repo.EnqueueUpdate(t.Context(), pair, "", false)
	if err != nil {
		t.Fatal(err)
	}
	job, err := repo.ClaimNextPending(t.Context(), time.Minute)
	if err != nil || job == nil || job.ID != update.ID {
		t.Fatalf("claim=%+v err=%v, want id=%s", job, err, update.ID)
	}
	return job
}
