package postgres

import (
	"context"
	"errors"
	"net/url"
	"os"
	"strings"
	"sync"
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

	// Complete the job and verify the idempotency key still replays the original update ID even after completion.
	price := decimal.RequireFromString("21.45230000")
	now := time.Now().UTC().Truncate(time.Microsecond)
	claim, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || claim == nil || claim.ID != first.ID {
		t.Fatalf("claim = %v, err = %v", claim, err)
	}
	if err := repo.CompleteUpdate(ctx, first.ID, claim.Attempts, pair, price, now); err != nil {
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

	// Reusing the key with a different pair must return ErrIdempotencyConflict.
	otherPair := domain.CurrencyPair{Base: "USD", Quote: "MXN"}
	if _, _, err := repo.EnqueueUpdate(ctx, otherPair, "idem-key-1", true); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Errorf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestIntegrationConcurrentIdempotencyKeyRace(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "USD", Quote: "EUR"}

	const workers = 10
	ids := make([]uuid.UUID, workers)
	errs := make([]error, workers)

	var wg sync.WaitGroup
	wg.Add(workers)
	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			// Disable in-flight dedup to specifically exercise the idempotency_keys primary-key race path.
			u, _, err := repo.EnqueueUpdate(ctx, pair, "race-key-1", false)
			ids[i] = u.ID
			errs[i] = err
		}()
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
		if ids[i] != ids[0] {
			t.Errorf("goroutine %d got id %v, want %v", i, ids[i], ids[0])
		}
	}

	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM quote_updates`).Scan(&count); err != nil {
		t.Fatalf("count quote_updates: %v", err)
	}
	if count != 1 {
		t.Errorf("quote_updates count = %d, want 1", count)
	}
}

func TestIntegrationInFlightDedupToggle(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

	// With dedup enabled: concurrent/repeated unkeyed requests share one in-flight job.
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

	// With dedup disabled: an unkeyed request creates a distinct update job even while u1 is pending.
	u3, created3, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatalf("u3 failed: %v", err)
	}
	if !created3 || u3.ID == u1.ID {
		t.Errorf("expected new job when dedup=false, got id=%v created=%v", u3.ID, created3)
	}
}

func TestIntegrationSkipLockedAndMonotonicLatest(t *testing.T) {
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

	// Complete j2 with a newer timestamp first, then j1 with an older timestamp; latest must keep j2.
	newerTime := time.Now().UTC().Truncate(time.Microsecond)
	olderTime := newerTime.Add(-5 * time.Second)

	if err := repo.CompleteUpdate(ctx, j2.ID, 1, pair, decimal.RequireFromString("20.50000000"), newerTime); err != nil {
		t.Fatalf("complete j2: %v", err)
	}
	if err := repo.CompleteUpdate(ctx, j1.ID, 1, pair, decimal.RequireFromString("19.99000000"), olderTime); err != nil {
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
