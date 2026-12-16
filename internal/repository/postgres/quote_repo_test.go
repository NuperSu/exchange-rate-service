package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

func TestIntegrationIdempotencyKeyReplayAndConflict(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

	first, created, err := repo.EnqueueUpdate(ctx, pair, "idem-key-1")
	if err != nil {
		t.Fatalf("first EnqueueUpdate: %v", err)
	}
	if !created {
		t.Fatalf("expected created=true on first enqueue")
	}

	price := decimal.RequireFromString("21.45230000")
	claim, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || claim == nil || claim.ID != first.ID {
		t.Fatalf("claim = %v, err = %v", claim, err)
	}
	if err := repo.CompleteUpdate(ctx, first.ID, claim.Attempts, price); err != nil {
		t.Fatalf("CompleteUpdate: %v", err)
	}

	var availableAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT available_at FROM quote_updates WHERE id=$1`, first.ID).Scan(&availableAt); err != nil || availableAt != nil {
		t.Fatalf("completed available_at=%v err=%v", availableAt, err)
	}

	replay, created, err := repo.EnqueueUpdate(ctx, pair, "idem-key-1")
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
	if _, _, err := repo.EnqueueUpdate(ctx, otherPair, "idem-key-1"); !errors.Is(err, domain.ErrIdempotencyConflict) {
		t.Errorf("expected ErrIdempotencyConflict, got %v", err)
	}
}

func TestIntegrationSingleActiveJobPerPair(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

	u1, created1, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil || !created1 {
		t.Fatalf("u1 failed: created=%v err=%v", created1, err)
	}
	u2, created2, err := repo.EnqueueUpdate(ctx, pair, "separate-key")
	if err != nil {
		t.Fatalf("u2 failed: %v", err)
	}
	if created2 || u2.ID != u1.ID {
		t.Errorf("expected dedup to reuse %v (created=false), got %v (created=%v)", u1.ID, u2.ID, created2)
	}

	u3, created3, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil {
		t.Fatalf("u3 failed: %v", err)
	}
	if created3 || u3.ID != u1.ID {
		t.Errorf("expected active job reuse, got id=%v created=%v", u3.ID, created3)
	}
}

func TestIntegrationClaimsAndMonotonicLatest(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "USD", Quote: "MXN"}

	j1 := enqueueAndClaim(t, repo, pair)
	if err := repo.CompleteUpdate(ctx, j1.ID, j1.Attempts, decimal.RequireFromString("20.50000000")); err != nil {
		t.Fatal(err)
	}
	j2 := enqueueAndClaim(t, repo, pair)
	if err := repo.CompleteUpdate(ctx, j2.ID, j2.Attempts, decimal.RequireFromString("19.99000000")); err != nil {
		t.Fatal(err)
	}
	// Make the second job older by timestamp to distinguish time ordering from ID ordering.
	if _, err := pool.Exec(ctx, `UPDATE quote_updates SET fetched_at = '2000-01-01T00:00:00Z' WHERE id = $1`, j2.ID); err != nil {
		t.Fatal(err)
	}
	if claimed, err := repo.ClaimNext(ctx, time.Minute); err != nil || claimed != nil {
		t.Fatalf("empty queue claim=%+v err=%v", claimed, err)
	}

	latest, err := repo.GetLatestByPair(ctx, pair)
	if err != nil {
		t.Fatalf("GetLatestByPair: %v", err)
	}
	if latest.UpdateID != j1.ID || !latest.Price.Equal(decimal.RequireFromString("20.5")) {
		t.Errorf("latest = %+v, want update_id=%v price=20.5", latest, j1.ID)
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
	if _, _, err := repo.EnqueueUpdate(ctx, domain.CurrencyPair{Base: "EUR", Quote: "USD"}, "startup"); err != nil {
		t.Fatalf("enqueue after concurrent startup: %v", err)
	}
}

func TestIntegrationConcurrentEnqueue(t *testing.T) {
	for _, tc := range []struct {
		name, key string
	}{
		{"same idempotency key", "race-key"},
		{"unkeyed in-flight deduplication", ""},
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
					u, created, err := repo.EnqueueUpdate(ctx, pair, tc.key)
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
			if tc.key != "" {
				var mappedID uuid.UUID
				if err := pool.QueryRow(ctx, "SELECT update_id FROM idempotency_keys WHERE key = $1", tc.key).Scan(&mappedID); err != nil {
					t.Fatal(err)
				}
				if mappedID != id {
					t.Fatalf("key maps to %s, want %s", mappedID, id)
				}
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
	if err := repo.CompleteUpdate(ctx, first.ID, first.Attempts, price); err != nil {
		t.Fatal(err)
	}
	completed, err := repo.GetUpdateByID(ctx, first.ID)
	if err != nil || completed.FetchedAt == nil {
		t.Fatalf("completed=%+v err=%v", completed, err)
	}
	refresh := enqueueAndClaim(t, repo, pair)
	if err := repo.FailUpdate(ctx, refresh.ID, refresh.Attempts, "provider unavailable"); err != nil {
		t.Fatal(err)
	}
	failed, err := repo.GetUpdateByID(ctx, refresh.ID)
	if err != nil || failed.Status != domain.StatusFailed || failed.Price != nil || failed.FetchedAt != nil {
		t.Fatalf("failed=%+v err=%v", failed, err)
	}
	latest, err := repo.GetLatestByPair(ctx, pair)
	if err != nil || latest.UpdateID != first.ID || !latest.Price.Equal(price) || !latest.FetchedAt.Equal(*completed.FetchedAt) {
		t.Fatalf("latest=%+v err=%v", latest, err)
	}
}

func TestIntegrationFutureRetryIsNotClaimed(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	job := enqueueAndClaim(t, repo, domain.CurrencyPair{Base: "EUR", Quote: "USD"})
	if err := repo.ScheduleRetry(ctx, job.ID, job.Attempts, time.Hour, "temporary"); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || claimed != nil {
		t.Fatalf("early claim=%+v err=%v", claimed, err)
	}
	if _, err := pool.Exec(ctx, `UPDATE quote_updates SET available_at=NOW()-INTERVAL '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err = repo.ClaimNext(ctx, time.Minute)
	if err != nil || claimed == nil || claimed.ID != job.ID || claimed.Attempts != job.Attempts+1 {
		t.Fatalf("due claim=%+v err=%v", claimed, err)
	}
}

func TestIntegrationEqualFetchedTimeUsesDescendingID(t *testing.T) {
	repo, pool := setupTestRepo(t)
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	var winner uuid.UUID
	for range 4 {
		job := enqueueAndClaim(t, repo, pair)
		if job.ID.String() > winner.String() {
			winner = job.ID
		}
		if err := repo.CompleteUpdate(t.Context(), job.ID, job.Attempts, decimal.NewFromInt(1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := pool.Exec(t.Context(), `UPDATE quote_updates SET fetched_at = NOW() WHERE currency_pair = $1`, pair.String()); err != nil {
		t.Fatal(err)
	}
	latest, err := repo.GetLatestByPair(t.Context(), pair)
	if err != nil || latest.UpdateID != winner {
		t.Fatalf("latest=%+v err=%v, want id=%s", latest, err, winner)
	}
}

func TestIntegrationActivePairUniqueConstraint(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	job, _, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, status := range []string{"pending", "processing"} {
		_, err := pool.Exec(ctx, `INSERT INTO quote_updates (id, currency_pair, status, available_at, attempts) VALUES ($1, $2, $3, NOW(), 1)`, uuid.New(), pair.String(), status)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != "23505" {
			t.Fatalf("duplicate %s insert: %v, want unique violation", status, err)
		}
	}
	claim, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || claim == nil || claim.ID != job.ID {
		t.Fatalf("claim=%+v err=%v", claim, err)
	}
	if err := repo.FailUpdate(ctx, claim.ID, claim.Attempts, "failed"); err != nil {
		t.Fatal(err)
	}
	var availableAt *time.Time
	if err := pool.QueryRow(ctx, `SELECT available_at FROM quote_updates WHERE id=$1`, job.ID).Scan(&availableAt); err != nil || availableAt != nil {
		t.Fatalf("terminal available_at=%v err=%v", availableAt, err)
	}
	if next, created, err := repo.EnqueueUpdate(ctx, pair, ""); err != nil || !created || next.ID == job.ID {
		t.Fatalf("enqueue after failure=%+v created=%v err=%v", next, created, err)
	}
}

func TestIntegrationClaimOrdersEligibilityCreationAndID(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	baseTime := time.Now().UTC().Add(-time.Hour).Truncate(time.Microsecond)
	ids := []uuid.UUID{
		uuid.MustParse("00000000-0000-0000-0000-000000000001"),
		uuid.MustParse("00000000-0000-0000-0000-000000000004"),
		uuid.MustParse("00000000-0000-0000-0000-000000000003"),
		uuid.MustParse("00000000-0000-0000-0000-000000000002"),
		uuid.MustParse("00000000-0000-0000-0000-000000000005"),
	}
	for i, pair := range []string{"EUR/USD", "GBP/USD", "JPY/USD", "CAD/USD", "CHF/USD"} {
		availableAt, createdAt := baseTime, baseTime
		if i == 0 {
			availableAt = baseTime.Add(time.Minute)
		}
		if i == 4 {
			availableAt = baseTime.Add(-time.Minute)
		}
		if i == 1 {
			createdAt = baseTime.Add(time.Minute)
		}
		if _, err := pool.Exec(ctx, `INSERT INTO quote_updates (id, currency_pair, status, available_at, created_at) VALUES ($1, $2, 'pending', $3, $4)`, ids[i], pair, availableAt, createdAt); err != nil {
			t.Fatal(err)
		}
	}
	for _, index := range []int{4, 3, 2, 1, 0} {
		job, err := repo.ClaimNext(ctx, time.Minute)
		if err != nil || job == nil || job.ID != ids[index] {
			t.Fatalf("claim=%+v err=%v, want %s", job, err, ids[index])
		}
	}
}

func TestIntegrationQuoteConstraints(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	job, _, err := repo.EnqueueUpdate(ctx, domain.CurrencyPair{Base: "EUR", Quote: "USD"}, "")
	if err != nil {
		t.Fatal(err)
	}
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
	_, err = pool.Exec(ctx, "INSERT INTO idempotency_keys (key, update_id) VALUES (repeat('é', 65), $1)", job.ID)
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); !ok || pgErr.ConstraintName != "valid_key_length" {
		t.Fatalf("expected byte limit for multibyte key, got %v", err)
	}
}

func TestIntegrationConcurrentCrossPairKeyConflictRollsBackJob(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(context.Background()) }()
	if _, err := lock.Exec(ctx, `LOCK TABLE idempotency_keys IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	type result struct {
		update  domain.QuoteUpdate
		created bool
		err     error
	}
	results := make(chan result, 2)
	for _, pair := range []domain.CurrencyPair{{Base: "EUR", Quote: "USD"}, {Base: "GBP", Quote: "USD"}} {
		go func() {
			update, created, err := repo.EnqueueUpdate(ctx, pair, "cross-pair-key")
			results <- result{update, created, err}
		}()
	}
	// Both transactions must create their jobs before competing for the key.
	waitForBlockedQueries(t, ctx, lock, 2)
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	var winner domain.QuoteUpdate
	conflicts, created := 0, 0
	for range 2 {
		got := <-results
		if errors.Is(got.err, domain.ErrIdempotencyConflict) {
			conflicts++
		} else if got.err != nil {
			t.Fatal(got.err)
		} else if got.created {
			created++
			winner = got.update
		} else {
			t.Fatalf("unexpected replay: %+v", got.update)
		}
	}
	if conflicts != 1 || created != 1 {
		t.Fatalf("conflicts=%d created=%d, want one each", conflicts, created)
	}
	var jobs, keys int
	var storedID uuid.UUID
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM quote_updates`).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM idempotency_keys`).Scan(&keys); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT update_id FROM idempotency_keys WHERE key='cross-pair-key'`).Scan(&storedID); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 || keys != 1 || storedID != winner.ID {
		t.Fatalf("jobs=%d keys=%d stored=%s winner=%s", jobs, keys, storedID, winner.ID)
	}
}

func TestIntegrationOlderKeyReplayPreservesNewerActiveJob(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := t.Context()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	older, created, err := repo.EnqueueUpdate(ctx, pair, "older-key")
	if err != nil || !created {
		t.Fatalf("older enqueue=%+v created=%v err=%v", older, created, err)
	}
	claim, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || claim == nil || claim.ID != older.ID {
		t.Fatalf("claim=%+v err=%v", claim, err)
	}
	if err := repo.CompleteUpdate(ctx, claim.ID, claim.Attempts, decimal.NewFromInt(2)); err != nil {
		t.Fatal(err)
	}
	newer, created, err := repo.EnqueueUpdate(ctx, pair, "newer-key")
	if err != nil || !created || newer.ID == older.ID {
		t.Fatalf("newer enqueue=%+v created=%v err=%v", newer, created, err)
	}
	replay, created, err := repo.EnqueueUpdate(ctx, pair, "older-key")
	if err != nil || created || replay.ID != older.ID || replay.Status != domain.StatusCompleted {
		t.Fatalf("older replay=%+v created=%v err=%v", replay, created, err)
	}
	active, created, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil || created || active.ID != newer.ID || active.Status != domain.StatusPending {
		t.Fatalf("active=%+v created=%v err=%v", active, created, err)
	}
	var jobs int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM quote_updates`).Scan(&jobs); err != nil || jobs != 2 {
		t.Fatalf("jobs=%d err=%v, want 2", jobs, err)
	}
}
