package postgres

import (
	"context"
	"errors"
	"testing"
	"time"

	"exchange-rate-service/internal/domain"
	"github.com/shopspring/decimal"
)

func TestIntegrationStaleLeaseCannotWrite(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx := context.Background()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	job, _, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil {
		t.Fatal(err)
	}
	first, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || first == nil {
		t.Fatalf("claim: %v %v", first, err)
	}
	if _, err = pool.Exec(ctx, `UPDATE quote_updates SET available_at=NOW()-INTERVAL '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	second, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || second == nil {
		t.Fatalf("reclaim: %v %v", second, err)
	}
	now := time.Now().UTC()
	price := decimal.RequireFromString("0.00005441700")
	for _, terminal := range []bool{false, true} {
		if terminal {
			if err = repo.CompleteUpdate(ctx, job.ID, second.Attempts, price, now); err != nil {
				t.Fatal(err)
			}
		}
		operations := []func() error{
			func() error {
				return repo.CompleteUpdate(ctx, job.ID, first.Attempts, decimal.NewFromInt(9), now.Add(time.Hour))
			},
			func() error { return repo.FailUpdate(ctx, job.ID, first.Attempts, "stale") },
			func() error { return repo.ScheduleRetry(ctx, job.ID, first.Attempts, time.Second, "stale") },
		}
		for _, operation := range operations {
			if err = operation(); !errors.Is(err, domain.ErrLeaseLost) {
				t.Fatalf("stale write: %v", err)
			}
		}
	}
	latest, err := repo.GetLatestByPair(ctx, pair)
	if err != nil || domain.FormatPrice(latest.Price) != "0.00005441700" {
		t.Fatalf("latest=%+v err=%v", latest, err)
	}
	current, err := repo.GetUpdateByID(ctx, job.ID)
	if err != nil || current.Status != domain.StatusCompleted {
		t.Fatalf("current=%+v err=%v", current, err)
	}
}

func TestIntegrationLeaseStartsAfterLockWait(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(context.Background()) }()

	// Prepare the claim before locking so execution, not statement preparation, waits.
	const lease = time.Minute
	if _, err := repo.ClaimNext(ctx, lease); err != nil {
		t.Fatal(err)
	}
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	job, _, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := lock.Exec(ctx, "LOCK TABLE quote_updates IN SHARE MODE"); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := repo.ClaimNext(ctx, lease)
		done <- err
	}()
	waitForBlockedQueries(t, ctx, lock, 1)
	var beforeRelease time.Time
	if err := lock.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&beforeRelease); err != nil {
		t.Fatal(err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var until time.Time
	if err := pool.QueryRow(ctx, "SELECT available_at FROM quote_updates WHERE id = $1", job.ID).Scan(&until); err != nil {
		t.Fatal(err)
	}
	if until.Before(beforeRelease.Add(lease)) {
		t.Fatalf("lease started at %v while the claim was still blocked at %v", until.Add(-lease), beforeRelease)
	}
}

func TestIntegrationClaimSkipsLockedRow(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	first, _, err := repo.EnqueueUpdate(ctx, pair, "")
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := repo.EnqueueUpdate(ctx, domain.CurrencyPair{Base: "GBP", Quote: "USD"}, "")
	if err != nil {
		t.Fatal(err)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err = tx.Exec(ctx, `SELECT id FROM quote_updates WHERE id=$1 FOR UPDATE`, first.ID); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.ClaimNext(ctx, time.Minute)
	if err != nil || claimed == nil || claimed.ID != second.ID {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
}

func TestIntegrationRetryDelayStartsAfterLockWait(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	job := enqueueAndClaim(t, repo, domain.CurrencyPair{Base: "EUR", Quote: "USD"})
	lock, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lock.Rollback(context.Background()) }()
	if _, err := lock.Exec(ctx, `LOCK TABLE quote_updates IN SHARE MODE`); err != nil {
		t.Fatal(err)
	}
	const delay = time.Minute
	done := make(chan error, 1)
	go func() { done <- repo.ScheduleRetry(ctx, job.ID, job.Attempts, delay, "temporary") }()
	waitForBlockedQueries(t, ctx, lock, 1)
	var beforeRelease time.Time
	if err := lock.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&beforeRelease); err != nil {
		t.Fatal(err)
	}
	if err := lock.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var availableAt time.Time
	if err := pool.QueryRow(ctx, `SELECT available_at FROM quote_updates WHERE id=$1`, job.ID).Scan(&availableAt); err != nil {
		t.Fatal(err)
	}
	if availableAt.Before(beforeRelease.Add(delay)) {
		t.Fatalf("retry scheduled at %v before lock release plus delay %v", availableAt, beforeRelease.Add(delay))
	}
}
