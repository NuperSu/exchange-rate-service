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
	job, _, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatal(err)
	}
	first, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || first == nil {
		t.Fatalf("claim: %v %v", first, err)
	}
	if _, err = pool.Exec(ctx, `UPDATE quote_updates SET locked_until=NOW()-INTERVAL '1 second' WHERE id=$1`, job.ID); err != nil {
		t.Fatal(err)
	}
	second, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || second == nil {
		t.Fatalf("reclaim: %v %v", second, err)
	}
	now := time.Now().UTC()
	price := decimal.RequireFromString("0.00005441700")
	for _, terminal := range []bool{false, true} {
		if terminal {
			if err = repo.CompleteUpdate(ctx, job.ID, second.Attempts, pair.String(), price, now); err != nil {
				t.Fatal(err)
			}
		}
		operations := []func() error{
			func() error {
				return repo.CompleteUpdate(ctx, job.ID, first.Attempts, pair.String(), decimal.NewFromInt(9), now.Add(time.Hour))
			},
			func() error { return repo.FailUpdate(ctx, job.ID, first.Attempts, "stale") },
			func() error { return repo.ScheduleRetry(ctx, job.ID, first.Attempts, now, "stale") },
		}
		for _, operation := range operations {
			if err = operation(); !errors.Is(err, domain.ErrLeaseLost) {
				t.Fatalf("stale write: %v", err)
			}
		}
	}
	latest, err := repo.GetLatestByPair(ctx, pair.String())
	if err != nil || domain.FormatPrice(latest.Price) != "0.00005441700" {
		t.Fatalf("latest=%+v err=%v", latest, err)
	}
	current, err := repo.GetUpdateByID(ctx, job.ID)
	if err != nil || current.Status != domain.StatusCompleted || current.Attempts != second.Attempts {
		t.Fatalf("current=%+v err=%v", current, err)
	}
}

func TestIntegrationClaimSkipsLockedRow(t *testing.T) {
	repo, pool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	pair := domain.CurrencyPair{Base: "EUR", Quote: "USD"}
	first, _, err := repo.EnqueueUpdate(ctx, pair, "", false)
	if err != nil {
		t.Fatal(err)
	}
	second, _, err := repo.EnqueueUpdate(ctx, pair, "", false)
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
	claimed, err := repo.ClaimNextPending(ctx, time.Minute)
	if err != nil || claimed == nil || claimed.ID != second.ID {
		t.Fatalf("claimed=%+v err=%v", claimed, err)
	}
}
