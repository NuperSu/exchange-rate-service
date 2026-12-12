package postgres

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

const quoteUpdateColumns = `
	id, currency_pair, status,
	price::text, updated_at, error_message, attempts, next_attempt_at, locked_until, created_at`

// QuoteRepository provides PostgreSQL persistence for quote updates, idempotency keys, and latest quotes.
type QuoteRepository struct {
	pool *pgxpool.Pool
}

// NewQuoteRepository creates a new PostgreSQL-backed QuoteRepository.
func NewQuoteRepository(pool *pgxpool.Pool) *QuoteRepository {
	return &QuoteRepository{pool: pool}
}

// Ping verifies database connectivity.
func (r *QuoteRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

// EnqueueUpdate creates a new pending quote update or returns an existing one based on:
//  1. Client-provided idempotencyKey (always enforced when non-empty; returns ErrIdempotencyConflict on pair mismatch).
//  2. Active in-flight update for the same currency pair when dedupInFlight is true.
//
// The boolean return value indicates whether a brand-new pending update row was created.
func (r *QuoteRepository) EnqueueUpdate(
	ctx context.Context,
	pair domain.CurrencyPair,
	idempotencyKey string,
	dedupInFlight bool,
) (domain.QuoteUpdate, bool, error) {
	pairStr := pair.String()

	// Fast path: check existing idempotency key before opening a write transaction.
	if idempotencyKey != "" {
		existing, found, err := r.findByIdempotencyKey(ctx, r.pool, idempotencyKey, pair)
		if err != nil {
			return domain.QuoteUpdate{}, false, err
		}
		if found {
			return existing, false, nil
		}
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return domain.QuoteUpdate{}, false, fmt.Errorf("begin tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	var (
		target  domain.QuoteUpdate
		created bool
	)

	// Optional DB-backed in-flight deduplication per currency pair.
	if dedupInFlight {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, pairStr); err != nil {
			return domain.QuoteUpdate{}, false, fmt.Errorf("acquire pair advisory lock: %w", err)
		}

		inFlight, found, err := r.findInFlight(ctx, tx, pairStr)
		if err != nil {
			return domain.QuoteUpdate{}, false, err
		}
		if found {
			target = inFlight
		}
	}

	if target.ID == uuid.Nil {
		id, err := uuid.NewV7()
		if err != nil {
			id = uuid.New()
		}

		const insertUpdateSQL = `
			INSERT INTO quote_updates (id, currency_pair, status)
			VALUES ($1, $2, 'pending')
			RETURNING ` + quoteUpdateColumns
		target, err = scanQuoteUpdate(tx.QueryRow(ctx, insertUpdateSQL, id, pairStr))
		if err != nil {
			return domain.QuoteUpdate{}, false, fmt.Errorf("insert quote update: %w", err)
		}
		created = true
	}

	if idempotencyKey != "" {
		inserted, err := r.insertIdempotencyKey(ctx, tx, idempotencyKey, pairStr, target.ID)
		if err != nil {
			return domain.QuoteUpdate{}, false, err
		}
		if !inserted {
			// Concurrent request with the exact same idempotencyKey committed first;
			// discard this transaction and return the winner.
			_ = tx.Rollback(ctx)
			return r.mustFindByIdempotencyKey(ctx, idempotencyKey, pair)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.QuoteUpdate{}, false, fmt.Errorf("commit enqueue tx: %w", err)
	}

	return target, created, nil
}

// GetUpdateByID retrieves a quote update by its unique identifier.
func (r *QuoteRepository) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	const query = `
		SELECT ` + quoteUpdateColumns + `
		FROM quote_updates
		WHERE id = $1
	`
	q, err := scanQuoteUpdate(r.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.QuoteUpdate{}, domain.ErrNotFound
		}
		return domain.QuoteUpdate{}, fmt.Errorf("get quote update by id: %w", err)
	}
	return q, nil
}

// GetLatestByPair retrieves the latest completed quote for a normalized currency pair.
func (r *QuoteRepository) GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	const query = `
		SELECT update_id, currency_pair, price::text, updated_at
		FROM latest_quotes
		WHERE currency_pair = $1
	`
	var (
		lq       domain.LatestQuote
		pairStr  string
		priceStr string
	)
	err := r.pool.QueryRow(ctx, query, pair.String()).Scan(&lq.UpdateID, &pairStr, &priceStr, &lq.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.LatestQuote{}, domain.ErrNotFound
		}
		return domain.LatestQuote{}, fmt.Errorf("get latest quote: %w", err)
	}
	parsedPair, err := domain.ParseCurrencyPair(pairStr)
	if err != nil {
		return domain.LatestQuote{}, fmt.Errorf("parse latest quote pair %q: %w", pairStr, err)
	}
	price, err := decimal.NewFromString(priceStr)
	if err != nil {
		return domain.LatestQuote{}, fmt.Errorf("parse latest quote price %q: %w", priceStr, err)
	}
	lq.CurrencyPair = parsedPair
	lq.Price = price
	return lq, nil
}

// ClaimNextPending atomically claims one due pending job or expired-lease processing job
// using FOR UPDATE SKIP LOCKED. Returns (nil, nil) if no jobs are currently ready.
func (r *QuoteRepository) ClaimNextPending(ctx context.Context, leaseDuration time.Duration) (*domain.QuoteUpdate, error) {
	const query = `
		WITH next_job AS (
			SELECT id
			FROM quote_updates
			WHERE (status = 'pending' AND next_attempt_at <= NOW())
			   OR (status = 'processing' AND locked_until < NOW())
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE quote_updates q
		SET status = 'processing',
		    attempts = q.attempts + 1,
		    locked_until = NOW() + ($1 * INTERVAL '1 millisecond')
		FROM next_job
		WHERE q.id = next_job.id
		RETURNING q.id, q.currency_pair, q.status,
		          q.price::text, q.updated_at, q.error_message, q.attempts, q.next_attempt_at, q.locked_until, q.created_at
	`

	leaseMs := leaseDuration.Milliseconds()
	if leaseMs < 1 {
		leaseMs = 1
	}

	q, err := scanQuoteUpdate(r.pool.QueryRow(ctx, query, leaseMs))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("claim next pending job: %w", err)
	}

	return &q, nil
}

// CompleteUpdate marks an update as completed and monotonically upserts latest_quotes in a single transaction.
func (r *QuoteRepository) CompleteUpdate(
	ctx context.Context,
	id uuid.UUID,
	attempt int,
	pair domain.CurrencyPair,
	price decimal.Decimal,
	updatedAt time.Time,
) error {
	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("begin complete tx: %w", err)
	}
	defer func() {
		_ = tx.Rollback(ctx)
	}()

	const updateJobSQL = `
		UPDATE quote_updates
		SET status = 'completed',
		    price = $2::numeric,
		    updated_at = $3,
		    error_message = NULL,
		    locked_until = NULL
		WHERE id = $1 AND status = 'processing' AND attempts = $4
	`
	priceText := domain.FormatPrice(price)
	tag, err := tx.Exec(ctx, updateJobSQL, id, priceText, updatedAt.UTC(), attempt)
	if err != nil {
		return fmt.Errorf("update quote job completed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}

	const upsertLatestSQL = `
		INSERT INTO latest_quotes (currency_pair, update_id, price, updated_at)
		VALUES ($1, $2, $3::numeric, $4)
		ON CONFLICT (currency_pair) DO UPDATE
		SET update_id = EXCLUDED.update_id,
		    price = EXCLUDED.price,
		    updated_at = EXCLUDED.updated_at
		WHERE EXCLUDED.updated_at >= latest_quotes.updated_at
	`
	if _, err := tx.Exec(ctx, upsertLatestSQL, pair.String(), id, priceText, updatedAt.UTC()); err != nil {
		return fmt.Errorf("upsert latest quote: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit complete tx: %w", err)
	}
	return nil
}

// ScheduleRetry puts a processing job back into pending with a future next_attempt_at.
func (r *QuoteRepository) ScheduleRetry(ctx context.Context, id uuid.UUID, attempt int, nextAttemptAt time.Time, errMsg string) error {
	const query = `
		UPDATE quote_updates
		SET status = 'pending',
		    next_attempt_at = $2,
		    error_message = $3,
		    locked_until = NULL
		WHERE id = $1 AND status = 'processing' AND attempts = $4
	`
	return r.execLeaseGuarded(ctx, "schedule retry", query, id, nextAttemptAt.UTC(), errMsg, attempt)
}

// FailUpdate marks a job as permanently failed with an error description.
func (r *QuoteRepository) FailUpdate(ctx context.Context, id uuid.UUID, attempt int, errMsg string) error {
	const query = `
		UPDATE quote_updates
		SET status = 'failed',
		    error_message = $2,
		    locked_until = NULL
		WHERE id = $1 AND status = 'processing' AND attempts = $3
	`
	return r.execLeaseGuarded(ctx, "fail update", query, id, errMsg, attempt)
}

func (r *QuoteRepository) execLeaseGuarded(ctx context.Context, op, query string, args ...any) error {
	tag, err := r.pool.Exec(ctx, query, args...)
	if err != nil {
		return fmt.Errorf("%s: %w", op, err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrLeaseLost
	}
	return nil
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (r *QuoteRepository) findByIdempotencyKey(
	ctx context.Context,
	q rowQuerier,
	key string,
	expectedPair domain.CurrencyPair,
) (domain.QuoteUpdate, bool, error) {
	const query = `
		SELECT u.id, u.currency_pair, u.status,
		       u.price::text, u.updated_at, u.error_message, u.attempts, u.next_attempt_at, u.locked_until, u.created_at
		FROM idempotency_keys k
		JOIN quote_updates u ON u.id = k.update_id
		WHERE k.key = $1
	`
	update, err := scanQuoteUpdate(q.QueryRow(ctx, query, key))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.QuoteUpdate{}, false, nil
		}
		return domain.QuoteUpdate{}, false, fmt.Errorf("lookup idempotency key: %w", err)
	}
	if update.CurrencyPair != expectedPair {
		return domain.QuoteUpdate{}, false, domain.ErrIdempotencyConflict
	}
	return update, true, nil
}

func (r *QuoteRepository) mustFindByIdempotencyKey(ctx context.Context, key string, expectedPair domain.CurrencyPair) (domain.QuoteUpdate, bool, error) {
	existing, found, err := r.findByIdempotencyKey(ctx, r.pool, key, expectedPair)
	if err != nil {
		return domain.QuoteUpdate{}, false, err
	}
	if !found {
		return domain.QuoteUpdate{}, false, fmt.Errorf("idempotency key %q conflicted but could not be reloaded", key)
	}
	return existing, false, nil
}

func (r *QuoteRepository) findInFlight(ctx context.Context, q rowQuerier, pair string) (domain.QuoteUpdate, bool, error) {
	const query = `
		SELECT ` + quoteUpdateColumns + `
		FROM quote_updates
		WHERE currency_pair = $1 AND status IN ('pending', 'processing')
		ORDER BY created_at DESC
		LIMIT 1
	`
	u, err := scanQuoteUpdate(q.QueryRow(ctx, query, pair))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.QuoteUpdate{}, false, nil
		}
		return domain.QuoteUpdate{}, false, fmt.Errorf("find inflight update: %w", err)
	}
	return u, true, nil
}

func (r *QuoteRepository) insertIdempotencyKey(ctx context.Context, tx pgx.Tx, key, pair string, updateID uuid.UUID) (bool, error) {
	const query = `
		INSERT INTO idempotency_keys (key, currency_pair, update_id)
		VALUES ($1, $2, $3)
		ON CONFLICT (key) DO NOTHING
	`
	tag, err := tx.Exec(ctx, query, key, pair, updateID)
	if err != nil {
		return false, fmt.Errorf("insert idempotency key: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func scanQuoteUpdate(row pgx.Row) (domain.QuoteUpdate, error) {
	var (
		u        domain.QuoteUpdate
		pairStr  string
		status   string
		priceStr *string
	)
	err := row.Scan(
		&u.ID,
		&pairStr,
		&status,
		&priceStr,
		&u.UpdatedAt,
		&u.ErrorMessage,
		&u.Attempts,
		&u.NextAttemptAt,
		&u.LockedUntil,
		&u.CreatedAt,
	)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}
	pair, err := domain.ParseCurrencyPair(pairStr)
	if err != nil {
		return domain.QuoteUpdate{}, fmt.Errorf("parse currency pair %q: %w", pairStr, err)
	}
	u.CurrencyPair = pair
	u.Status = domain.UpdateStatus(status)
	if priceStr != nil {
		d, err := decimal.NewFromString(*priceStr)
		if err != nil {
			return domain.QuoteUpdate{}, fmt.Errorf("parse price %q: %w", *priceStr, err)
		}
		u.Price = &d
	}
	return u, nil
}
