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

const quoteUpdateColumns = `id, currency_pair, status, price::text, updated_at, created_at`
const selectUpdate = `SELECT ` + quoteUpdateColumns + ` FROM quote_updates `

type QuoteRepository struct {
	pool *pgxpool.Pool
}

func NewQuoteRepository(pool *pgxpool.Pool) *QuoteRepository {
	return &QuoteRepository{pool: pool}
}

func (r *QuoteRepository) Ping(ctx context.Context) error {
	return r.pool.Ping(ctx)
}

// EnqueueUpdate checks the idempotency key first. It returns true only when it creates a job.
func (r *QuoteRepository) EnqueueUpdate(
	ctx context.Context,
	pair domain.CurrencyPair,
	idempotencyKey string,
	dedupInFlight bool,
) (domain.QuoteUpdate, bool, error) {
	pairStr := pair.String()

	if idempotencyKey != "" {
		existing, found, err := r.findByIdempotencyKey(ctx, idempotencyKey, pair)
		if err != nil {
			return domain.QuoteUpdate{}, false, err
		}
		if found {
			return existing, false, nil
		}
	}

	tx, err := r.pool.Begin(ctx)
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

	if dedupInFlight {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, pairStr); err != nil {
			return domain.QuoteUpdate{}, false, fmt.Errorf("acquire pair advisory lock: %w", err)
		}

		inFlight, found, err := findInFlight(ctx, tx, pairStr)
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
		inserted, err := insertIdempotencyKey(ctx, tx, idempotencyKey, target.ID)
		if err != nil {
			return domain.QuoteUpdate{}, false, err
		}
		if !inserted {
			// Another request stored this key first. Release the connection before looking up its update.
			_ = tx.Rollback(ctx)
			return r.mustFindByIdempotencyKey(ctx, idempotencyKey, pair)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.QuoteUpdate{}, false, fmt.Errorf("commit enqueue tx: %w", err)
	}

	return target, created, nil
}

func (r *QuoteRepository) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	const query = selectUpdate + `WHERE id = $1`
	q, err := scanQuoteUpdate(r.pool.QueryRow(ctx, query, id))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.QuoteUpdate{}, domain.ErrNotFound
		}
		return domain.QuoteUpdate{}, fmt.Errorf("get quote update by id: %w", err)
	}
	return q, nil
}

func (r *QuoteRepository) GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	const query = `
		SELECT id, price::text, updated_at
		FROM quote_updates
		WHERE currency_pair = $1 AND status = 'completed'
		ORDER BY updated_at DESC, id DESC
		LIMIT 1
	`
	latest := domain.LatestQuote{CurrencyPair: pair}
	err := r.pool.QueryRow(ctx, query, pair.String()).Scan(&latest.UpdateID, &latest.Price, &latest.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.LatestQuote{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.LatestQuote{}, fmt.Errorf("get latest quote: %w", err)
	}
	return latest, nil
}

// ClaimNextPending skips locked rows and returns nil if no due job or expired lease is available.
func (r *QuoteRepository) ClaimNextPending(ctx context.Context, leaseDuration time.Duration) (*domain.ClaimedJob, error) {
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
		    locked_until = clock_timestamp() + ($1 * INTERVAL '1 millisecond')
		FROM next_job
		WHERE q.id = next_job.id
		RETURNING q.id, q.currency_pair, q.attempts
	`

	var job domain.ClaimedJob
	var pair string
	err := r.pool.QueryRow(ctx, query, max(1, leaseDuration.Milliseconds())).Scan(&job.ID, &pair, &job.Attempts)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("claim next pending job: %w", err)
	}
	job.CurrencyPair, err = domain.ParseCurrencyPair(pair)
	if err != nil {
		return nil, fmt.Errorf("parse claimed pair %q: %w", pair, err)
	}
	return &job, nil
}

func (r *QuoteRepository) CompleteUpdate(ctx context.Context, id uuid.UUID, attempt int, price decimal.Decimal, updatedAt time.Time) error {
	const query = `
		UPDATE quote_updates
		SET status = 'completed',
		    price = $2::numeric,
		    updated_at = $3,
		    error_message = NULL,
		    locked_until = NULL
		WHERE id = $1 AND status = 'processing' AND attempts = $4
	`
	return r.execLeaseGuarded(ctx, "complete update", query, id, domain.FormatPrice(price), updatedAt.UTC(), attempt)
}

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

func (r *QuoteRepository) findByIdempotencyKey(
	ctx context.Context,
	key string,
	expectedPair domain.CurrencyPair,
) (domain.QuoteUpdate, bool, error) {
	const query = selectUpdate + `WHERE id = (SELECT update_id FROM idempotency_keys WHERE key = $1)`
	update, err := scanQuoteUpdate(r.pool.QueryRow(ctx, query, key))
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
	existing, found, err := r.findByIdempotencyKey(ctx, key, expectedPair)
	if err != nil {
		return domain.QuoteUpdate{}, false, err
	}
	if !found {
		return domain.QuoteUpdate{}, false, fmt.Errorf("idempotency key %q conflicted but could not be reloaded", key)
	}
	return existing, false, nil
}

func findInFlight(ctx context.Context, tx pgx.Tx, pair string) (domain.QuoteUpdate, bool, error) {
	const query = selectUpdate + `
		WHERE currency_pair = $1 AND status IN ('pending', 'processing')
		ORDER BY created_at DESC
		LIMIT 1
	`
	u, err := scanQuoteUpdate(tx.QueryRow(ctx, query, pair))
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.QuoteUpdate{}, false, nil
		}
		return domain.QuoteUpdate{}, false, fmt.Errorf("find inflight update: %w", err)
	}
	return u, true, nil
}

func insertIdempotencyKey(ctx context.Context, tx pgx.Tx, key string, updateID uuid.UUID) (bool, error) {
	const query = `
		INSERT INTO idempotency_keys (key, update_id)
		VALUES ($1, $2)
		ON CONFLICT (key) DO NOTHING
	`
	tag, err := tx.Exec(ctx, query, key, updateID)
	if err != nil {
		return false, fmt.Errorf("insert idempotency key: %w", err)
	}
	return tag.RowsAffected() == 1, nil
}

func scanQuoteUpdate(row pgx.Row) (domain.QuoteUpdate, error) {
	var u domain.QuoteUpdate
	var pair string
	err := row.Scan(&u.ID, &pair, &u.Status, &u.Price, &u.UpdatedAt, &u.CreatedAt)
	if err != nil {
		return domain.QuoteUpdate{}, err
	}
	u.CurrencyPair, err = domain.ParseCurrencyPair(pair)
	if err != nil {
		return domain.QuoteUpdate{}, fmt.Errorf("parse currency pair %q: %w", pair, err)
	}
	return u, nil
}
