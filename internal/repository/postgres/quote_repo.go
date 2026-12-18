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

type QuoteRepository struct {
	pool *pgxpool.Pool
}

func NewQuoteRepository(pool *pgxpool.Pool) *QuoteRepository {
	return &QuoteRepository{pool: pool}
}

// EnqueueUpdate returns true only for a newly created job.
func (r *QuoteRepository) EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, key string) (uuid.UUID, bool, error) {
	if key == "" {
		return enqueueOrReuse(ctx, r.pool, pair.String())
	}

	id, err := r.lookupKey(ctx, key, pair)
	if !errors.Is(err, pgx.ErrNoRows) {
		return id, false, err
	}

	// Bind the key in the same transaction as the provisional job.
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return uuid.Nil, false, fmt.Errorf("begin enqueue: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	target, created, err := enqueueOrReuse(ctx, tx, pair.String())
	if err != nil {
		return uuid.Nil, false, err
	}
	const bind = `
		INSERT INTO idempotency_keys (key, update_id) VALUES ($1, $2)
		ON CONFLICT (key) DO SELECT RETURNING update_id`
	if err := tx.QueryRow(ctx, bind, key, target).Scan(&id); err != nil {
		return uuid.Nil, false, fmt.Errorf("bind idempotency key: %w", err)
	}
	if id != target {
		// Discard the provisional job and release the connection before reading the winner.
		_ = tx.Rollback(ctx)
		id, err := r.lookupKey(ctx, key, pair)
		return id, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return uuid.Nil, false, fmt.Errorf("commit enqueue: %w", err)
	}
	return target, created, nil
}

func (r *QuoteRepository) lookupKey(ctx context.Context, key string, pair domain.CurrencyPair) (uuid.UUID, error) {
	const query = `
		SELECT q.id, q.currency_pair
		FROM idempotency_keys AS k JOIN quote_updates AS q ON q.id = k.update_id
		WHERE k.key = $1`
	var id uuid.UUID
	var storedPair string
	if err := r.pool.QueryRow(ctx, query, key).Scan(&id, &storedPair); err != nil {
		return uuid.Nil, fmt.Errorf("lookup idempotency key: %w", err)
	}
	if storedPair != pair.String() {
		return uuid.Nil, domain.ErrIdempotencyConflict
	}
	return id, nil
}

func (r *QuoteRepository) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	const query = `
		SELECT currency_pair, status, price::text, fetched_at, created_at
		FROM quote_updates WHERE id = $1`
	u := domain.QuoteUpdate{ID: id}
	var pair string
	err := r.pool.QueryRow(ctx, query, id).Scan(&pair, &u.Status, &u.Price, &u.FetchedAt, &u.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.QuoteUpdate{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.QuoteUpdate{}, fmt.Errorf("get quote update by id: %w", err)
	}
	u.CurrencyPair, err = domain.ParseCurrencyPair(pair)
	if err != nil {
		return domain.QuoteUpdate{}, fmt.Errorf("get quote update by id: parse currency pair %q: %w", pair, err)
	}
	return u, nil
}

func (r *QuoteRepository) GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	const query = `
		SELECT id, price::text, fetched_at
		FROM quote_updates
		WHERE currency_pair = $1 AND status = 'completed'
		ORDER BY fetched_at DESC, id DESC
		LIMIT 1
	`
	latest := domain.LatestQuote{CurrencyPair: pair}
	err := r.pool.QueryRow(ctx, query, pair.String()).Scan(&latest.UpdateID, &latest.Price, &latest.FetchedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.LatestQuote{}, domain.ErrNotFound
	}
	if err != nil {
		return domain.LatestQuote{}, fmt.Errorf("get latest quote: %w", err)
	}
	return latest, nil
}

// ClaimNext skips locked rows and returns nil when no job can be claimed.
// available_at is the next run time for pending jobs, the lease expiry for
// processing jobs, and NULL for completed or failed jobs.
func (r *QuoteRepository) ClaimNext(ctx context.Context, leaseDuration time.Duration) (*domain.ClaimedJob, error) {
	// Use clock_timestamp() for lease assignment so lock waits don't consume the lease.
	const query = `
		WITH next_job AS (
			SELECT id
			FROM quote_updates
			WHERE available_at <= NOW()
			ORDER BY available_at, created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE quote_updates q
		SET status = 'processing',
		    attempts = q.attempts + 1,
		    available_at = clock_timestamp() + ($1 * INTERVAL '1 millisecond')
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
		return nil, fmt.Errorf("claim next job: %w", err)
	}
	job.CurrencyPair, err = domain.ParseCurrencyPair(pair)
	if err != nil {
		return nil, fmt.Errorf("parse claimed pair %q: %w", pair, err)
	}
	return &job, nil
}

// Each claim increments attempts, so writes from earlier attempts match no rows.
const leaseGuard = " WHERE id = $1 AND status = 'processing' AND attempts = $2"

func (r *QuoteRepository) CompleteUpdate(ctx context.Context, id uuid.UUID, attempt int, price decimal.Decimal) error {
	return r.execLeaseGuarded(ctx, "complete update",
		`UPDATE quote_updates SET status = 'completed', price = $3::numeric,
		 fetched_at = clock_timestamp(), error_message = NULL, available_at = NULL`+leaseGuard,
		id, attempt, domain.FormatPrice(price))
}

func (r *QuoteRepository) ScheduleRetry(ctx context.Context, id uuid.UUID, attempt int, delay time.Duration, errMsg string) error {
	return r.execLeaseGuarded(ctx, "schedule retry",
		`UPDATE quote_updates SET status = 'pending', error_message = $4,
		 available_at = clock_timestamp() + ($3 * INTERVAL '1 microsecond')`+leaseGuard,
		id, attempt, max(0, delay.Microseconds()), errMsg)
}

func (r *QuoteRepository) FailUpdate(ctx context.Context, id uuid.UUID, attempt int, errMsg string) error {
	return r.execLeaseGuarded(ctx, "fail update",
		`UPDATE quote_updates SET status = 'failed', error_message = $3, available_at = NULL`+leaseGuard,
		id, attempt, errMsg)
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

type queryRower interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

func enqueueOrReuse(ctx context.Context, db queryRower, pair string) (uuid.UUID, bool, error) {
	const query = `
		INSERT INTO quote_updates (id, currency_pair) VALUES (uuidv7(), $1)
		ON CONFLICT (currency_pair) WHERE status IN ('pending', 'processing') DO SELECT
		RETURNING id, OLD.id IS NULL`
	var id uuid.UUID
	var created bool
	if err := db.QueryRow(ctx, query, pair).Scan(&id, &created); err != nil {
		return uuid.Nil, false, fmt.Errorf("enqueue quote update: %w", err)
	}
	return id, created, nil
}
