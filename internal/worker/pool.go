package worker

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
)

// PersistShutdownTimeout is the bounded time allowed for a worker to persist
// an in-flight completion or failure/retry during graceful shutdown.
const PersistShutdownTimeout = 5 * time.Second

// JobStore defines the repository operations used by the background worker pool.
type JobStore interface {
	ClaimNextPending(ctx context.Context, leaseDuration time.Duration) (*domain.QuoteUpdate, error)
	CompleteUpdate(ctx context.Context, id uuid.UUID, attempt int, pair domain.CurrencyPair, price decimal.Decimal, updatedAt time.Time) error
	ScheduleRetry(ctx context.Context, id uuid.UUID, attempt int, nextAttemptAt time.Time, errMsg string) error
	FailUpdate(ctx context.Context, id uuid.UUID, attempt int, errMsg string) error
}

// Config controls worker pool concurrency, polling, lease, and retry behavior.
type Config struct {
	WorkerCount    int
	PollInterval   time.Duration
	LeaseDuration  time.Duration
	MaxAttempts    int
	RetryBaseDelay time.Duration
}

// Pool processes asynchronous quote update jobs using a hybrid trigger + DB polling loop.
type Pool struct {
	store    JobStore
	provider provider.RateProvider
	logger   *slog.Logger
	cfg      Config
	notifyCh chan struct{}
	now      func() time.Time
	wg       sync.WaitGroup
}

// NewPool creates a configured background worker pool.
func NewPool(store JobStore, rateProvider provider.RateProvider, logger *slog.Logger, cfg Config) *Pool {
	if cfg.WorkerCount < 1 {
		cfg.WorkerCount = 1
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 2 * time.Second
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.MaxAttempts < 1 {
		cfg.MaxAttempts = 3
	}
	if cfg.RetryBaseDelay <= 0 {
		cfg.RetryBaseDelay = 2 * time.Second
	}
	if logger == nil {
		logger = slog.Default()
	}

	return &Pool{
		store:    store,
		provider: rateProvider,
		logger:   logger,
		cfg:      cfg,
		notifyCh: make(chan struct{}, cfg.WorkerCount*2),
		now:      time.Now,
	}
}

// Notify wakes an idle worker immediately without blocking the caller.
func (p *Pool) Notify() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

// Start launches the configured number of worker goroutines. Cancel ctx to initiate graceful shutdown.
func (p *Pool) Start(ctx context.Context) {
	p.logger.Info("starting background worker pool",
		slog.Int("worker_count", p.cfg.WorkerCount),
		slog.Duration("poll_interval", p.cfg.PollInterval),
		slog.Duration("lease_duration", p.cfg.LeaseDuration),
		slog.Int("max_attempts", p.cfg.MaxAttempts),
	)

	for i := 0; i < p.cfg.WorkerCount; i++ {
		workerID := i + 1
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			p.runWorker(ctx, workerID)
		}()
	}
}

// Wait blocks until all worker goroutines have finished their in-flight work and exited.
func (p *Pool) Wait() {
	p.wg.Wait()
}

func (p *Pool) runWorker(ctx context.Context, workerID int) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	// Drain any pending jobs left over from before startup.
	p.drain(ctx, workerID)

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("worker stopping", slog.Int("worker_id", workerID))
			return
		case <-p.notifyCh:
			p.drain(ctx, workerID)
		case <-ticker.C:
			p.drain(ctx, workerID)
		}
	}
}

func (p *Pool) drain(ctx context.Context, workerID int) {
	for {
		if ctx.Err() != nil {
			return
		}

		job, err := p.store.ClaimNextPending(ctx, p.cfg.LeaseDuration)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			p.logger.Error("failed to claim pending job",
				slog.Int("worker_id", workerID),
				slog.Any("error", err),
			)
			return
		}
		if job == nil {
			return
		}

		p.processJob(ctx, workerID, *job)
	}
}

func (p *Pool) processJob(ctx context.Context, workerID int, job domain.QuoteUpdate) {
	log := p.logger.With(
		slog.Int("worker_id", workerID),
		slog.String("update_id", job.ID.String()),
		slog.String("currency_pair", job.CurrencyPair.String()),
		slog.Int("attempt", job.Attempts),
	)

	// A reclaimed lease still consumes its original attempt budget.
	if job.Attempts > p.cfg.MaxAttempts {
		p.persistFailure(ctx, log, job, false, "maximum attempts exhausted")
		return
	}
	rate, err := p.provider.GetRate(ctx, job.CurrencyPair.Base, job.CurrencyPair.Quote)
	if err == nil {
		persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistShutdownTimeout)
		persistErr := p.store.CompleteUpdate(persistCtx, job.ID, job.Attempts, job.CurrencyPair, rate, p.now().UTC())
		cancel()
		if persistErr == nil {
			log.Info("quote update completed", slog.String("price", domain.FormatPrice(rate)))
			return
		}
		if errors.Is(persistErr, domain.ErrLeaseLost) {
			return
		}
		log.Error("failed to persist completed quote update", slog.Any("error", persistErr))
		p.persistFailure(ctx, log, job, true, "could not persist quote update")
		return
	}
	log.Warn("provider request failed", slog.Any("error", err))
	if ctx.Err() != nil {
		p.persistFailure(ctx, log, job, true, "worker shutting down")
		return
	}
	p.persistFailure(ctx, log, job, provider.IsTemporary(err), "rate provider request failed")
}

// Persist only service-owned messages; provider errors can contain private response data.
func (p *Pool) persistFailure(ctx context.Context, log *slog.Logger, job domain.QuoteUpdate, retry bool, message string) {
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistShutdownTimeout)
	defer cancel()
	var err error
	if retry && job.Attempts < p.cfg.MaxAttempts {
		next := p.now().UTC()
		if ctx.Err() == nil {
			next = next.Add(p.retryDelay(job.Attempts))
		}
		err = p.store.ScheduleRetry(persistCtx, job.ID, job.Attempts, next, message)
	} else {
		err = p.store.FailUpdate(persistCtx, job.ID, job.Attempts, message)
	}
	if err != nil && !errors.Is(err, domain.ErrLeaseLost) {
		log.Error("failed to persist job failure", slog.Any("error", err))
	}
}

func (p *Pool) retryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	shift := attempt - 1
	if shift > 6 {
		shift = 6
	}
	return p.cfg.RetryBaseDelay * time.Duration(1<<shift)
}
