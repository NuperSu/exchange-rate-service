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

const claimTimeout = 5 * time.Second

// PersistShutdownTimeout limits the time a worker has to save a result or schedule a retry.
const PersistShutdownTimeout = 5 * time.Second

type JobStore interface {
	ClaimNext(ctx context.Context, leaseDuration time.Duration) (*domain.ClaimedJob, error)
	CompleteUpdate(ctx context.Context, id uuid.UUID, attempt int, price decimal.Decimal) error
	ScheduleRetry(ctx context.Context, id uuid.UUID, attempt int, delay time.Duration, errMsg string) error
	FailUpdate(ctx context.Context, id uuid.UUID, attempt int, errMsg string) error
}

type Config struct {
	Count          int           `env:"COUNT" envDefault:"1"`
	PollInterval   time.Duration `env:"POLL_INTERVAL" envDefault:"2s"`
	LeaseDuration  time.Duration `env:"LEASE_DURATION" envDefault:"30s"`
	MaxAttempts    int           `env:"MAX_ATTEMPTS" envDefault:"3"`
	RetryBaseDelay time.Duration `env:"RETRY_BASE_DELAY" envDefault:"2s"`
}

type Pool struct {
	store    JobStore
	provider provider.RateProvider
	logger   *slog.Logger
	cfg      Config
	notifyCh chan struct{}
	wg       sync.WaitGroup
}

func NewPool(store JobStore, rateProvider provider.RateProvider, logger *slog.Logger, cfg Config) *Pool {
	if logger == nil {
		logger = slog.Default()
	}

	return &Pool{
		store:    store,
		provider: rateProvider,
		logger:   logger,
		cfg:      cfg,
		notifyCh: make(chan struct{}, cfg.Count),
	}
}

// Notify never blocks. A full channel already has enough wakeups for every worker.
func (p *Pool) Notify() {
	select {
	case p.notifyCh <- struct{}{}:
	default:
	}
}

// Start returns immediately. Cancel ctx and call Wait before closing the pool.
func (p *Pool) Start(ctx context.Context) {
	p.logger.Info("starting background worker pool",
		slog.Int("worker_count", p.cfg.Count),
		slog.Duration("poll_interval", p.cfg.PollInterval),
		slog.Duration("lease_duration", p.cfg.LeaseDuration),
		slog.Int("max_attempts", p.cfg.MaxAttempts),
	)

	for i := range p.cfg.Count {
		p.wg.Go(func() { p.runWorker(ctx, i+1) })
	}
}

func (p *Pool) Wait() {
	p.wg.Wait()
}

func (p *Pool) runWorker(ctx context.Context, workerID int) {
	ticker := time.NewTicker(p.cfg.PollInterval)
	defer ticker.Stop()

	for {
		p.drain(ctx, workerID)

		select {
		case <-ctx.Done():
			p.logger.Info("worker stopping", slog.Int("worker_id", workerID))
			return
		case <-p.notifyCh:
		case <-ticker.C:
		}
	}
}

func (p *Pool) drain(ctx context.Context, workerID int) {
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, claimTimeout)
		job, err := p.store.ClaimNext(claimCtx, p.cfg.LeaseDuration)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				p.logger.Error("failed to claim next job",
					slog.Int("worker_id", workerID),
					slog.Any("error", err),
				)
			}
			return
		}
		if job == nil {
			return
		}

		p.processJob(ctx, workerID, *job)
	}
}

func (p *Pool) processJob(ctx context.Context, workerID int, job domain.ClaimedJob) {
	log := p.logger.With(
		slog.Int("worker_id", workerID),
		slog.String("update_id", job.ID.String()),
		slog.String("currency_pair", job.CurrencyPair.String()),
		slog.Int("attempt", job.Attempts),
	)

	// If the last attempt expired, mark the job failed without calling the provider again.
	var rate decimal.Decimal
	var err error
	if job.Attempts <= p.cfg.MaxAttempts {
		rate, err = p.provider.GetRate(ctx, job.CurrencyPair)
	}

	// Saving the result and scheduling a retry share one deadline, even during shutdown.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistShutdownTimeout)
	defer cancel()

	fail := func(message string, retry bool) {
		var saveErr error
		if retry && job.Attempts < p.cfg.MaxAttempts {
			var delay time.Duration
			if ctx.Err() == nil {
				delay = p.retryDelay(job.Attempts)
			}
			saveErr = p.store.ScheduleRetry(persistCtx, job.ID, job.Attempts, delay, message)
		} else {
			saveErr = p.store.FailUpdate(persistCtx, job.ID, job.Attempts, message)
		}
		if saveErr != nil && !errors.Is(saveErr, domain.ErrLeaseLost) {
			log.Error("failed to persist job failure", slog.Any("error", saveErr))
		}
	}

	if job.Attempts > p.cfg.MaxAttempts {
		fail("maximum attempts exhausted", false)
		return
	}
	if err != nil {
		log.Warn("provider request failed", slog.Any("error", err))
		if ctx.Err() != nil {
			fail("worker shutting down", true)
		} else {
			fail("rate provider request failed", provider.IsTemporary(err))
		}
		return
	}

	err = p.store.CompleteUpdate(persistCtx, job.ID, job.Attempts, rate)
	if err == nil {
		log.Info("quote update completed", slog.String("price", domain.FormatPrice(rate)))
	} else if !errors.Is(err, domain.ErrLeaseLost) {
		log.Error("failed to persist completed quote update", slog.Any("error", err))
		fail("could not persist quote update", true)
	}
}

func (p *Pool) retryDelay(attempt int) time.Duration {
	// Start at the base delay on attempt one and double up to 64 times the base delay.
	shift := min(max(attempt, 1)-1, 6)
	return p.cfg.RetryBaseDelay << shift
}
