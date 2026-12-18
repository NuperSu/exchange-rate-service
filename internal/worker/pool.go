package worker

import (
	"context"
	"errors"
	"log/slog"
	"math"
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

	return &Pool{store: store, provider: rateProvider, logger: logger, cfg: cfg, notifyCh: make(chan struct{}, cfg.Count)}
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
	p.logger.Info("starting background worker pool", "worker_count", p.cfg.Count,
		"poll_interval", p.cfg.PollInterval, "lease_duration", p.cfg.LeaseDuration, "max_attempts", p.cfg.MaxAttempts)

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

	log := p.logger.With("worker_id", workerID)
	defer log.Info("worker stopping")
	for ctx.Err() == nil {
		claimCtx, cancel := context.WithTimeout(ctx, claimTimeout)
		job, err := p.store.ClaimNext(claimCtx, p.cfg.LeaseDuration)
		cancel()
		if err == nil && job != nil {
			p.processJob(ctx, log, *job)
			continue
		}
		if err != nil && ctx.Err() == nil {
			log.Error("failed to claim next job", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-p.notifyCh:
		case <-ticker.C:
		}
	}
}

func (p *Pool) processJob(ctx context.Context, log *slog.Logger, job domain.ClaimedJob) {
	log = log.With("update_id", job.ID.String(), "currency_pair", job.CurrencyPair.String(), "attempt", job.Attempts)

	// Reclaiming an expired final attempt must not trigger another provider call.
	exhausted := job.Attempts > p.cfg.MaxAttempts
	var rate decimal.Decimal
	var err error
	if !exhausted {
		rate, err = p.provider.GetRate(ctx, job.CurrencyPair)
	}

	// Saving the result and scheduling a retry share one deadline, even during shutdown.
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), PersistShutdownTimeout)
	defer cancel()

	var message string
	var retry bool
	switch {
	case exhausted:
		message = "maximum attempts exhausted"
	case err != nil:
		log.Warn("provider request failed", "error", err)
		if ctx.Err() != nil {
			message, retry = "worker shutting down", true
		} else {
			message, retry = "rate provider request failed", provider.IsTemporary(err)
		}
	default:
		err = p.store.CompleteUpdate(persistCtx, job.ID, job.Attempts, rate)
		if err == nil {
			log.Info("quote update completed", "price", domain.FormatPrice(rate))
			return
		}
		if errors.Is(err, domain.ErrLeaseLost) {
			return
		}
		log.Error("failed to persist completed quote update", "error", err)
		message, retry = "could not persist quote update", true
	}

	if retry && job.Attempts < p.cfg.MaxAttempts {
		var delay time.Duration
		if ctx.Err() == nil {
			delay = p.retryDelay(job.Attempts)
		}
		err = p.store.ScheduleRetry(persistCtx, job.ID, job.Attempts, delay, message)
	} else {
		err = p.store.FailUpdate(persistCtx, job.ID, job.Attempts, message)
	}
	if err != nil && !errors.Is(err, domain.ErrLeaseLost) {
		log.Error("failed to persist job failure", "error", err)
	}
}

func (p *Pool) retryDelay(attempt int) time.Duration {
	// Start at the base delay on attempt one and double up to 64 times the base delay.
	shift := min(max(attempt, 1)-1, 6)
	base := p.cfg.RetryBaseDelay
	const maxDelay = time.Duration(math.MaxInt64)
	if base > maxDelay>>shift {
		return maxDelay
	}
	return base << shift
}
