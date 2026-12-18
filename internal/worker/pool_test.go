package worker

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
)

// One worker owns the fixture until synctest.Wait reports it is idle.
type fixture struct {
	queue             chan domain.ClaimedJob
	blockFirst        bool
	calls             []domain.CurrencyPair
	completed         map[uuid.UUID]decimal.Decimal
	fetchErr, saveErr error
	cancel            context.CancelFunc
	savedAt, retryBy  time.Time
	action, message   string
	delay             time.Duration
	id                uuid.UUID
}

func (f *fixture) pool() *Pool {
	f.queue = make(chan domain.ClaimedJob, 5)
	f.completed = make(map[uuid.UUID]decimal.Decimal)
	return NewPool(f, f, slog.New(slog.DiscardHandler), Config{Count: 1, PollInterval: 6 * time.Second,
		LeaseDuration: time.Minute, MaxAttempts: 3, RetryBaseDelay: time.Second})
}

func (f *fixture) ClaimNext(ctx context.Context, _ time.Duration) (*domain.ClaimedJob, error) {
	if f.blockFirst {
		f.blockFirst = false
		<-ctx.Done()
		return nil, ctx.Err()
	}
	select {
	case job := <-f.queue:
		return &job, nil
	default:
		return nil, nil
	}
}

func (f *fixture) GetRate(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
	f.calls = append(f.calls, pair)
	if f.cancel != nil {
		f.cancel()
	}
	return decimal.RequireFromString("21.4740"), errors.Join(f.fetchErr, ctx.Err())
}

func (f *fixture) CompleteUpdate(ctx context.Context, id uuid.UUID, _ int, price decimal.Decimal) error {
	f.savedAt, _ = ctx.Deadline()
	f.completed[id] = price
	return f.saveErr
}

func (f *fixture) ScheduleRetry(ctx context.Context, id uuid.UUID, _ int, delay time.Duration, msg string) error {
	f.retryBy, _ = ctx.Deadline()
	f.action, f.id, f.delay, f.message = "retry", id, delay, msg
	return ctx.Err()
}

func (f *fixture) FailUpdate(ctx context.Context, id uuid.UUID, _ int, msg string) error {
	f.action, f.id, f.message = "fail", id, msg
	return ctx.Err()
}

func TestPoolDrain(t *testing.T) {
	for _, mode := range []string{"notify", "poll", "blocked claim"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := &fixture{blockFirst: mode == "blocked claim"}
				pool := f.pool()
				pool.Start(t.Context())
				t.Cleanup(pool.Wait)
				synctest.Wait()
				var pairs []domain.CurrencyPair
				want := map[uuid.UUID]decimal.Decimal{}
				for _, quote := range []string{"MXN", "USD", "GBP", "JPY", "CAD"} {
					pair := domain.CurrencyPair{Base: "EUR", Quote: quote}
					job := domain.ClaimedJob{ID: uuid.New(), CurrencyPair: pair, Attempts: 1}
					pairs = append(pairs, pair)
					f.queue <- job
					want[job.ID] = decimal.RequireFromString("21.4740")
				}
				if mode == "notify" {
					pool.Notify()
				} else {
					time.Sleep(pool.cfg.PollInterval)
				}
				synctest.Wait()
				require.Equal(t, pairs, f.calls)
				require.Equal(t, want, f.completed)
				require.Empty(t, f.action)
			})
		})
	}
}

func TestJobFailures(t *testing.T) {
	temporary := &provider.Error{Temporary: true, StatusCode: 503}
	private := errors.New("private detail")
	const fetch = "rate provider request failed"
	const save = "could not persist quote update"
	const stop = "worker shutting down"
	for _, tc := range []struct {
		name              string
		attempt           int
		fetchErr, saveErr error
		action, message   string
		delay             time.Duration
	}{
		{"temporary", 1, temporary, nil, "retry", fetch, time.Second},
		{"permanent", 1, &provider.Error{StatusCode: 404}, nil, "fail", fetch, 0},
		{"unknown", 1, private, nil, "fail", fetch, 0},
		{"last fetch", 3, temporary, nil, "fail", fetch, 0},
		{"write", 1, nil, private, "retry", save, time.Second},
		{"last write", 3, nil, private, "fail", save, 0},
		{"reclaim", 4, nil, private, "fail", "maximum attempts exhausted", 0},
		{"shutdown", 1, private, nil, "retry", stop, 0},
		{"last shutdown", 3, private, nil, "fail", stop, 0},
		{"lost lease", 1, nil, errors.Join(private, domain.ErrLeaseLost), "", "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			f := &fixture{fetchErr: tc.fetchErr, saveErr: tc.saveErr}
			if tc.message == stop {
				f.cancel = cancel
			}
			job := domain.ClaimedJob{ID: uuid.New(), Attempts: tc.attempt}
			pool := f.pool()
			pool.processJob(ctx, pool.logger, job)
			if tc.attempt > pool.cfg.MaxAttempts {
				require.Empty(t, f.calls)
			} else {
				require.Len(t, f.calls, 1)
			}
			require.Equal(t, tc.fetchErr == nil && len(f.calls) == 1, !f.savedAt.IsZero(), "completion attempted")
			require.Equal(t, tc.action, f.action)
			if tc.action != "" {
				require.Equal(t, job.ID, f.id)
			}
			require.Equal(t, tc.message, f.message)
			require.Equal(t, tc.delay, f.delay)
			if tc.saveErr != nil && tc.action == "retry" {
				require.Equal(t, f.savedAt, f.retryBy)
			}
		})
	}
}

func TestRetryDelay(t *testing.T) {
	pool := &Pool{cfg: Config{RetryBaseDelay: 2 * time.Second}}
	for attempt, seconds := range []int{2, 2, 4, 8, 16, 32, 64, 128, 128} {
		require.Equal(t, time.Duration(seconds)*time.Second, pool.retryDelay(attempt))
	}
}

func TestRetryDelayDoesNotOverflow(t *testing.T) {
	const maxDelay = time.Duration(math.MaxInt64)
	for _, tc := range []struct {
		name    string
		base    time.Duration
		attempt int
		want    time.Duration
	}{
		{"largest safe base for 64x", maxDelay >> 6, 7, (maxDelay >> 6) << 6},
		{"negative wrap", (maxDelay >> 6) + 1, 7, maxDelay},
		{"zero wrap", (maxDelay >> 1) + 1, 3, maxDelay},
		{"first attempt unchanged", maxDelay, 1, maxDelay},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := &Pool{cfg: Config{RetryBaseDelay: tc.base}}
			require.Equal(t, tc.want, pool.retryDelay(tc.attempt))
		})
	}
}
