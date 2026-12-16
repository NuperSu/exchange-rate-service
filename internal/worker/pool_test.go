package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
)

type stubProvider struct {
	fn func(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error)
}

func (s *stubProvider) GetRate(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
	return s.fn(ctx, pair)
}

func (m *memJobStore) enqueue(job domain.ClaimedJob) {
	m.mu.Lock()
	m.queue = append(m.queue, job)
	m.mu.Unlock()
}

type memJobStore struct {
	mu           sync.Mutex
	queue        []domain.ClaimedJob
	completed    map[uuid.UUID]decimal.Decimal
	retried      map[uuid.UUID]time.Duration
	failed       map[uuid.UUID]string
	completeDone chan uuid.UUID
	retryDone    chan uuid.UUID
	failDone     chan uuid.UUID
	emptyClaims  chan struct{}
}

func newMemJobStore(jobs ...domain.ClaimedJob) *memJobStore {
	return &memJobStore{
		queue:        jobs,
		completed:    make(map[uuid.UUID]decimal.Decimal),
		retried:      make(map[uuid.UUID]time.Duration),
		failed:       make(map[uuid.UUID]string),
		completeDone: make(chan uuid.UUID, 16),
		retryDone:    make(chan uuid.UUID, 16),
		failDone:     make(chan uuid.UUID, 16),
		emptyClaims:  make(chan struct{}, 16),
	}
}

func (m *memJobStore) ClaimNext(_ context.Context, _ time.Duration) (*domain.ClaimedJob, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.queue) == 0 {
		select {
		case m.emptyClaims <- struct{}{}:
		default:
		}
		return nil, nil
	}
	job := m.queue[0]
	m.queue = m.queue[1:]
	job.Attempts++
	return &job, nil
}

func (m *memJobStore) CompleteUpdate(_ context.Context, id uuid.UUID, _ int, price decimal.Decimal) error {
	m.mu.Lock()
	m.completed[id] = price
	m.mu.Unlock()
	m.completeDone <- id
	return nil
}

func (m *memJobStore) ScheduleRetry(_ context.Context, id uuid.UUID, _ int, delay time.Duration, _ string) error {
	m.mu.Lock()
	m.retried[id] = delay
	m.mu.Unlock()
	m.retryDone <- id
	return nil
}

func (m *memJobStore) FailUpdate(_ context.Context, id uuid.UUID, _ int, errMsg string) error {
	m.mu.Lock()
	m.failed[id] = errMsg
	m.mu.Unlock()
	m.failDone <- id
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func testConfig() Config {
	return Config{Count: 1, PollInterval: time.Hour, LeaseDuration: 30 * time.Second, MaxAttempts: 3, RetryBaseDelay: time.Second}
}

func startTestPool(t *testing.T, pool *Pool) {
	t.Helper()
	pool.Start(t.Context())
	t.Cleanup(pool.Wait)
}

func waitForStartupDrain(t *testing.T, store *memJobStore) {
	t.Helper()
	select {
	case <-store.emptyClaims:
	case <-time.After(2 * time.Second):
		t.Fatal("worker did not finish startup drain")
	}
}

func TestPoolCompletesJobOnNotify(t *testing.T) {
	jobID := uuid.New()
	store := newMemJobStore()
	job := domain.ClaimedJob{
		ID:           jobID,
		CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"},
	}
	wantRate := decimal.RequireFromString("21.4523")
	prov := &stubProvider{
		fn: func(_ context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
			if pair != job.CurrencyPair {
				t.Errorf("unexpected pair %s", pair)
			}
			return wantRate, nil
		},
	}

	pool := NewPool(store, prov, discardLogger(), testConfig())

	startTestPool(t, pool)
	waitForStartupDrain(t, store)
	store.enqueue(job)
	pool.Notify()

	select {
	case gotID := <-store.completeDone:
		if gotID != jobID {
			t.Fatalf("completed id = %v, want %v", gotID, jobID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job completion")
	}

	store.mu.Lock()
	gotRate := store.completed[jobID]
	store.mu.Unlock()
	if !gotRate.Equal(wantRate) {
		t.Errorf("completed rate = %s, want %s", gotRate, wantRate)
	}
}

type blockedFirstClaim struct {
	*memJobStore
	blocked bool
}

func (s *blockedFirstClaim) ClaimNext(ctx context.Context, lease time.Duration) (*domain.ClaimedJob, error) {
	if !s.blocked {
		s.blocked = true
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return s.memJobStore.ClaimNext(ctx, lease)
}

func TestPoolRecoversAfterClaimTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		job := domain.ClaimedJob{ID: uuid.New(), CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "USD"}}
		store := &blockedFirstClaim{memJobStore: newMemJobStore(job)}
		cfg := testConfig()
		cfg.PollInterval = 6 * time.Second
		prov := &stubProvider{fn: func(ctx context.Context, _ domain.CurrencyPair) (decimal.Decimal, error) {
			if err := ctx.Err(); err != nil {
				t.Errorf("claim cancellation reached the provider: %v", err)
			}
			return decimal.NewFromInt(1), nil
		}}
		startTestPool(t, NewPool(store, prov, discardLogger(), cfg))

		select {
		case id := <-store.completeDone:
			if id != job.ID {
				t.Fatalf("completed %s, want %s", id, job.ID)
			}
		case <-time.After(7 * time.Second):
			t.Fatal("worker did not recover on the first poll after a blocked claim")
		}
	})
}

func TestPoolProcessesJobWithoutNotification(t *testing.T) {
	store := newMemJobStore()
	cfg := testConfig()
	cfg.PollInterval = 20 * time.Millisecond
	prov := &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
		return decimal.NewFromInt(1), nil
	}}
	startTestPool(t, NewPool(store, prov, discardLogger(), cfg))
	waitForStartupDrain(t, store)

	job := domain.ClaimedJob{ID: uuid.New(), CurrencyPair: domain.CurrencyPair{Base: "USD", Quote: "EUR"}}
	store.enqueue(job)
	select {
	case id := <-store.completeDone:
		if id != job.ID {
			t.Fatalf("completed %s, want %s", id, job.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("polling did not pick up the job")
	}
}

func TestSingleNotificationDrainsMultipleJobs(t *testing.T) {
	store := newMemJobStore()
	wantRate := decimal.RequireFromString("21.4740")
	prov := &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
		return wantRate, nil
	}}
	pool := NewPool(store, prov, discardLogger(), testConfig())
	startTestPool(t, pool)
	waitForStartupDrain(t, store)

	pending := make(map[uuid.UUID]struct{})
	for _, quote := range []string{"MXN", "USD", "GBP", "JPY", "CAD"} {
		id := uuid.New()
		pending[id] = struct{}{}
		store.enqueue(domain.ClaimedJob{ID: id, CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: quote}})
	}
	pool.Notify()

	deadline := time.After(2 * time.Second)
	for len(pending) > 0 {
		select {
		case id := <-store.completeDone:
			if _, ok := pending[id]; !ok {
				t.Fatalf("unexpected or duplicate completion: %s", id)
			}
			delete(pending, id)
			store.mu.Lock()
			got := store.completed[id]
			store.mu.Unlock()
			if !got.Equal(wantRate) {
				t.Errorf("job %s completed rate = %s, want %s", id, got, wantRate)
			}
		case <-deadline:
			t.Fatalf("%d jobs still pending after one notification", len(pending))
		}
	}
}

func TestPoolSchedulesRetryOnTemporaryError(t *testing.T) {
	jobID := uuid.New()
	store := newMemJobStore(domain.ClaimedJob{
		ID:           jobID,
		CurrencyPair: domain.CurrencyPair{Base: "USD", Quote: "MXN"},
	})
	prov := &stubProvider{
		fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
			return decimal.Zero, &provider.Error{Temporary: true, StatusCode: 503, Message: "Service Unavailable"}
		},
	}

	pool := NewPool(store, prov, discardLogger(), testConfig())

	startTestPool(t, pool)

	select {
	case gotID := <-store.retryDone:
		if gotID != jobID {
			t.Fatalf("retried id = %v, want %v", gotID, jobID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry scheduling")
	}
	if got := store.retried[jobID]; got != time.Second {
		t.Errorf("retry delay = %v, want 1s", got)
	}
}

func TestPoolFailsPermanentlyOnNonTemporaryErrorOrExhaustedAttempts(t *testing.T) {
	tests := []struct {
		name        string
		attempts    int
		providerErr error
	}{
		{
			name:        "permanent 404 on first attempt",
			attempts:    0,
			providerErr: &provider.Error{StatusCode: 404, Message: "Not Found"},
		},
		{
			name:        "temporary 503 on last attempt",
			attempts:    2,
			providerErr: &provider.Error{Temporary: true, StatusCode: 503, Message: "Service Unavailable"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			jobID := uuid.New()
			store := newMemJobStore(domain.ClaimedJob{
				ID:           jobID,
				CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "USD"},
				Attempts:     tc.attempts,
			})
			prov := &stubProvider{
				fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
					return decimal.Zero, tc.providerErr
				},
			}

			pool := NewPool(store, prov, discardLogger(), testConfig())

			startTestPool(t, pool)

			select {
			case gotID := <-store.failDone:
				if gotID != jobID {
					t.Fatalf("failed id = %v, want %v", gotID, jobID)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for permanent failure")
			}
		})
	}
}

type failingCompletionStore struct {
	*memJobStore
	completionErr      error
	completionDeadline time.Time
	retryDeadline      time.Time
}

func (s *failingCompletionStore) CompleteUpdate(ctx context.Context, _ uuid.UUID, _ int, _ decimal.Decimal) error {
	if deadline, ok := ctx.Deadline(); ok {
		s.completionDeadline = deadline
	}
	return s.completionErr
}

func (s *failingCompletionStore) ScheduleRetry(ctx context.Context, id uuid.UUID, attempt int, delay time.Duration, message string) error {
	if deadline, ok := ctx.Deadline(); ok {
		s.retryDeadline = deadline
	}
	return s.memJobStore.ScheduleRetry(ctx, id, attempt, delay, message)
}

func TestPersistenceFailureUsesAttemptBudget(t *testing.T) {
	for _, attempt := range []int{1, 3, 4} {
		t.Run(fmt.Sprint(attempt), func(t *testing.T) {
			id := uuid.New()
			store := &failingCompletionStore{memJobStore: newMemJobStore(), completionErr: errors.New("private database detail")}
			calls := 0
			prov := &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
				calls++
				return decimal.NewFromInt(1), nil
			}}
			pool := NewPool(store, prov, discardLogger(), testConfig())
			pool.processJob(context.Background(), 1, domain.ClaimedJob{ID: id, Attempts: attempt})
			wantCalls := 1
			if attempt > 3 {
				wantCalls = 0
			}
			if calls != wantCalls {
				t.Fatalf("provider calls = %d, want %d", calls, wantCalls)
			}
			if attempt < 3 {
				if got, ok := store.retried[id]; !ok {
					t.Fatal("persistence failure not retried")
				} else if want := time.Duration(1<<(attempt-1)) * time.Second; got != want {
					t.Fatalf("retry delay = %v, want %v", got, want)
				}
			} else if _, ok := store.failed[id]; !ok {
				t.Fatal("exhausted job not failed")
			}
		})
	}
}

func TestCompletionFallbackSharesPersistenceDeadline(t *testing.T) {
	store := &failingCompletionStore{memJobStore: newMemJobStore(), completionErr: errors.New("database unavailable")}
	pool := NewPool(store, &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
		return decimal.NewFromInt(1), nil
	}}, discardLogger(), testConfig())
	pool.processJob(context.Background(), 1, domain.ClaimedJob{ID: uuid.New(), Attempts: 1})
	if store.completionDeadline.IsZero() || !store.completionDeadline.Equal(store.retryDeadline) {
		t.Fatalf("completion deadline %v differs from fallback retry deadline %v", store.completionDeadline, store.retryDeadline)
	}
}

func TestShutdownAndPrivateFailureMessages(t *testing.T) {
	for _, attempt := range []int{1, 3} {
		store := newMemJobStore()
		ctx, cancel := context.WithCancel(context.Background())
		prov := &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
			cancel()
			return decimal.Zero, errors.New("secret provider response")
		}}
		pool := NewPool(store, prov, discardLogger(), testConfig())
		id := uuid.New()
		pool.processJob(ctx, 1, domain.ClaimedJob{ID: id, Attempts: attempt})
		if attempt < 3 {
			if got, ok := store.retried[id]; !ok {
				t.Fatal("shutdown job not released")
			} else if got != 0 {
				t.Fatalf("shutdown retry delay = %v, want 0", got)
			}
		} else if got := store.failed[id]; got != "worker shutting down" {
			t.Fatalf("failure message=%q", got)
		}
	}
	store := newMemJobStore()
	pool := NewPool(store, &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) {
		return decimal.Zero, errors.New("private response")
	}}, discardLogger(), testConfig())
	id := uuid.New()
	pool.processJob(context.Background(), 1, domain.ClaimedJob{ID: id, Attempts: 1})
	if got := store.failed[id]; got != "rate provider request failed" {
		t.Fatalf("failure message=%q", got)
	}
}

func TestLostLeaseCompletionDoesNotRetry(t *testing.T) {
	store := &failingCompletionStore{memJobStore: newMemJobStore(), completionErr: domain.ErrLeaseLost}
	pool := NewPool(store, &stubProvider{fn: func(context.Context, domain.CurrencyPair) (decimal.Decimal, error) { return decimal.NewFromInt(1), nil }}, discardLogger(), testConfig())
	pool.processJob(context.Background(), 1, domain.ClaimedJob{ID: uuid.New(), Attempts: 1})
	if len(store.failed)+len(store.retried) != 0 {
		t.Fatal("lost lease triggered another write")
	}
}

func TestRetryDelay(t *testing.T) {
	pool := &Pool{cfg: Config{RetryBaseDelay: 2 * time.Second}}
	for attempt, seconds := range []int{2, 2, 4, 8, 16, 32, 64, 128, 128} {
		want := time.Duration(seconds) * time.Second
		if got := pool.retryDelay(attempt); got != want {
			t.Errorf("attempt %d: delay = %v, want %v", attempt, got, want)
		}
	}
}
