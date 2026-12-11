package worker

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"currency-rate-display/internal/domain"
	"currency-rate-display/internal/provider"
)

type stubProvider struct {
	fn func(ctx context.Context, base, quote string) (decimal.Decimal, error)
}

func (s *stubProvider) GetRate(ctx context.Context, base, quote string) (decimal.Decimal, error) {
	return s.fn(ctx, base, quote)
}

type memJobStore struct {
	mu           sync.Mutex
	queue        []domain.QuoteUpdate
	completed    map[uuid.UUID]decimal.Decimal
	retried      map[uuid.UUID]time.Time
	failed       map[uuid.UUID]string
	completeDone chan uuid.UUID
	retryDone    chan uuid.UUID
	failDone     chan uuid.UUID
}

func newMemJobStore(jobs ...domain.QuoteUpdate) *memJobStore {
	return &memJobStore{
		queue:        jobs,
		completed:    make(map[uuid.UUID]decimal.Decimal),
		retried:      make(map[uuid.UUID]time.Time),
		failed:       make(map[uuid.UUID]string),
		completeDone: make(chan uuid.UUID, 16),
		retryDone:    make(chan uuid.UUID, 16),
		failDone:     make(chan uuid.UUID, 16),
	}
}

func (m *memJobStore) ClaimNextPending(_ context.Context, _ time.Duration) (*domain.QuoteUpdate, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.queue) == 0 {
		return nil, nil
	}
	job := m.queue[0]
	m.queue = m.queue[1:]
	job.Attempts++
	job.Status = domain.StatusProcessing
	return &job, nil
}

func (m *memJobStore) CompleteUpdate(_ context.Context, id uuid.UUID, _ string, price decimal.Decimal, _ time.Time) error {
	m.mu.Lock()
	m.completed[id] = price
	m.mu.Unlock()
	m.completeDone <- id
	return nil
}

func (m *memJobStore) ScheduleRetry(_ context.Context, id uuid.UUID, next time.Time, _ string) error {
	m.mu.Lock()
	m.retried[id] = next
	m.mu.Unlock()
	m.retryDone <- id
	return nil
}

func (m *memJobStore) FailUpdate(_ context.Context, id uuid.UUID, errMsg string) error {
	m.mu.Lock()
	m.failed[id] = errMsg
	m.mu.Unlock()
	m.failDone <- id
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestPoolCompletesJobOnNotify(t *testing.T) {
	jobID := uuid.New()
	store := newMemJobStore(domain.QuoteUpdate{
		ID:            jobID,
		CurrencyPair:  "EUR/MXN",
		BaseCurrency:  "EUR",
		QuoteCurrency: "MXN",
		Status:        domain.StatusPending,
	})
	wantRate := decimal.RequireFromString("21.4523")
	prov := &stubProvider{
		fn: func(_ context.Context, base, quote string) (decimal.Decimal, error) {
			if base != "EUR" || quote != "MXN" {
				t.Errorf("unexpected pair %s/%s", base, quote)
			}
			return wantRate, nil
		},
	}

	pool := NewPool(store, prov, discardLogger(), Config{
		WorkerCount:    1,
		PollInterval:   time.Hour,
		LeaseDuration:  30 * time.Second,
		MaxAttempts:    3,
		RetryBaseDelay: time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)
	pool.Notify()

	select {
	case gotID := <-store.completeDone:
		if gotID != jobID {
			t.Fatalf("completed id = %v, want %v", gotID, jobID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job completion")
	}

	cancel()
	pool.Wait()

	store.mu.Lock()
	gotRate := store.completed[jobID]
	store.mu.Unlock()
	if !gotRate.Equal(wantRate) {
		t.Errorf("completed rate = %s, want %s", gotRate, wantRate)
	}
}

func TestPoolSchedulesRetryOnTemporaryError(t *testing.T) {
	jobID := uuid.New()
	store := newMemJobStore(domain.QuoteUpdate{
		ID:            jobID,
		CurrencyPair:  "USD/MXN",
		BaseCurrency:  "USD",
		QuoteCurrency: "MXN",
		Status:        domain.StatusPending,
	})
	prov := &stubProvider{
		fn: func(_ context.Context, _, _ string) (decimal.Decimal, error) {
			return decimal.Zero, &provider.Error{Temporary: true, StatusCode: 503, Message: "Service Unavailable"}
		},
	}

	pool := NewPool(store, prov, discardLogger(), Config{
		WorkerCount:    1,
		PollInterval:   time.Hour,
		LeaseDuration:  30 * time.Second,
		MaxAttempts:    3,
		RetryBaseDelay: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	pool.Start(ctx)

	select {
	case gotID := <-store.retryDone:
		if gotID != jobID {
			t.Fatalf("retried id = %v, want %v", gotID, jobID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for retry scheduling")
	}

	cancel()
	pool.Wait()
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
			providerErr: &provider.Error{Temporary: false, StatusCode: 404, Message: "Not Found"},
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
			store := newMemJobStore(domain.QuoteUpdate{
				ID:            jobID,
				CurrencyPair:  "EUR/USD",
				BaseCurrency:  "EUR",
				QuoteCurrency: "USD",
				Status:        domain.StatusPending,
				Attempts:      tc.attempts,
			})
			prov := &stubProvider{
				fn: func(_ context.Context, _, _ string) (decimal.Decimal, error) {
					return decimal.Zero, tc.providerErr
				},
			}

			pool := NewPool(store, prov, discardLogger(), Config{
				WorkerCount:    1,
				PollInterval:   time.Hour,
				LeaseDuration:  30 * time.Second,
				MaxAttempts:    3,
				RetryBaseDelay: time.Second,
			})

			ctx, cancel := context.WithCancel(context.Background())
			pool.Start(ctx)

			select {
			case gotID := <-store.failDone:
				if gotID != jobID {
					t.Fatalf("failed id = %v, want %v", gotID, jobID)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for permanent failure")
			}

			cancel()
			pool.Wait()
		})
	}
}
