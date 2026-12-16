package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
	"exchange-rate-service/internal/service"
	httptransport "exchange-rate-service/internal/transport/http"
	"exchange-rate-service/internal/worker"
)

func TestIntegrationHTTPWorkerRestart(t *testing.T) {
	repo, dbPool := setupTestRepo(t)
	var calls atomic.Int32
	started := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
			<-r.Context().Done()
		} else {
			_, _ = w.Write([]byte(`{"IDRUSD":{"code":"IDR","codein":"USD","bid":"0.00005441699","ask":"0.00005441701"}}`))
		}
	}))
	defer upstream.Close()
	client := provider.NewAwesomeAPIClient(upstream.URL, 5*time.Second, "")
	cfg := worker.Config{Count: 1, MaxAttempts: 2, LeaseDuration: time.Minute, PollInterval: time.Hour, RetryBaseDelay: time.Millisecond}
	start := func() (*worker.Pool, func()) {
		pool := worker.NewPool(repo, client, nil, cfg)
		ctx, cancel := context.WithCancel(context.Background())
		pool.Start(ctx)
		return pool, func() { cancel(); pool.Wait() }
	}
	first, stop := start()
	defer stop()
	svc := service.NewQuoteService(repo, []string{"IDR", "USD"}, first)
	router := httptransport.NewRouter(svc, dbPool, nil)
	request := func(method, path, body string, status int) map[string]string {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/api/v1/quotes/"+path, strings.NewReader(body))
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		router.ServeHTTP(rec, req)
		var result map[string]string
		if rec.Code != status || json.Unmarshal(rec.Body.Bytes(), &result) != nil {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body.String())
		}
		return result
	}
	id := request("POST", "updates", `{"currency_pair":"IDR/USD"}`, 202)["id"]
	select {
	case <-time.After(3 * time.Second):
		t.Fatal("provider was not called")
	case <-started:
	}
	stop()
	path := "updates/" + id
	if got := request("GET", path, "", 200); got["status"] != "pending" {
		t.Fatal(got)
	}
	_, shutdown := start()
	defer shutdown()
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := request("GET", path, "", 200)
		if got["status"] == "completed" {
			latest := request("GET", "latest?pair=IDR/USD", "", 200)
			if latest["id"] != id || got["price"] != "0.00005441700" || latest["price"] != got["price"] || latest["updated_at"] == "" || latest["updated_at"] != got["updated_at"] {
				t.Fatalf("update=%v latest=%v", got, latest)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("did not complete: %v", got)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

type recordingProvider struct {
	mu    sync.Mutex
	calls map[domain.CurrencyPair]int
	rates map[domain.CurrencyPair]decimal.Decimal
	delay time.Duration
}

func (p *recordingProvider) GetRate(_ context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
	if p.delay > 0 {
		time.Sleep(p.delay)
	}
	p.mu.Lock()
	p.calls[pair]++
	rate := p.rates[pair]
	p.mu.Unlock()
	return rate, nil
}

func TestIntegrationConcurrentWorkersClaimDistinctJobs(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := t.Context()

	pairs := []domain.CurrencyPair{
		{Base: "USD", Quote: "MXN"},
		{Base: "MXN", Quote: "USD"},
		{Base: "USD", Quote: "EUR"},
		{Base: "EUR", Quote: "USD"},
		{Base: "EUR", Quote: "MXN"},
		{Base: "MXN", Quote: "EUR"},
	}

	rates := make(map[domain.CurrencyPair]decimal.Decimal, len(pairs))
	jobIDs := make(map[domain.CurrencyPair]uuid.UUID, len(pairs))
	for i, pair := range pairs {
		rates[pair] = decimal.RequireFromString("10.0000").Add(decimal.NewFromInt(int64(i)))
		u, created, err := repo.EnqueueUpdate(ctx, pair, "")
		if err != nil || !created {
			t.Fatalf("enqueue %s: created=%v err=%v", pair, created, err)
		}
		jobIDs[pair] = u.ID
	}

	prov := &recordingProvider{
		calls: make(map[domain.CurrencyPair]int, len(pairs)),
		rates: rates,
		delay: 25 * time.Millisecond,
	}

	pool := worker.NewPool(repo, prov, slog.New(slog.DiscardHandler), worker.Config{
		Count:          4,
		PollInterval:   time.Hour,
		LeaseDuration:  time.Minute,
		MaxAttempts:    3,
		RetryBaseDelay: time.Millisecond,
	})

	workerCtx, cancel := context.WithCancel(ctx)
	pool.Start(workerCtx)
	defer func() {
		cancel()
		pool.Wait()
	}()

	deadline := time.Now().Add(5 * time.Second)
	for {
		completed := 0
		for _, pair := range pairs {
			got, err := repo.GetUpdateByID(ctx, jobIDs[pair])
			if err != nil {
				t.Fatalf("GetUpdateByID(%s): %v", pair, err)
			}
			if got.Status == domain.StatusCompleted {
				completed++
			}
		}
		if completed == len(pairs) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d/%d jobs completed before deadline", completed, len(pairs))
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	pool.Wait()

	prov.mu.Lock()
	defer prov.mu.Unlock()
	totalCalls := 0
	for _, pair := range pairs {
		if got := prov.calls[pair]; got != 1 {
			t.Errorf("provider calls for %s = %d, want 1", pair, got)
		}
		totalCalls += prov.calls[pair]

		u, err := repo.GetUpdateByID(ctx, jobIDs[pair])
		if err != nil {
			t.Fatalf("GetUpdateByID(%s): %v", pair, err)
		}
		if u.Status != domain.StatusCompleted || u.Price == nil || !u.Price.Equal(rates[pair]) {
			t.Errorf("job %s = %+v, want completed with price %s", pair, u, rates[pair])
		}
	}
	if totalCalls != len(pairs) {
		t.Errorf("total provider calls = %d, want %d", totalCalls, len(pairs))
	}
}

func TestIntegrationHistoricalQuoteAfterAllowlistChange(t *testing.T) {
	repo, _ := setupTestRepo(t)
	ctx := t.Context()

	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}
	job := enqueueAndClaim(t, repo, pair)
	wantPrice := decimal.RequireFromString("21.4740")
	fetchedAt := time.Now().UTC().Truncate(time.Microsecond)
	if err := repo.CompleteUpdate(ctx, job.ID, job.Attempts, wantPrice, fetchedAt); err != nil {
		t.Fatalf("CompleteUpdate: %v", err)
	}

	svc := service.NewQuoteService(repo, []string{"USD", "EUR"}, nil)

	got, err := svc.GetUpdateByID(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetUpdateByID after allowlist change: %v", err)
	}
	if got.ID != job.ID || got.CurrencyPair != pair || got.Status != domain.StatusCompleted {
		t.Fatalf("got update = %+v, want completed %s", got, pair)
	}
	if got.Price == nil || domain.FormatPrice(*got.Price) != "21.4740" {
		t.Fatalf("got price = %v, want 21.4740", got.Price)
	}
	if got.FetchedAt == nil || !got.FetchedAt.Equal(fetchedAt) {
		t.Fatalf("got fetched_at = %v, want %v", got.FetchedAt, fetchedAt)
	}

	if _, err := svc.RequestUpdate(ctx, "EUR/MXN", ""); !errors.Is(err, domain.ErrUnsupportedCurrency) {
		t.Fatalf("RequestUpdate(EUR/MXN) error = %v, want ErrUnsupportedCurrency", err)
	}
}
