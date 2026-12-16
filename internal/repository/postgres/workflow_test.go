package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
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

type blockingProvider struct {
	started chan domain.CurrencyPair
	release chan struct{}
	rates   map[domain.CurrencyPair]decimal.Decimal
}

func (p *blockingProvider) GetRate(ctx context.Context, pair domain.CurrencyPair) (decimal.Decimal, error) {
	select {
	case p.started <- pair:
	case <-ctx.Done():
		return decimal.Zero, ctx.Err()
	}
	select {
	case <-p.release:
		return p.rates[pair], nil
	case <-ctx.Done():
		return decimal.Zero, ctx.Err()
	}
}

func TestIntegrationConcurrentWorkersClaimDistinctJobs(t *testing.T) {
	repo, dbPool := setupTestRepo(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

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

	const workers = 4
	prov := &blockingProvider{
		started: make(chan domain.CurrencyPair, len(pairs)),
		release: make(chan struct{}),
		rates:   rates,
	}
	pool := worker.NewPool(repo, prov, slog.New(slog.DiscardHandler), worker.Config{
		Count:          workers,
		PollInterval:   time.Hour,
		LeaseDuration:  time.Minute,
		MaxAttempts:    3,
		RetryBaseDelay: time.Millisecond,
	})
	pool.Start(ctx)
	t.Cleanup(func() {
		pool.Wait()
		if extra := len(prov.started); extra != 0 {
			t.Errorf("unexpected extra provider calls: %d", extra)
		}
	})

	// Hold the first calls open until every worker owns a distinct job.
	seen := make(map[domain.CurrencyPair]bool)
	for len(seen) < len(pairs) {
		select {
		case pair := <-prov.started:
			if _, expected := jobIDs[pair]; !expected || seen[pair] {
				t.Fatalf("unexpected or duplicate provider call for %s", pair)
			}
			seen[pair] = true
			if len(seen) == workers {
				close(prov.release)
			}
		case <-ctx.Done():
			t.Fatalf("only %d provider calls started with %d workers: %v", len(seen), workers, ctx.Err())
		}
	}

	for {
		var completed int
		if err := dbPool.QueryRow(ctx, "SELECT count(*) FROM quote_updates WHERE status = 'completed'").Scan(&completed); err != nil {
			t.Fatalf("waiting for completed jobs: %v", err)
		}
		if completed == len(pairs) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, pair := range pairs {
		u, err := repo.GetUpdateByID(ctx, jobIDs[pair])
		if err != nil {
			t.Fatalf("GetUpdateByID(%s): %v", pair, err)
		}
		if u.Status != domain.StatusCompleted || u.Price == nil || !u.Price.Equal(rates[pair]) {
			t.Errorf("job %s = %+v, want completed with price %s", pair, u, rates[pair])
		}
	}
}

func TestIntegrationHistoricalQuoteAfterAllowlistChange(t *testing.T) {
	repo, dbPool := setupTestRepo(t)
	ctx := t.Context()

	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}
	job := enqueueAndClaim(t, repo, pair)
	wantPrice := decimal.RequireFromString("21.4740")
	var before, after time.Time
	if err := dbPool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&before); err != nil {
		t.Fatal(err)
	}
	if err := repo.CompleteUpdate(ctx, job.ID, job.Attempts, wantPrice); err != nil {
		t.Fatalf("CompleteUpdate: %v", err)
	}

	if err := dbPool.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&after); err != nil {
		t.Fatal(err)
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
	if got.FetchedAt == nil || got.FetchedAt.Before(before) || got.FetchedAt.After(after) {
		t.Fatalf("fetched_at = %v, want between %v and %v", got.FetchedAt, before, after)
	}

	if _, err := svc.RequestUpdate(ctx, "EUR/MXN", ""); !errors.Is(err, domain.ErrUnsupportedCurrency) {
		t.Fatalf("RequestUpdate(EUR/MXN) error = %v, want ErrUnsupportedCurrency", err)
	}
	if _, err := svc.GetLatestQuote(ctx, "EUR/MXN"); !errors.Is(err, domain.ErrUnsupportedCurrency) {
		t.Fatalf("GetLatestQuote(EUR/MXN) error = %v, want ErrUnsupportedCurrency", err)
	}
}
