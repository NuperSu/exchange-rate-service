package postgres

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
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
	router := httptransport.NewRouter(repo, []string{"IDR", "USD"}, first.Notify, dbPool, nil)
	request := func(method, path, body string, status int) map[string]string {
		t.Helper()
		rec := quoteRequest(t, router, method, path, body, status)
		var result map[string]string
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &result))
		if method == http.MethodPost {
			require.NotEmpty(t, result["id"])
			require.Equal(t, "/api/v1/quotes/updates/"+result["id"], rec.Header().Get("Location"))
		}
		return result
	}
	const update = `{"currency_pair":" idr / usd "}`
	accepted := request("POST", "updates", update, 202)
	id := accepted["id"]
	require.Equal(t, map[string]string{"id": id}, accepted)
	receive(t, started, 3*time.Second)
	stop()
	path := "updates/" + id
	require.Equal(t, "pending", request("GET", path, "", 200)["status"])
	_, shutdown := start()
	defer shutdown()
	deadline := time.Now().Add(3 * time.Second)
	got := request("GET", path, "", 200)
	for got["status"] != "completed" {
		require.True(t, time.Now().Before(deadline), got)
		time.Sleep(10 * time.Millisecond)
		got = request("GET", path, "", 200)
	}
	latest := request("GET", "latest?pair=IDR/USD", "", 200)
	require.Equal(t, id, latest["id"])
	require.Equal(t, "0.00005441700", got["price"])
	require.Equal(t, got["price"], latest["price"])
	require.NotEmpty(t, latest["updated_at"])
	require.Equal(t, got["updated_at"], latest["updated_at"])
	require.Equal(t, accepted, request("POST", "updates", update, 202), "replay through HTTP after completion")
	require.Equal(t, int32(2), calls.Load())
}

func quoteRequest(t *testing.T, router http.Handler, method, path, body string, status int) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(method, "/api/v1/quotes/"+path, strings.NewReader(body))
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", "workflow-quote")
	}
	router.ServeHTTP(rec, req)
	require.Equal(t, status, rec.Code, "%s %s: %s", method, path, rec.Body.String())
	return rec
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
		{Base: "USD", Quote: "MXN"}, {Base: "MXN", Quote: "USD"}, {Base: "USD", Quote: "EUR"},
		eurUSD, {Base: "EUR", Quote: "MXN"}, {Base: "MXN", Quote: "EUR"},
	}
	prov := &blockingProvider{make(chan domain.CurrencyPair, len(pairs)), make(chan struct{}), make(map[domain.CurrencyPair]decimal.Decimal)}
	ids := map[domain.CurrencyPair]uuid.UUID{}
	for i, pair := range pairs {
		prov.rates[pair] = decimal.New(int64(i+10)*10000, -4)
		ids[pair] = enqueue(t, repo, pair, "", true)
	}
	const workers = 4
	pool := worker.NewPool(repo, prov, slog.New(slog.DiscardHandler), worker.Config{
		Count: workers, PollInterval: time.Hour, LeaseDuration: time.Minute, MaxAttempts: 3, RetryBaseDelay: time.Millisecond})
	pool.Start(ctx)
	t.Cleanup(func() { pool.Wait(); require.Empty(t, prov.started) })

	// Keep each worker occupied until all four have distinct jobs.
	var seen []domain.CurrencyPair
	for i := range pairs {
		seen = append(seen, receive(t, prov.started, 5*time.Second))
		if i+1 == workers {
			close(prov.release)
		}
	}
	require.ElementsMatch(t, pairs, seen)
	for scalar[int](t, ctx, dbPool, "SELECT count(*) FROM quote_updates WHERE status = 'completed'") != len(pairs) {
		time.Sleep(10 * time.Millisecond)
	}
	for pair, id := range ids {
		u, err := repo.GetUpdateByID(ctx, id)
		require.NoError(t, err)
		require.Equal(t, domain.StatusCompleted, u.Status)
		require.NotNil(t, u.Price)
		require.Equal(t, prov.rates[pair].StringFixed(4), *u.Price)
	}
}

func TestIntegrationHistoricalQuoteAfterAllowlistChange(t *testing.T) {
	repo, dbPool := setupTestRepo(t)
	ctx := t.Context()

	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}
	job := enqueueAndClaim(t, repo, pair)
	wantPrice := decimal.RequireFromString("21.4740")
	before := scalar[time.Time](t, ctx, dbPool, "SELECT clock_timestamp()")
	require.NoError(t, repo.CompleteUpdate(ctx, job.ID, job.Attempts, wantPrice))
	after := scalar[time.Time](t, ctx, dbPool, "SELECT clock_timestamp()")

	router := httptransport.NewRouter(repo, []string{"EUR", "USD"}, nil, dbPool, nil)
	rec := quoteRequest(t, router, "GET", "updates/"+job.ID.String(), "", 200)
	var got map[string]string
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	require.Equal(t, job.ID.String(), got["id"])
	require.Equal(t, pair.String(), got["currency_pair"])
	require.Equal(t, "completed", got["status"])
	require.Equal(t, wantPrice.StringFixed(4), got["price"])
	fetchedAt, err := time.Parse(time.RFC3339Nano, got["updated_at"])
	require.NoError(t, err)
	require.WithinRange(t, fetchedAt, before, after)

	post := quoteRequest(t, router, "POST", "updates", `{"currency_pair":"EUR/MXN"}`, 400)
	latest := quoteRequest(t, router, "GET", "latest?pair=EUR/MXN", "", 400)
	for _, res := range []*httptest.ResponseRecorder{post, latest} {
		require.Contains(t, res.Body.String(), `"code":"UNSUPPORTED_CURRENCY"`)
	}
}
