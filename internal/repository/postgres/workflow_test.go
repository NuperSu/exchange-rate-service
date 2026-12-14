package postgres

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
	"exchange-rate-service/internal/service"
	httptransport "exchange-rate-service/internal/transport/http"
	"exchange-rate-service/internal/worker"
)

func TestIntegrationHTTPWorkerRestart(t *testing.T) {
	repo, _ := setupTestRepo(t)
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
	cfg := worker.Config{WorkerCount: 1, MaxAttempts: 2, LeaseDuration: time.Minute, PollInterval: time.Hour, RetryBaseDelay: time.Millisecond}
	start := func() (*worker.Pool, func()) {
		pool := worker.NewPool(repo, client, nil, cfg)
		ctx, cancel := context.WithCancel(context.Background())
		pool.Start(ctx)
		return pool, func() { cancel(); pool.Wait() }
	}
	first, stop := start()
	defer stop()
	svc := service.NewQuoteService(repo, domain.NewCurrencyValidator([]string{"IDR", "USD"}), first, true)
	router := httptransport.NewRouter(httptransport.NewHandler(svc, repo, nil))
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
