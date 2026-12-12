package postgres

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"exchange-rate-service/internal/config"
	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/service"
	httptransport "exchange-rate-service/internal/transport/http"
)

func TestIntegrationBlockedEnqueue(t *testing.T) {
	for _, tc := range []struct {
		name           string
		requestTimeout time.Duration
		shutdown       bool
	}{
		{"request deadline", 500 * time.Millisecond, false},
		{"forced shutdown", 30 * time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, pool := setupTestRepo(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			lock, err := pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = lock.Rollback(context.Background()) }()
			if _, err := lock.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtext('EUR/MXN'))"); err != nil {
				t.Fatal(err)
			}

			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			svc := service.NewQuoteService(repo, domain.NewCurrencyValidator([]string{"EUR", "MXN"}), nil, true)
			router := httptransport.NewRouter(httptransport.NewHandler(svc, repo, nil))
			cfg := config.Config{HTTPRequestTimeout: tc.requestTimeout, ShutdownTimeout: 100 * time.Millisecond}
			serverCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- httptransport.Serve(serverCtx, listener, router, cfg) }()

			url := "http://" + listener.Addr().String() + "/api/v1/quotes/updates"
			client := &http.Client{Timeout: 3 * time.Second}
			status := make(chan int, 1)
			go func() {
				res, err := client.Post(url, "application/json", strings.NewReader(`{"currency_pair":"EUR/MXN"}`))
				if err != nil {
					status <- 0
					return
				}
				_ = res.Body.Close()
				status <- res.StatusCode
			}()

			// Confirm PostgreSQL is waiting on this transaction before triggering shutdown.
			for {
				var blocked bool
				err := lock.QueryRow(ctx, `SELECT EXISTS (
					SELECT 1 FROM pg_locks WHERE NOT granted AND pg_backend_pid() = ANY(pg_blocking_pids(pid))
				)`).Scan(&blocked)
				if err != nil {
					t.Fatal(err)
				}
				if blocked {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
			if tc.shutdown {
				stop()
				select {
				case err := <-done:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("shutdown error = %v", err)
					}
				case <-time.After(time.Second):
					t.Fatal("server did not honor shutdown timeout")
				}
				select {
				case got := <-status:
					if got != 0 {
						t.Fatalf("expected closed connection, got HTTP %d", got)
					}
				case <-time.After(time.Second):
					t.Fatal("client connection remained open after shutdown")
				}
			} else {
				if got := <-status; got != http.StatusServiceUnavailable {
					t.Fatalf("expected HTTP 503, got %d", got)
				}
				stop()
				if err := <-done; err != nil {
					t.Fatal(err)
				}
			}

			// The lock holder must be the only remaining checked-out connection.
			deadline := time.Now().Add(time.Second)
			for pool.Stat().AcquiredConns() != 1 {
				if time.Now().After(deadline) {
					t.Fatal("blocked request kept its database connection")
				}
				time.Sleep(5 * time.Millisecond)
			}
			if err := lock.Rollback(ctx); err != nil {
				t.Fatal(err)
			}
			var count int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM quote_updates").Scan(&count); err != nil || count != 0 {
				t.Fatalf("updates after cancellation = %d, err = %v", count, err)
			}
		})
	}
}
