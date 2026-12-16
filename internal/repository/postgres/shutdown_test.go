package postgres

import (
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/config"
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
			lock := lockTable(t, ctx, pool, "quote_updates")
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			require.NoError(t, err)
			svc := service.NewQuoteService(repo, []string{"EUR", "MXN"}, nil)
			router := httptransport.NewRouter(svc, pool, nil)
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

			waitForBlockedQueries(t, ctx, lock, 1)
			if tc.shutdown {
				stop()
				require.ErrorIs(t, receive(t, done, time.Second), context.DeadlineExceeded)
				require.Zero(t, receive(t, status, time.Second))
			} else {
				require.Equal(t, http.StatusServiceUnavailable, receive(t, status, 3*time.Second))
				stop()
				require.NoError(t, receive(t, done, time.Second))
			}
			require.Eventually(t, func() bool { return pool.Stat().AcquiredConns() == 1 }, time.Second, 5*time.Millisecond)
			require.NoError(t, lock.Rollback(ctx))
			var count int
			if err := pool.QueryRow(ctx, "SELECT count(*) FROM quote_updates").Scan(&count); err != nil || count != 0 {
				t.Fatalf("updates after cancellation = %d, err = %v", count, err)
			}
		})
	}
}
