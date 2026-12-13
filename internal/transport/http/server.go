package httptransport

import (
	"context"
	"errors"
	"net"
	"net/http"

	"exchange-rate-service/internal/config"
)

// Serve drains active requests on shutdown and cancels outstanding work at the deadline.
func Serve(ctx context.Context, listener net.Listener, handler http.Handler, cfg config.Config) error {
	// Keep request contexts alive during graceful shutdown.
	requests, cancelRequests := context.WithCancel(context.Background())
	defer cancelRequests()
	srv := &http.Server{
		BaseContext: func(net.Listener) context.Context { return requests },
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requestCtx, cancel := context.WithTimeout(r.Context(), cfg.HTTPRequestTimeout)
			defer cancel()
			handler.ServeHTTP(w, r.WithContext(requestCtx))
		}),
		// A context deadline alone cannot interrupt a blocked request body read.
		ReadTimeout:  min(cfg.HTTPReadTimeout, cfg.HTTPRequestTimeout),
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	}

	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		return errors.Join(err, srv.Close())
	case <-ctx.Done():
	}

	drain, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(drain); err != nil {
		return errors.Join(err, srv.Close())
	}
	return nil
}
