package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"currency-rate-display/internal/config"
	"currency-rate-display/internal/domain"
	"currency-rate-display/internal/provider"
	"currency-rate-display/internal/repository/postgres"
	"currency-rate-display/internal/service"
	httptransport "currency-rate-display/internal/transport/http"
	"currency-rate-display/internal/worker"
)

func main() {
	if err := run(); err != nil {
		slog.Error("server exited with error", slog.Any("error", err))
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	rootCtx, stopSignals := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSignals()

	logger.Info("connecting to PostgreSQL")
	dbPool, err := postgres.NewPool(rootCtx, cfg.DatabaseURL, cfg.DBMaxConns, cfg.DBMinConns)
	if err != nil {
		return err
	}
	defer dbPool.Close()

	logger.Info("applying database migrations")
	if err := postgres.RunMigrations(rootCtx, dbPool); err != nil {
		return err
	}

	repo := postgres.NewQuoteRepository(dbPool)
	validator := domain.NewCurrencyValidator(cfg.SupportedCurrencies)
	rateProvider := provider.NewFrankfurterClient(cfg.FrankfurterBaseURL, cfg.FrankfurterTimeout)

	workerPool := worker.NewPool(repo, rateProvider, logger, worker.Config{
		WorkerCount:    cfg.WorkerCount,
		PollInterval:   cfg.WorkerPollInterval,
		LeaseDuration:  cfg.WorkerLeaseDuration,
		MaxAttempts:    cfg.WorkerMaxAttempts,
		RetryBaseDelay: cfg.WorkerRetryBaseDelay,
	})

	quoteSvc := service.NewQuoteService(repo, validator, workerPool, cfg.InFlightDedupEnabled)
	handler := httptransport.NewHandler(quoteSvc, repo, logger)
	router := httptransport.NewRouter(handler, logger)

	srv := &http.Server{
		Addr:         cfg.HTTPAddr,
		Handler:      router,
		ReadTimeout:  cfg.HTTPReadTimeout,
		WriteTimeout: cfg.HTTPWriteTimeout,
		IdleTimeout:  cfg.HTTPIdleTimeout,
	}

	workerCtx, cancelWorkers := context.WithCancel(context.Background())
	workerPool.Start(workerCtx)

	serverErrCh := make(chan error, 1)
	go func() {
		logger.Info("HTTP server listening",
			slog.String("addr", cfg.HTTPAddr),
			slog.Any("supported_currencies", validator.Supported()),
			slog.Bool("inflight_dedup_enabled", cfg.InFlightDedupEnabled),
			slog.Int("worker_count", cfg.WorkerCount),
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErrCh <- err
		}
		close(serverErrCh)
	}()

	var runErr error
	select {
	case err := <-serverErrCh:
		runErr = err
	case <-rootCtx.Done():
		logger.Info("shutdown signal received")
	}

	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancelShutdown()

	logger.Info("shutting down HTTP server")
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("HTTP server shutdown error", slog.Any("error", err))
		if runErr == nil {
			runErr = err
		}
	}

	logger.Info("stopping background workers")
	cancelWorkers()
	workersDone := make(chan struct{})
	go func() {
		workerPool.Wait()
		close(workersDone)
	}()

	select {
	case <-workersDone:
		logger.Info("background workers stopped cleanly")
	case <-shutdownCtx.Done():
		logger.Warn("timed out waiting for background workers to exit")
	}

	return runErr
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}

	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: level,
	}))
}
