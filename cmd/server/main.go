package main

import (
	"context"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"exchange-rate-service/internal/config"
	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/provider"
	"exchange-rate-service/internal/repository/postgres"
	"exchange-rate-service/internal/service"
	httptransport "exchange-rate-service/internal/transport/http"
	"exchange-rate-service/internal/worker"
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

	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: cfg.LogLevel.Level,
	}))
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
	rateProvider := provider.NewAwesomeAPIClient(cfg.AwesomeAPIBaseURL, cfg.AwesomeAPITimeout, cfg.AwesomeAPIKey)

	workerPool := worker.NewPool(repo, rateProvider, logger, worker.Config{
		WorkerCount:    cfg.WorkerCount,
		PollInterval:   cfg.WorkerPollInterval,
		LeaseDuration:  cfg.WorkerLeaseDuration,
		MaxAttempts:    cfg.WorkerMaxAttempts,
		RetryBaseDelay: cfg.WorkerRetryBaseDelay,
	})

	quoteSvc := service.NewQuoteService(repo, validator, workerPool, cfg.InFlightDedupEnabled)
	handler := httptransport.NewHandler(quoteSvc, repo, logger)
	router := httptransport.NewRouter(handler)

	listener, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}
	logger.Info("HTTP server listening",
		slog.String("addr", listener.Addr().String()),
		slog.Any("supported_currencies", validator.Supported()),
		slog.Bool("inflight_dedup_enabled", cfg.InFlightDedupEnabled),
	)

	// Workers stop fetching on the shutdown signal while active HTTP requests finish.
	workerPool.Start(rootCtx)
	err = httptransport.Serve(rootCtx, listener, router, cfg)
	stopSignals()
	workerPool.Wait()
	return err
}
