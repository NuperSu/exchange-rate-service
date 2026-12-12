package config

import (
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"

	"exchange-rate-service/internal/domain"
	"exchange-rate-service/internal/worker"
)

// Config holds all runtime configuration loaded from environment variables.
type Config struct {
	// HTTP server
	HTTPAddr         string        `env:"HTTP_ADDR" envDefault:":8080"`
	HTTPReadTimeout  time.Duration `env:"HTTP_READ_TIMEOUT" envDefault:"5s"`
	HTTPWriteTimeout time.Duration `env:"HTTP_WRITE_TIMEOUT" envDefault:"10s"`
	HTTPIdleTimeout  time.Duration `env:"HTTP_IDLE_TIMEOUT" envDefault:"60s"`
	ShutdownTimeout  time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`

	// Logging
	LogLevel string `env:"LOG_LEVEL" envDefault:"info"`

	// Database
	DatabaseURL string `env:"DATABASE_URL" envDefault:"postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable"`
	DBMaxConns  int32  `env:"DB_MAX_CONNS" envDefault:"10"`
	DBMinConns  int32  `env:"DB_MIN_CONNS" envDefault:"2"`

	// Domain & Idempotency
	SupportedCurrencies  []string `env:"SUPPORTED_CURRENCIES" envSeparator:"," envDefault:"USD,EUR,MXN"`
	InFlightDedupEnabled bool     `env:"INFLIGHT_DEDUP_ENABLED" envDefault:"true"`

	// Background Worker
	WorkerCount          int           `env:"WORKER_COUNT" envDefault:"1"`
	WorkerPollInterval   time.Duration `env:"WORKER_POLL_INTERVAL" envDefault:"2s"`
	WorkerLeaseDuration  time.Duration `env:"WORKER_LEASE_DURATION" envDefault:"30s"`
	WorkerMaxAttempts    int           `env:"WORKER_MAX_ATTEMPTS" envDefault:"3"`
	WorkerRetryBaseDelay time.Duration `env:"WORKER_RETRY_BASE_DELAY" envDefault:"2s"`

	// External Rate Provider (Frankfurter)
	FrankfurterBaseURL string        `env:"FRANKFURTER_BASE_URL" envDefault:"https://api.frankfurter.dev"`
	FrankfurterTimeout time.Duration `env:"FRANKFURTER_TIMEOUT" envDefault:"10s"`
}

// Load parses configuration from environment variables and validates invariants.
func Load() (Config, error) {
	cfg, err := env.ParseAs[Config]()
	if err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
}

// ParseLogLevel parses a configured log level string into a slog.Level.
func ParseLogLevel(raw string) (slog.Level, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	if normalized == "warning" {
		normalized = "warn"
	}
	var level slog.Level
	if err := level.UnmarshalText([]byte(normalized)); err != nil {
		return slog.LevelInfo, fmt.Errorf("invalid LOG_LEVEL %q: must be debug, info, warn, or error", raw)
	}
	return level, nil
}

// Validate checks configuration values and normalizes currency codes.
func (c *Config) Validate() error {
	if strings.TrimSpace(c.HTTPAddr) == "" {
		return fmt.Errorf("HTTP_ADDR must not be empty")
	}
	if c.HTTPReadTimeout <= 0 {
		return fmt.Errorf("HTTP_READ_TIMEOUT must be > 0")
	}
	if c.HTTPWriteTimeout <= 0 {
		return fmt.Errorf("HTTP_WRITE_TIMEOUT must be > 0")
	}
	if c.HTTPIdleTimeout <= 0 {
		return fmt.Errorf("HTTP_IDLE_TIMEOUT must be > 0")
	}
	if c.ShutdownTimeout < worker.PersistShutdownTimeout {
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be >= %s", worker.PersistShutdownTimeout)
	}
	if _, err := ParseLogLevel(c.LogLevel); err != nil {
		return err
	}
	if strings.TrimSpace(c.DatabaseURL) == "" {
		return fmt.Errorf("DATABASE_URL must not be empty")
	}
	if c.DBMaxConns < 1 {
		return fmt.Errorf("DB_MAX_CONNS must be >= 1")
	}
	if c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		return fmt.Errorf("DB_MIN_CONNS must be between 0 and DB_MAX_CONNS")
	}
	if c.WorkerCount < 1 {
		return fmt.Errorf("WORKER_COUNT must be >= 1")
	}
	if c.WorkerPollInterval <= 0 {
		return fmt.Errorf("WORKER_POLL_INTERVAL must be > 0")
	}
	if c.WorkerLeaseDuration <= 0 {
		return fmt.Errorf("WORKER_LEASE_DURATION must be > 0")
	}
	if c.WorkerMaxAttempts < 1 {
		return fmt.Errorf("WORKER_MAX_ATTEMPTS must be >= 1")
	}
	if c.WorkerRetryBaseDelay <= 0 {
		return fmt.Errorf("WORKER_RETRY_BASE_DELAY must be > 0")
	}
	parsedBaseURL, err := url.Parse(strings.TrimSpace(c.FrankfurterBaseURL))
	if err != nil || (parsedBaseURL.Scheme != "http" && parsedBaseURL.Scheme != "https") || parsedBaseURL.Host == "" {
		return fmt.Errorf("FRANKFURTER_BASE_URL must be a valid http or https URL")
	}
	if c.FrankfurterTimeout <= 0 {
		return fmt.Errorf("FRANKFURTER_TIMEOUT must be > 0")
	}
	if c.WorkerLeaseDuration <= c.FrankfurterTimeout+worker.PersistShutdownTimeout {
		return fmt.Errorf("WORKER_LEASE_DURATION must exceed FRANKFURTER_TIMEOUT by more than %s", worker.PersistShutdownTimeout)
	}

	normalized, err := domain.NormalizeCurrencies(c.SupportedCurrencies)
	if err != nil {
		return fmt.Errorf("SUPPORTED_CURRENCIES: %w", err)
	}
	if len(normalized) < 2 {
		return fmt.Errorf("SUPPORTED_CURRENCIES must contain at least 2 distinct currencies")
	}
	c.SupportedCurrencies = normalized

	return nil
}
