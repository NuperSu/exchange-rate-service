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

type Config struct {
	HTTPAddr           string        `env:"HTTP_ADDR" envDefault:":8080"`
	HTTPReadTimeout    time.Duration `env:"HTTP_READ_TIMEOUT" envDefault:"5s"`
	HTTPRequestTimeout time.Duration `env:"HTTP_REQUEST_TIMEOUT" envDefault:"5s"`
	HTTPWriteTimeout   time.Duration `env:"HTTP_WRITE_TIMEOUT" envDefault:"10s"`
	HTTPIdleTimeout    time.Duration `env:"HTTP_IDLE_TIMEOUT" envDefault:"60s"`
	ShutdownTimeout    time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`

	LogLevel slog.Level `env:"LOG_LEVEL" envDefault:"info"`

	DatabaseURL string `env:"DATABASE_URL" envDefault:"postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable"`
	DBMaxConns  int32  `env:"DB_MAX_CONNS" envDefault:"10"`
	DBMinConns  int32  `env:"DB_MIN_CONNS" envDefault:"2"`

	SupportedCurrencies []string `env:"SUPPORTED_CURRENCIES" envSeparator:"," envDefault:"USD,EUR,MXN"`

	Worker worker.Config `envPrefix:"WORKER_"`

	AwesomeAPIBaseURL string        `env:"AWESOMEAPI_BASE_URL" envDefault:"https://economia.awesomeapi.com.br"`
	AwesomeAPITimeout time.Duration `env:"AWESOMEAPI_TIMEOUT" envDefault:"10s"`
	AwesomeAPIKey     string        `env:"AWESOMEAPI_KEY"`
}

func Load() (Config, error) {
	return load(env.Options{})
}

func load(opts env.Options) (Config, error) {
	cfg, err := env.ParseAsWithOptions[Config](opts)
	if err != nil {
		return Config{}, fmt.Errorf("parse config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return Config{}, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
}

// Validate checks configuration values and normalizes currency codes.
func (c *Config) Validate() error {
	parsedBaseURL, err := url.Parse(strings.TrimSpace(c.AwesomeAPIBaseURL))
	switch {
	case strings.TrimSpace(c.HTTPAddr) == "":
		return fmt.Errorf("HTTP_ADDR must not be empty")
	case c.HTTPReadTimeout <= 0:
		return fmt.Errorf("HTTP_READ_TIMEOUT must be > 0")
	case c.HTTPRequestTimeout <= 0 || c.HTTPRequestTimeout >= c.HTTPWriteTimeout:
		return fmt.Errorf("HTTP_REQUEST_TIMEOUT must be positive and less than HTTP_WRITE_TIMEOUT")
	case c.HTTPIdleTimeout <= 0:
		return fmt.Errorf("HTTP_IDLE_TIMEOUT must be > 0")
	case c.ShutdownTimeout < worker.PersistShutdownTimeout:
		return fmt.Errorf("SHUTDOWN_TIMEOUT must be >= %s", worker.PersistShutdownTimeout)
	case strings.TrimSpace(c.DatabaseURL) == "":
		return fmt.Errorf("DATABASE_URL must not be empty")
	case c.DBMaxConns < 1:
		return fmt.Errorf("DB_MAX_CONNS must be >= 1")
	case c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns:
		return fmt.Errorf("DB_MIN_CONNS must be between 0 and DB_MAX_CONNS")
	case c.Worker.Count < 1:
		return fmt.Errorf("WORKER_COUNT must be >= 1")
	case c.Worker.PollInterval <= 0:
		return fmt.Errorf("WORKER_POLL_INTERVAL must be > 0")
	case c.Worker.MaxAttempts < 1:
		return fmt.Errorf("WORKER_MAX_ATTEMPTS must be >= 1")
	case c.Worker.RetryBaseDelay <= 0:
		return fmt.Errorf("WORKER_RETRY_BASE_DELAY must be > 0")
	case err != nil || (parsedBaseURL.Scheme != "http" && parsedBaseURL.Scheme != "https") || parsedBaseURL.Hostname() == "" ||
		parsedBaseURL.User != nil || parsedBaseURL.ForceQuery || parsedBaseURL.RawQuery != "" || strings.Contains(c.AwesomeAPIBaseURL, "#"):
		return fmt.Errorf("AWESOMEAPI_BASE_URL must be an http or https base URL without credentials, query, or fragment")
	case c.AwesomeAPITimeout <= 0:
		return fmt.Errorf("AWESOMEAPI_TIMEOUT must be > 0")
	case c.Worker.LeaseDuration <= worker.PersistShutdownTimeout ||
		c.Worker.LeaseDuration-worker.PersistShutdownTimeout <= c.AwesomeAPITimeout:
		return fmt.Errorf("WORKER_LEASE_DURATION must exceed AWESOMEAPI_TIMEOUT by more than %s", worker.PersistShutdownTimeout)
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
