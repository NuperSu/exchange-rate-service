package config

import (
	"log/slog"
	"testing"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/worker"
)

func TestLoad(t *testing.T) {
	cfg, err := load(env.Options{Environment: map[string]string{}})
	require.NoError(t, err)
	require.Equal(t, ":8080", cfg.HTTPAddr)
	require.Equal(t, 1, cfg.Worker.Count)
	require.Equal(t, "https://economia.awesomeapi.com.br", cfg.AwesomeAPIBaseURL)
	require.Equal(t, 10*time.Second, cfg.AwesomeAPITimeout)
	require.Empty(t, cfg.AwesomeAPIKey)
	require.Equal(t, []string{"EUR", "MXN", "USD"}, cfg.SupportedCurrencies)

	cfg, err = load(env.Options{Environment: map[string]string{
		"HTTP_ADDR": ":9090", "LOG_LEVEL": "warn", "SUPPORTED_CURRENCIES": "usd, eur, mxn, gbp, USD",
		"WORKER_COUNT": "4", "WORKER_POLL_INTERVAL": "500ms", "WORKER_LEASE_DURATION": "45s",
		"WORKER_MAX_ATTEMPTS": "5", "WORKER_RETRY_BASE_DELAY": "750ms",
		"AWESOMEAPI_BASE_URL": "https://example.test/api", "AWESOMEAPI_TIMEOUT": "7s", "AWESOMEAPI_KEY": "test-key",
	}})
	require.NoError(t, err)
	require.Equal(t, ":9090", cfg.HTTPAddr)
	require.Equal(t, slog.LevelWarn, cfg.LogLevel)
	require.Equal(t, []string{"EUR", "GBP", "MXN", "USD"}, cfg.SupportedCurrencies)
	require.Equal(t, worker.Config{Count: 4, PollInterval: time.Second / 2, LeaseDuration: 45 * time.Second,
		MaxAttempts: 5, RetryBaseDelay: 750 * time.Millisecond}, cfg.Worker)
	require.Equal(t, "https://example.test/api", cfg.AwesomeAPIBaseURL)
	require.Equal(t, 7*time.Second, cfg.AwesomeAPITimeout)
	require.Equal(t, "test-key", cfg.AwesomeAPIKey)
}

func TestInvalidSettings(t *testing.T) {
	for key, values := range map[string][]string{
		"WORKER_COUNT": {"0"}, "WORKER_MAX_ATTEMPTS": {"0"}, "WORKER_RETRY_BASE_DELAY": {"0s"},
		"SUPPORTED_CURRENCIES": {"USD", "EUR,UſD", "USD,123"}, "DB_MIN_CONNS": {"11"},
		"HTTP_READ_TIMEOUT": {"0s"}, "HTTP_REQUEST_TIMEOUT": {"0s", "10s"}, "HTTP_WRITE_TIMEOUT": {"-1s"},
		"HTTP_IDLE_TIMEOUT": {"0s"}, "SHUTDOWN_TIMEOUT": {"0s", "4s"}, "LOG_LEVEL": {"warning", "debg"},
		"AWESOMEAPI_BASE_URL": {"not-a-url", "https://:443", "https://example.test/api?a=b", "https://example.test/api?", "https://example.test/api#anchor", "https://user:pass@example.test"}, "AWESOMEAPI_TIMEOUT": {"0s", "9223372036854775807ns"}, "WORKER_LEASE_DURATION": {"0s", "-9223372036854775808ns", "15s"},
		"HTTP_ADDR": {" "}, "DATABASE_URL": {" "}, "DB_MAX_CONNS": {"0"}, "WORKER_POLL_INTERVAL": {"0s"},
	} {
		for _, value := range values {
			_, err := load(env.Options{Environment: map[string]string{key: value}})
			require.Errorf(t, err, "%s=%q", key, value)
		}
	}
}
