package config

import (
	"log/slog"
	"os"
	"slices"
	"testing"
	"time"
)

var allConfigEnvKeys = []string{
	"HTTP_ADDR",
	"HTTP_READ_TIMEOUT",
	"HTTP_REQUEST_TIMEOUT",
	"HTTP_WRITE_TIMEOUT",
	"HTTP_IDLE_TIMEOUT",
	"SHUTDOWN_TIMEOUT",
	"LOG_LEVEL",
	"DATABASE_URL",
	"DB_MAX_CONNS",
	"DB_MIN_CONNS",
	"SUPPORTED_CURRENCIES",
	"WORKER_COUNT",
	"WORKER_POLL_INTERVAL",
	"WORKER_LEASE_DURATION",
	"WORKER_MAX_ATTEMPTS",
	"WORKER_RETRY_BASE_DELAY",
	"AWESOMEAPI_BASE_URL",
	"AWESOMEAPI_TIMEOUT",
	"AWESOMEAPI_KEY",
}

func clearConfigEnv(t *testing.T) {
	t.Helper()
	for _, k := range allConfigEnvKeys {
		if prev, ok := os.LookupEnv(k); ok {
			t.Cleanup(func() { _ = os.Setenv(k, prev) })
		} else {
			t.Cleanup(func() { _ = os.Unsetenv(k) })
		}
		_ = os.Unsetenv(k)
	}
}

func TestLoadDefaults(t *testing.T) {
	clearConfigEnv(t)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}

	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.Worker.Count != 1 {
		t.Errorf("Worker.Count = %d, want 1", cfg.Worker.Count)
	}
	if cfg.AwesomeAPIBaseURL != "https://economia.awesomeapi.com.br" {
		t.Errorf("AwesomeAPIBaseURL = %q, want https://economia.awesomeapi.com.br", cfg.AwesomeAPIBaseURL)
	}
	if cfg.AwesomeAPITimeout != 10*time.Second {
		t.Errorf("AwesomeAPITimeout = %v, want 10s", cfg.AwesomeAPITimeout)
	}
	if cfg.AwesomeAPIKey != "" {
		t.Error("expected no AwesomeAPI key by default")
	}
	if len(cfg.SupportedCurrencies) != 3 {
		t.Errorf("SupportedCurrencies = %v, want 3 currencies", cfg.SupportedCurrencies)
	}
}

func TestLoadCustomEnv(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("HTTP_ADDR", ":9090")
	t.Setenv("WORKER_COUNT", "4")
	t.Setenv("SUPPORTED_CURRENCIES", "usd, eur, mxn, gbp, USD")
	t.Setenv("WORKER_POLL_INTERVAL", "500ms")
	t.Setenv("WORKER_LEASE_DURATION", "45s")
	t.Setenv("WORKER_MAX_ATTEMPTS", "5")
	t.Setenv("WORKER_RETRY_BASE_DELAY", "750ms")
	t.Setenv("LOG_LEVEL", "warn")
	t.Setenv("AWESOMEAPI_BASE_URL", "https://example.test/api")
	t.Setenv("AWESOMEAPI_TIMEOUT", "7s")
	t.Setenv("AWESOMEAPI_KEY", "test-key")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() unexpected error: %v", err)
	}

	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q, want :9090", cfg.HTTPAddr)
	}
	if cfg.Worker.Count != 4 {
		t.Errorf("Worker.Count = %d, want 4", cfg.Worker.Count)
	}
	if cfg.Worker.PollInterval != 500*time.Millisecond {
		t.Errorf("Worker.PollInterval = %v, want 500ms", cfg.Worker.PollInterval)
	}
	if cfg.Worker.LeaseDuration != 45*time.Second || cfg.Worker.MaxAttempts != 5 || cfg.Worker.RetryBaseDelay != 750*time.Millisecond {
		t.Errorf("unexpected worker settings: %+v", cfg.Worker)
	}
	if cfg.LogLevel != slog.LevelWarn {
		t.Errorf("LogLevel = %v, want WARN", cfg.LogLevel)
	}
	if cfg.AwesomeAPIBaseURL != "https://example.test/api" || cfg.AwesomeAPITimeout != 7*time.Second || cfg.AwesomeAPIKey != "test-key" {
		t.Error("expected custom AwesomeAPI URL, timeout and key")
	}
	if !slices.Equal(cfg.SupportedCurrencies, []string{"EUR", "GBP", "MXN", "USD"}) {
		t.Errorf("SupportedCurrencies = %v, want 4 deduplicated currencies", cfg.SupportedCurrencies)
	}
}

func TestValidateErrors(t *testing.T) {
	tests := []struct {
		name string
		env  map[string]string
	}{
		{
			name: "zero workers",
			env:  map[string]string{"WORKER_COUNT": "0"},
		},
		{
			name: "zero worker max attempts",
			env:  map[string]string{"WORKER_MAX_ATTEMPTS": "0"},
		},
		{
			name: "zero worker retry base delay",
			env:  map[string]string{"WORKER_RETRY_BASE_DELAY": "0s"},
		},
		{
			name: "single currency",
			env:  map[string]string{"SUPPORTED_CURRENCIES": "USD"},
		},
		{
			name: "non-ASCII currency code",
			env:  map[string]string{"SUPPORTED_CURRENCIES": "EUR,UſD"},
		},
		{
			name: "invalid currency code",
			env:  map[string]string{"SUPPORTED_CURRENCIES": "USD,123"},
		},
		{
			name: "invalid db min conns",
			env:  map[string]string{"DB_MAX_CONNS": "2", "DB_MIN_CONNS": "5"},
		},
		{
			name: "zero http read timeout",
			env:  map[string]string{"HTTP_READ_TIMEOUT": "0s"},
		},
		{
			name: "zero request timeout",
			env:  map[string]string{"HTTP_REQUEST_TIMEOUT": "0s"},
		},
		{
			name: "no time left to write response",
			env:  map[string]string{"HTTP_REQUEST_TIMEOUT": "10s", "HTTP_WRITE_TIMEOUT": "10s"},
		},
		{
			name: "negative http write timeout",
			env:  map[string]string{"HTTP_WRITE_TIMEOUT": "-1s"},
		},
		{
			name: "zero http idle timeout",
			env:  map[string]string{"HTTP_IDLE_TIMEOUT": "0s"},
		},
		{
			name: "zero shutdown timeout",
			env:  map[string]string{"SHUTDOWN_TIMEOUT": "0s"},
		},
		{
			name: "shutdown timeout below worker persist budget",
			env:  map[string]string{"SHUTDOWN_TIMEOUT": "4s"},
		},
		{
			name: "nonstandard log level",
			env:  map[string]string{"LOG_LEVEL": "warning"},
		},
		{
			name: "invalid log level",
			env:  map[string]string{"LOG_LEVEL": "debg"},
		},
		{
			name: "invalid awesomeapi base url",
			env:  map[string]string{"AWESOMEAPI_BASE_URL": "not-a-url"},
		},
		{
			name: "zero awesomeapi timeout",
			env:  map[string]string{"AWESOMEAPI_TIMEOUT": "0s"},
		},
		{
			name: "zero lease",
			env:  map[string]string{"WORKER_LEASE_DURATION": "0s"},
		},
		{
			name: "lease does not exceed provider timeout and persistence margin",
			env:  map[string]string{"WORKER_LEASE_DURATION": "15s", "AWESOMEAPI_TIMEOUT": "10s"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearConfigEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			if _, err := Load(); err == nil {
				t.Errorf("Load() expected error for %s, got nil", tc.name)
			}
		})
	}
}
