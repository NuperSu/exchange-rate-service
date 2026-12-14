//go:build frankfurter

package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shopspring/decimal"

	"exchange-rate-service/internal/domain"
)

func TestFrankfurterClientGetRate(t *testing.T) {
	tests := []struct {
		name          string
		statusCode    int
		body          string
		delay         time.Duration
		timeout       time.Duration
		wantRate      string
		wantErr       bool
		wantTemporary bool
	}{
		{
			name:       "success exact decimal",
			statusCode: http.StatusOK,
			body:       `{"date":"2026-12-10","base":"EUR","quote":"MXN","rate":21.45231234}`,
			timeout:    2 * time.Second,
			wantRate:   "21.45231234",
		},
		{
			name:          "upstream 503 is temporary",
			statusCode:    http.StatusServiceUnavailable,
			body:          `{"error":"unavailable"}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: true,
		},
		{
			name:          "upstream 429 is temporary",
			statusCode:    http.StatusTooManyRequests,
			body:          `{"error":"rate limit"}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: true,
		},
		{
			name:          "upstream 404 is permanent",
			statusCode:    http.StatusNotFound,
			body:          `{"error":"not found"}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "malformed json is permanent",
			statusCode:    http.StatusOK,
			body:          `{bad json`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "zero rate is permanent",
			statusCode:    http.StatusOK,
			body:          `{"date":"2026-12-10","base":"EUR","quote":"MXN","rate":0}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "mismatched currency is permanent",
			statusCode:    http.StatusOK,
			body:          `{"date":"2026-12-10","base":"USD","quote":"MXN","rate":20.1}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "missing base currency is permanent",
			statusCode:    http.StatusOK,
			body:          `{"quote":"MXN","rate":20.1}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "missing quote currency is permanent",
			statusCode:    http.StatusOK,
			body:          `{"base":"EUR","rate":20.1}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "mismatched quote currency is permanent",
			statusCode:    http.StatusOK,
			body:          `{"base":"EUR","quote":"USD","rate":20.1}`,
			timeout:       2 * time.Second,
			wantErr:       true,
			wantTemporary: false,
		},
		{
			name:          "client timeout is temporary",
			statusCode:    http.StatusOK,
			body:          `{"date":"2026-12-10","base":"EUR","quote":"MXN","rate":21.45}`,
			delay:         150 * time.Millisecond,
			timeout:       30 * time.Millisecond,
			wantErr:       true,
			wantTemporary: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v2/rate/EUR/MXN" {
					t.Errorf("unexpected request path %q, want /v2/rate/EUR/MXN", r.URL.Path)
				}
				if tc.delay > 0 {
					time.Sleep(tc.delay)
				}
				w.WriteHeader(tc.statusCode)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()

			client := NewFrankfurterClient(srv.URL, tc.timeout)
			rate, err := client.GetRate(context.Background(), domain.CurrencyPair{Base: "EUR", Quote: "MXN"})

			if tc.wantErr {
				if err == nil {
					t.Fatalf("GetRate() expected error, got nil (rate=%s)", rate)
				}
				if gotTemp := IsTemporary(err); gotTemp != tc.wantTemporary {
					t.Errorf("IsTemporary(%v) = %v, want %v", err, gotTemp, tc.wantTemporary)
				}
				return
			}

			if err != nil {
				t.Fatalf("GetRate() unexpected error: %v", err)
			}
			wantDec := decimal.RequireFromString(tc.wantRate)
			if !rate.Equal(wantDec) {
				t.Errorf("GetRate() = %s, want %s", rate.String(), wantDec.String())
			}
		})
	}
}

func TestInterruptedResponseIsTemporary(t *testing.T) {
	for _, stall := range []bool{true, false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{"rate":`))
			w.(http.Flusher).Flush()
			if stall {
				<-r.Context().Done()
			}
		}))
		_, err := NewFrankfurterClient(srv.URL, 250*time.Millisecond).GetRate(context.Background(), domain.CurrencyPair{Base: "EUR", Quote: "USD"})
		srv.Close()
		if !IsTemporary(err) {
			t.Fatalf("stall=%v: expected temporary error, got %v", stall, err)
		}
	}
}

func TestRateScaleAndRange(t *testing.T) {
	for _, raw := range []string{"0.00005441700", "1e-16384", "1e131072"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(`{"base":"IDR","quote":"USD","rate":` + raw + `}`))
		}))
		rate, err := NewFrankfurterClient(srv.URL, time.Second).GetRate(context.Background(), domain.CurrencyPair{Base: "IDR", Quote: "USD"})
		srv.Close()
		if raw == "0.00005441700" {
			if err != nil || rate.Exponent() != -11 || rate.String() != "0.000054417" {
				t.Fatalf("rate=%v err=%v", rate, err)
			}
		} else if err == nil || IsTemporary(err) {
			t.Fatalf("expected permanent range error for %s", raw)
		}
	}
}
