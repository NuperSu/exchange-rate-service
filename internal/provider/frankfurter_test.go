package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/shopspring/decimal"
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
			rate, err := client.GetRate(context.Background(), "eur", "mxn")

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
