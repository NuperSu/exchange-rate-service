package provider

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

var eurMXN = domain.CurrencyPair{Base: "EUR", Quote: "MXN"}

func TestAwesomeAPIGetRate(t *testing.T) {
	for _, key := range []string{"", "test-key"} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			assert.Equal(t, "GET", r.Method)
			assert.Equal(t, "/json/last/EUR-MXN", r.RequestURI)
			assert.Equal(t, key, r.Header.Get("x-api-key"))
			assert.Equal(t, key != "", r.Header.Values("x-api-key") != nil)
			_, _ = w.Write([]byte(`{"EURMXN":{"code":"EUR","codein":"MXN","bid":"21.4708","ask":"21.4772","timestamp":"1797237990"}}`))
		}))
		got, err := NewAwesomeAPIClient(srv.URL+"/", time.Second, key).GetRate(t.Context(), eurMXN)
		srv.Close()
		require.NoError(t, err)
		require.Equal(t, "21.4740", domain.FormatPrice(got))
	}
}

func TestAwesomeAPIMidpoint(t *testing.T) {
	for _, tc := range []struct{ name, bid, ask, want string }{
		{"equal", "1.200", "1.200", "1.200"},
		{"different scales", "1.2", "1.205", "1.2025"},
		{"integer prices", "1", "2", "1.5"},
		{"high precision", "0.12345678901234567890", "0.12345678901234567891", "0.123456789012345678905"},
		{"scientific notation", "2.500e1", "2.501e1", "25.005"},
		{"missing bid", "", "1", ""},
		{"missing ask", "1", "", ""},
		{"malformed", "1", "bad", ""},
		{"negative", "-1", "2", ""},
		{"zero", "0", "2", ""},
		{"crossed", "3", "2", ""},
		{"large exponent", "1", "1e131072", ""},
		{"beyond input scale limit", "1e-10001", "1", ""},
		{"exact at input scale limit", "1e-10000", "3e-10000", "0." + strings.Repeat("0", 9999) + "2"},
		{"exact midpoint one place beyond input limit", "1e-10000", "2e-10000", "0." + strings.Repeat("0", 9999) + "15"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (awesomeQuote{Bid: tc.bid, Ask: tc.ask}).midpoint()
			if tc.want == "" {
				require.Error(t, err)
				require.False(t, IsTemporary(err))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.want, domain.FormatPrice(got))
		})
	}
}

func TestPostgresNumericIntegerDigitLimit(t *testing.T) {
	atLimit := strings.Repeat("9", maxNumericIntegerDigits)
	_, ok := parsePrice(atLimit)
	require.True(t, ok)
	_, ok = parsePrice(atLimit + "9")
	require.False(t, ok)
}

func TestAwesomeAPIResponses(t *testing.T) {
	const quote = `{"EURMXN":{"code":"EUR","codein":"MXN","bid":"1","ask":"2"}}`
	atLimit := quote + strings.Repeat(" ", maxAwesomeResponseBytes-len(quote))
	for _, tc := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"unavailable", 503, "", "temporary"},
		{"rate limit", 429, "", "temporary"},
		{"timeout", 408, "", "temporary"},
		{"invalid key", 401, "", "permanent"},
		{"unknown pair", 404, "", "permanent"},
		{"redirect", 302, "", "permanent"},
		{"malformed", 200, "{bad", "permanent"},
		{"wrong key", 200, `{"USDMXN":{"code":"EUR","codein":"MXN","bid":"1","ask":"2"}}`, "permanent"},
		{"wrong base", 200, `{"EURMXN":{"code":"USD","codein":"MXN","bid":"1","ask":"2"}}`, "permanent"},
		{"wrong quote", 200, `{"EURMXN":{"code":"EUR","codein":"USD","bid":"1","ask":"2"}}`, "permanent"},
		{"duplicate bid", 200, `{"EURMXN":{"code":"EUR","codein":"MXN","bid":"1","bid":"2","ask":"2"}}`, "permanent"},
		{"one byte over", 200, atLimit + " ", "permanent"},
		{"at limit", 200, atLimit, "success"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/json/last/EUR-MXN", r.URL.Path)
				if tc.status == http.StatusFound && r.URL.Path != "/redirected" {
					w.Header().Set("Location", "/redirected")
				}
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			_, err := NewAwesomeAPIClient(srv.URL, time.Second, "test-key").GetRate(t.Context(), eurMXN)
			if tc.want == "success" {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				require.NotContains(t, err.Error(), "test-key")
				require.Equal(t, tc.want == "temporary", IsTemporary(err))
			}
		})
	}
}

func TestAwesomeAPIInterruptedResponse(t *testing.T) {
	for _, stall := range []bool{true, false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Length", "100")
			_, _ = w.Write([]byte(`{"EURMXN":`))
			w.(http.Flusher).Flush()
			if stall {
				<-r.Context().Done()
			}
		}))
		client := NewAwesomeAPIClient(srv.URL, 250*time.Millisecond, "")
		_, err := client.GetRate(t.Context(), eurMXN)
		srv.Close()
		if !IsTemporary(err) {
			t.Fatalf("stall=%v: expected temporary error, got %v", stall, err)
		}
	}
}
