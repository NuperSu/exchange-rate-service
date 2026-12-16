package provider

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"exchange-rate-service/internal/domain"
)

func TestAwesomeAPIGetRate(t *testing.T) {
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}
	for _, tc := range []struct{ name, key string }{
		{"without key", ""},
		{"with key", "test-key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.RequestURI != "/json/last/EUR-MXN" {
					t.Error("expected GET /json/last/EUR-MXN without query parameters")
				}
				if r.Header.Get("x-api-key") != tc.key || r.Header.Values("x-api-key") != nil && tc.key == "" {
					t.Error("unexpected API key header")
				}
				_, _ = w.Write([]byte(`{"EURMXN":{"code":"EUR","codein":"MXN","bid":"21.4708","ask":"21.4772","timestamp":"1797237990"}}`))
			}))
			defer srv.Close()

			client := NewAwesomeAPIClient(srv.URL+"/", time.Second, tc.key)
			got, err := client.GetRate(t.Context(), pair)
			if err != nil || domain.FormatPrice(got) != "21.4740" {
				t.Fatalf("midpoint = %v, err = %v", got, err)
			}
		})
	}
}

func TestAwesomeAPIMidpoint(t *testing.T) {
	for _, tc := range []struct{ name, bid, ask, want string }{
		{"equal", "1.200", "1.200", "1.200"},
		{"different scales", "1.2", "1.205", "1.2025"},
		{"integer prices", "1", "2", "1.5"},
		{"high precision", "0.12345678901234567890", "0.12345678901234567891", "0.123456789012345678905"},
		{"missing bid", "", "1", ""},
		{"missing ask", "1", "", ""},
		{"malformed", "1", "bad", ""},
		{"negative", "-1", "2", ""},
		{"zero", "0", "2", ""},
		{"crossed", "3", "2", ""},
		{"large exponent", "1", "1e131072", ""},
		{"small exponent", "1e-16384", "1", ""},
		{"midpoint exceeds scale", "1e-16383", "2e-16383", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := (awesomeQuote{Bid: tc.bid, Ask: tc.ask}).midpoint()
			if tc.want == "" {
				if err == nil || IsTemporary(err) {
					t.Fatalf("expected permanent error, got %v", err)
				}
				return
			}
			if err != nil || domain.FormatPrice(got) != tc.want {
				t.Fatalf("midpoint = %s, err = %v, want %s", domain.FormatPrice(got), err, tc.want)
			}
		})
	}
}

func TestAwesomeAPIErrors(t *testing.T) {
	pair := domain.CurrencyPair{Base: "EUR", Quote: "MXN"}
	for _, tc := range []struct {
		name      string
		status    int
		body      string
		temporary bool
	}{
		{"unavailable", 503, "", true},
		{"rate limit", 429, "", true},
		{"timeout", 408, "", true},
		{"invalid key", 401, "", false},
		{"unknown pair", 404, "", false},
		{"malformed", 200, "{bad", false},
		{"wrong key", 200, `{"USDMXN":{"code":"EUR","codein":"MXN","bid":"1","ask":"2"}}`, false},
		{"wrong base", 200, `{"EURMXN":{"code":"USD","codein":"MXN","bid":"1","ask":"2"}}`, false},
		{"wrong quote", 200, `{"EURMXN":{"code":"EUR","codein":"USD","bid":"1","ask":"2"}}`, false},
		{"duplicate bid", 200, `{"EURMXN":{"code":"EUR","codein":"MXN","bid":"1","bid":"2","ask":"2"}}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			_, err := NewAwesomeAPIClient(srv.URL, time.Second, "").GetRate(t.Context(), pair)
			if err == nil || IsTemporary(err) != tc.temporary {
				t.Fatalf("err = %v, want temporary = %v", err, tc.temporary)
			}
		})
	}
}

func TestAwesomeAPIResponseSizeLimit(t *testing.T) {
	const quote = `{"EURMXN":{"code":"EUR","codein":"MXN","bid":"1","ask":"2"}}`
	atLimit := quote + strings.Repeat(" ", maxAwesomeResponseBytes-len(quote))
	for _, tc := range []struct {
		name, body string
		wantError  bool
	}{
		{"at limit", atLimit, false},
		{"one byte over", atLimit + " ", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			client := NewAwesomeAPIClient(srv.URL, time.Second, "")
			_, err := client.GetRate(t.Context(), domain.CurrencyPair{Base: "EUR", Quote: "MXN"})
			if tc.wantError {
				if err == nil || IsTemporary(err) {
					t.Fatalf("expected permanent size error, got %v", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestAwesomeAPIRedirect(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirected" {
			t.Error("client followed redirect with API credentials")
			return
		}
		http.Redirect(w, r, "/redirected", http.StatusFound)
	}))
	defer srv.Close()
	client := NewAwesomeAPIClient(srv.URL, time.Second, "test-key")
	_, err := client.GetRate(t.Context(), domain.CurrencyPair{Base: "EUR", Quote: "MXN"})
	if err == nil || IsTemporary(err) || strings.Contains(err.Error(), "test-key") {
		t.Fatal("expected permanent redirect error without credentials")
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
		_, err := client.GetRate(context.Background(), domain.CurrencyPair{Base: "EUR", Quote: "MXN"})
		srv.Close()
		if !IsTemporary(err) {
			t.Fatalf("stall=%v: expected temporary error, got %v", stall, err)
		}
	}
}
