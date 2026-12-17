package httptransport

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

const (
	updates   = "/api/v1/quotes/updates"
	latest    = "/api/v1/quotes/latest"
	validBody = `{"currency_pair":"EUR/MXN"}`
)

type stubService struct {
	update    domain.QuoteUpdate
	err       error
	pair, key string
}

func (s *stubService) RequestUpdate(_ context.Context, pair, key string) (domain.QuoteUpdate, error) {
	s.pair, s.key = pair, key
	return s.update, s.err
}
func (s *stubService) GetUpdateByID(_ context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	if id != s.update.ID {
		return domain.QuoteUpdate{}, domain.ErrNotFound
	}
	return s.update, nil
}
func (s *stubService) GetLatestQuote(_ context.Context, pair string) (domain.LatestQuote, error) {
	u := s.update
	if pair != u.CurrencyPair.String() {
		return domain.LatestQuote{}, domain.ErrNotFound
	}
	return domain.LatestQuote{UpdateID: u.ID, CurrencyPair: u.CurrencyPair, Price: *u.Price, FetchedAt: *u.FetchedAt}, nil
}
func (s *stubService) Ping(context.Context) error { return s.err }
func testLogger() *slog.Logger                    { return slog.New(slog.DiscardHandler) }

func post(body, contentType string, keys ...string) *http.Request {
	req := httptest.NewRequest("POST", updates, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for _, key := range keys {
		req.Header.Add("Idempotency-Key", key)
	}
	return req
}

func serve(t *testing.T, h http.Handler, req *http.Request, status int) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	require.Equalf(t, status, rec.Code, "%s %s: %s", req.Method, req.URL, rec.Body)
	require.NotEmpty(t, rec.Header().Get("X-Request-ID"))
	return rec
}

func TestQuoteResponses(t *testing.T) {
	id := uuid.New()
	now := time.Date(2026, 12, 12, 0, 0, 0, 123456789, time.UTC)
	svc := &stubService{update: domain.QuoteUpdate{ID: id, CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"}, Status: domain.StatusPending, CreatedAt: now}}
	h := NewRouter(svc, nil, testLogger())
	path := updates + "/" + id.String()
	rec := serve(t, h, post(validBody, "Application/JSON; charset=utf-8", "req-key-1"), 202)
	require.Equal(t, path, rec.Header().Get("Location"))
	require.Equal(t, "EUR/MXN", svc.pair)
	require.Equal(t, "req-key-1", svc.key)
	check := func(rec *httptest.ResponseRecorder, want map[string]string) {
		t.Helper()
		var got map[string]string
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, want, got)
	}
	want := map[string]string{"id": id.String(), "currency_pair": "EUR/MXN", "created_at": "2026-12-12T00:00:00.123456789Z", "status": "pending"}
	check(rec, want)
	svc.update.Status = domain.StatusFailed
	want["status"], want["error"] = "failed", "quote update failed"
	check(serve(t, h, httptest.NewRequest("GET", path, nil), 200), want)
	price := decimal.RequireFromString("21.452300")
	fetched := now.Add(time.Second)
	svc.update.Status, svc.update.Price, svc.update.FetchedAt = domain.StatusCompleted, &price, &fetched
	delete(want, "error")
	want["status"], want["price"], want["updated_at"] = "completed", "21.452300", "2026-12-12T00:00:01.123456789Z"
	check(serve(t, h, httptest.NewRequest("GET", path, nil), 200), want)
	svc.update.Price = new(decimal.RequireFromString("0.0000544170"))
	check(serve(t, h, httptest.NewRequest("GET", latest+"?pair=EUR/MXN", nil), 200), map[string]string{
		"id": id.String(), "currency_pair": "EUR/MXN", "price": "0.0000544170", "updated_at": want["updated_at"],
	})
}

func TestRequestErrors(t *testing.T) {
	svc := &stubService{}
	h := NewRouter(svc, svc, testLogger())
	check := func(req *http.Request, status int, code string) {
		t.Helper()
		rec := serve(t, h, req, status)
		var got errorEnvelope
		require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, code, got.Error.Code)
		require.NotContains(t, rec.Body.String(), "secret db error")
	}
	for _, body := range []string{
		`{invalid`, validBody + " {}", `{"currency_pair":"EUR/MXN","extra":1}`,
		`{"currency_pair":"EUR/MXN","currency_pair":"USD/EUR"}`, `{"CURRENCY_PAIR":"EUR/MXN"}`,
		`{"currency_pair":"EUR/MXN","CURRENCY_PAIR":"USD/EUR"}`,
	} {
		check(post(body, "application/json"), 400, "INVALID_JSON")
	}
	padding := strings.Repeat(" ", maxRequestBodyBytes-len(validBody)+1)
	for _, body := range []string{padding + validBody, validBody + padding} {
		check(post(body, "application/json"), 413, "PAYLOAD_TOO_LARGE")
	}
	for _, typ := range []string{"", "text/plain", "application/json; charset"} {
		check(post(validBody, typ), 415, "UNSUPPORTED_MEDIA_TYPE")
	}
	for _, second := range []string{"same", "different"} {
		check(post(validBody, "application/json", "same", second), 400, "INVALID_IDEMPOTENCY_KEY")
	}
	require.Empty(t, svc.pair)
	for _, pair := range []string{"EUR%2FMXN", "USD%2FEUR"} {
		check(httptest.NewRequest("GET", latest+"?pair=EUR%2FMXN&pair="+pair, nil), 400, "INVALID_CURRENCY_PAIR")
	}
	id := uuid.NewString()
	for _, raw := range []string{"not-a-uuid", strings.Repeat("z", 36), "x" + id + "y", strings.ReplaceAll(id, "-", ""), "urn:uuid:" + id} {
		check(httptest.NewRequest("GET", updates+"/"+raw, nil), 400, "INVALID_UPDATE_ID")
	}
	check(httptest.NewRequest("GET", updates+"/"+id, nil), 404, "NOT_FOUND")
	check(httptest.NewRequest("GET", latest, nil), 400, "MISSING_CURRENCY_PAIR")
	check(httptest.NewRequest("GET", latest+"?pair=USD/MXN", nil), 404, "NOT_FOUND")
	check(httptest.NewRequest("GET", "/missing", nil), 404, "NOT_FOUND")
	check(httptest.NewRequest("PUT", latest, nil), 405, "METHOD_NOT_ALLOWED")
	for _, tc := range []struct {
		err    error
		status int
		code   string
	}{
		{domain.ErrInvalidCurrencyPair, 400, "INVALID_CURRENCY_PAIR"},
		{domain.ErrUnsupportedCurrency, 400, "UNSUPPORTED_CURRENCY"},
		{domain.ErrInvalidIdempotencyKey, 400, "INVALID_IDEMPOTENCY_KEY"},
		{domain.ErrIdempotencyConflict, 409, "IDEMPOTENCY_CONFLICT"},
		{context.DeadlineExceeded, 503, "SERVICE_UNAVAILABLE"},
		{errors.New("secret db error"), 500, "INTERNAL_ERROR"},
	} {
		svc.err = tc.err
		check(post(validBody, "application/json"), tc.status, tc.code)
	}
	check(httptest.NewRequest("GET", "/readyz", nil), 503, "SERVICE_UNAVAILABLE")
	svc.err = context.Canceled
	require.Empty(t, serve(t, h, post(validBody, "application/json"), 200).Body.String())
}

func TestHealthAndDocsEndpoints(t *testing.T) {
	h := NewRouter(nil, &stubService{}, testLogger())
	for path, content := range map[string]string{"/healthz": "ok", "/readyz": "ready", "/openapi.yaml": "openapi: 3.2.1", "/docs": "SwaggerUIBundle"} {
		require.Contains(t, serve(t, h, httptest.NewRequest("GET", path, nil), 200).Body.String(), content)
	}
}

func TestRequestLoggingOmitsQueryAndReturnsRequestID(t *testing.T) {
	var logs bytes.Buffer
	h := NewRouter(&stubService{}, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	rec := serve(t, h, httptest.NewRequest("GET", latest+"?pair=PRIVATE-QUERY", nil), 404)
	require.Contains(t, logs.String(), "request_id="+rec.Header().Get("X-Request-ID"))
	require.NotContains(t, logs.String(), "PRIVATE-QUERY")
	require.NotContains(t, logs.String(), "query=")
}
