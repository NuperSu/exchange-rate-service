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
	"github.com/stretchr/testify/require"

	"exchange-rate-service/internal/domain"
)

const (
	updates   = "/api/v1/quotes/updates"
	latest    = "/api/v1/quotes/latest"
	validBody = `{"currency_pair":"EUR/MXN"}`
)

var testCurrencies = []string{"EUR", "MXN", "USD"}

type stubStore struct {
	update  domain.QuoteUpdate
	pair    domain.CurrencyPair
	key     string
	created bool
	err     error
}

func (s *stubStore) EnqueueUpdate(_ context.Context, pair domain.CurrencyPair, key string) (uuid.UUID, bool, error) {
	s.pair, s.key = pair, key
	return s.update.ID, s.created, s.err
}
func (s *stubStore) GetUpdateByID(_ context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	if id != s.update.ID {
		return domain.QuoteUpdate{}, domain.ErrNotFound
	}
	return s.update, nil
}
func (s *stubStore) GetLatestByPair(_ context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error) {
	u := s.update
	if pair != u.CurrencyPair {
		return domain.LatestQuote{}, domain.ErrNotFound
	}
	return domain.LatestQuote{UpdateID: u.ID, CurrencyPair: u.CurrencyPair, Price: *u.Price, FetchedAt: *u.FetchedAt}, nil
}
func (s *stubStore) Ping(context.Context) error { return s.err }
func testLogger() *slog.Logger                  { return slog.New(slog.DiscardHandler) }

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
	store := &stubStore{update: domain.QuoteUpdate{ID: id, CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"}, Status: domain.StatusPending, CreatedAt: now}}
	h := NewRouter(store, testCurrencies, nil, nil, testLogger())
	path := updates + "/" + id.String()
	rec := serve(t, h, post(validBody, "Application/JSON; charset=utf-8", "req-key-1"), 202)
	require.Equal(t, path, rec.Header().Get("Location"))
	require.Equal(t, store.update.CurrencyPair, store.pair)
	require.Equal(t, "req-key-1", store.key)
	check := func(rec *httptest.ResponseRecorder, want map[string]string) {
		t.Helper()
		require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
		var got map[string]string
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
		require.Equal(t, want, got)
	}
	check(rec, map[string]string{"id": id.String()})
	want := map[string]string{"id": id.String(), "currency_pair": "EUR/MXN", "created_at": "2026-12-12T00:00:00.123456789Z", "status": "pending"}
	check(serve(t, h, httptest.NewRequest("GET", path, nil), 200), want)
	store.update.Status = domain.StatusFailed
	want["status"], want["error"] = "failed", "quote update failed"
	check(serve(t, h, httptest.NewRequest("GET", path, nil), 200), want)
	fetched := now.Add(time.Second)
	store.update.Status, store.update.Price, store.update.FetchedAt = domain.StatusCompleted, new("21.452300"), &fetched
	delete(want, "error")
	want["status"], want["price"], want["updated_at"] = "completed", "21.452300", "2026-12-12T00:00:01.123456789Z"
	check(serve(t, h, httptest.NewRequest("GET", path, nil), 200), want)
	store.update.Price = new("0.0000544170")
	check(serve(t, h, httptest.NewRequest("GET", latest+"?pair=eur%2fmxn", nil), 200), map[string]string{
		"id": id.String(), "currency_pair": "EUR/MXN", "price": "0.0000544170", "updated_at": want["updated_at"],
	})
}

func TestEnqueueNotification(t *testing.T) {
	store := &stubStore{update: domain.QuoteUpdate{ID: uuid.New()}, created: true}
	var notifications int
	h := NewRouter(store, testCurrencies, func() { notifications++ }, nil, testLogger())
	key := strings.Repeat("é", 64)
	serve(t, h, post(`{"currency_pair":" eur / mxn "}`, "application/json", " "+key+" "), http.StatusAccepted)
	require.Equal(t, domain.CurrencyPair{Base: "EUR", Quote: "MXN"}, store.pair)
	require.Equal(t, key, store.key)
	require.Equal(t, 1, notifications)

	store.created = false
	serve(t, h, post(validBody, "application/json", key), http.StatusAccepted)
	store.created, store.err = true, errors.New("enqueue failed")
	serve(t, h, post(validBody, "application/json", key), http.StatusInternalServerError)
	require.Equal(t, 1, notifications)
}

func TestRequestErrors(t *testing.T) {
	store := &stubStore{}
	h := NewRouter(store, testCurrencies, nil, store, testLogger())
	check := func(req *http.Request, status int, code string) {
		t.Helper()
		rec := serve(t, h, req, status)
		var got errorEnvelope
		require.Equal(t, "no-store", rec.Header().Get("Cache-Control"))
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
	for _, key := range []string{strings.Repeat("a", 129), "bad\nkey", "\xff", strings.Repeat("é", 65)} {
		check(post(validBody, "application/json", key), 400, "INVALID_IDEMPOTENCY_KEY")
	}
	check(post(`{"currency_pair":"bad"}`, "application/json"), 400, "INVALID_CURRENCY_PAIR")
	check(post(`{"currency_pair":"GBP/MXN"}`, "application/json"), 400, "UNSUPPORTED_CURRENCY")
	require.Zero(t, store.pair)
	for _, pair := range []string{"EUR%2FMXN", "USD%2FEUR", "bad%zz"} {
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
		{domain.ErrIdempotencyConflict, 409, "IDEMPOTENCY_CONFLICT"},
		{context.DeadlineExceeded, 503, "SERVICE_UNAVAILABLE"},
		{errors.New("secret db error"), 500, "INTERNAL_ERROR"},
	} {
		store.err = tc.err
		check(post(validBody, "application/json"), tc.status, tc.code)
	}
	check(httptest.NewRequest("GET", "/readyz", nil), 503, "SERVICE_UNAVAILABLE")
	store.err = context.Canceled
	require.Empty(t, serve(t, h, post(validBody, "application/json"), 200).Body.String())
}

func TestHealthAndDocsEndpoints(t *testing.T) {
	h := NewRouter(nil, nil, nil, &stubStore{}, testLogger())
	for path, content := range map[string]string{"/healthz": "ok", "/readyz": "ready", "/openapi.yaml": "openapi: 3.2.1", "/docs": "SwaggerUIBundle"} {
		require.Contains(t, serve(t, h, httptest.NewRequest("GET", path, nil), 200).Body.String(), content)
	}
}

func TestRequestLoggingOmitsQueryAndReturnsRequestID(t *testing.T) {
	var logs bytes.Buffer
	h := NewRouter(&stubStore{}, testCurrencies, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)))
	rec := serve(t, h, httptest.NewRequest("GET", latest+"?pair=EUR%2FMXN&probe=PRIVATE-QUERY", nil), 404)
	require.Contains(t, logs.String(), "request_id="+rec.Header().Get("X-Request-ID"))
	require.NotContains(t, logs.String(), "PRIVATE-QUERY")
	require.NotContains(t, logs.String(), "query=")
}
