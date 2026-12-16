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

	"exchange-rate-service/internal/domain"
)

type stubQuoteService struct {
	requestUpdateFn func(ctx context.Context, rawPair, rawKey string) (domain.QuoteUpdate, error)
	getByIDFn       func(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	getLatestFn     func(ctx context.Context, rawPair string) (domain.LatestQuote, error)
}

func (s *stubQuoteService) RequestUpdate(ctx context.Context, rawPair, rawKey string) (domain.QuoteUpdate, error) {
	return s.requestUpdateFn(ctx, rawPair, rawKey)
}

func (s *stubQuoteService) GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
	return s.getByIDFn(ctx, id)
}

func (s *stubQuoteService) GetLatestQuote(ctx context.Context, rawPair string) (domain.LatestQuote, error) {
	return s.getLatestFn(ctx, rawPair)
}

type stubReadiness struct {
	err error
}

func (s stubReadiness) Ping(_ context.Context) error { return s.err }

func testLogger() *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

func TestCreateQuoteUpdate(t *testing.T) {
	now := time.Date(2026, 12, 12, 0, 0, 0, 123456789, time.UTC)
	updateID := uuid.New()

	var gotPair, gotKey string
	svc := &stubQuoteService{
		requestUpdateFn: func(_ context.Context, rawPair, rawKey string) (domain.QuoteUpdate, error) {
			gotPair = rawPair
			gotKey = rawKey
			return domain.QuoteUpdate{
				ID:           updateID,
				CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"},
				Status:       domain.StatusPending,
				CreatedAt:    now,
			}, nil
		},
	}

	router := NewRouter(svc, stubReadiness{}, testLogger())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", bytes.NewBufferString(`{"currency_pair":"EUR/MXN"}`))
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	req.Header.Set("Idempotency-Key", "req-key-1")
	rec := httptest.NewRecorder()

	router.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status = %d, want %d (body: %s)", rec.Code, http.StatusAccepted, rec.Body.String())
	}
	if got, want := rec.Header().Get("Location"), "/api/v1/quotes/updates/"+updateID.String(); got != want {
		t.Errorf("Location = %q, want %q", got, want)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Error("X-Request-ID header is empty")
	}
	if gotPair != "EUR/MXN" || gotKey != "req-key-1" {
		t.Errorf("service received pair=%q key=%q, want EUR/MXN & req-key-1", gotPair, gotKey)
	}

	var resp map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if resp["id"] != updateID.String() || resp["status"] != "pending" {
		t.Errorf("unexpected response: %+v", resp)
	}
	if got := resp["created_at"]; got != "2026-12-12T00:00:00.123456789Z" {
		t.Errorf("created_at = %q, want RFC3339Nano timestamp", got)
	}
	for _, key := range []string{"price", "updated_at", "error"} {
		if _, present := resp[key]; present {
			t.Errorf("pending response should omit %s", key)
		}
	}
}

func TestRepeatedIdempotencyKeyRejected(t *testing.T) {
	for _, values := range [][]string{{"same", "same"}, {"first", "second"}} {
		t.Run(strings.Join(values, "/"), func(t *testing.T) {
			svc := &stubQuoteService{requestUpdateFn: func(context.Context, string, string) (domain.QuoteUpdate, error) {
				t.Fatal("service called for repeated Idempotency-Key")
				return domain.QuoteUpdate{}, nil
			}}
			req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", strings.NewReader(`{"currency_pair":"EUR/MXN"}`))
			req.Header.Set("Content-Type", "application/json")
			for _, value := range values {
				req.Header.Add("Idempotency-Key", value)
			}
			rec := httptest.NewRecorder()
			NewRouter(svc, stubReadiness{}, testLogger()).ServeHTTP(rec, req)
			var got errorEnvelope
			if rec.Code != http.StatusBadRequest || json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Error.Code != "INVALID_IDEMPOTENCY_KEY" {
				t.Fatalf("expected 400 INVALID_IDEMPOTENCY_KEY, got %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRepeatedPairQueryRejected(t *testing.T) {
	for _, query := range []string{"pair=EUR%2FMXN&pair=EUR%2FMXN", "pair=EUR%2FMXN&pair=USD%2FEUR"} {
		t.Run(query, func(t *testing.T) {
			svc := &stubQuoteService{getLatestFn: func(context.Context, string) (domain.LatestQuote, error) {
				t.Fatal("service called for repeated pair query")
				return domain.LatestQuote{}, nil
			}}
			req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/latest?"+query, nil)
			rec := httptest.NewRecorder()
			NewRouter(svc, stubReadiness{}, testLogger()).ServeHTTP(rec, req)
			var got errorEnvelope
			if rec.Code != http.StatusBadRequest || json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Error.Code != "INVALID_CURRENCY_PAIR" {
				t.Fatalf("expected 400 INVALID_CURRENCY_PAIR, got %d %s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestRequestLoggingOmitsQueryAndReturnsRequestID(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	svc := &stubQuoteService{getLatestFn: func(context.Context, string) (domain.LatestQuote, error) {
		return domain.LatestQuote{}, domain.ErrNotFound
	}}
	req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/latest?pair=PRIVATE-QUERY", nil)
	rec := httptest.NewRecorder()
	NewRouter(svc, stubReadiness{}, logger).ServeHTTP(rec, req)

	requestID := rec.Header().Get("X-Request-ID")
	if requestID == "" {
		t.Fatal("X-Request-ID header is empty")
	}
	if !strings.Contains(logs.String(), "request_id="+requestID) {
		t.Errorf("log does not contain response request ID: %s", logs.String())
	}
	if strings.Contains(logs.String(), "PRIVATE-QUERY") || strings.Contains(logs.String(), "query=") {
		t.Errorf("log contains query data: %s", logs.String())
	}
}

func TestCreateQuoteUpdateErrors(t *testing.T) {
	tests := []struct {
		name       string
		body       string
		svcErr     error
		wantStatus int
		wantCode   string
	}{
		{
			name:       "invalid json",
			body:       `{invalid`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "multiple objects",
			body:       `{"currency_pair":"EUR/MXN"} {}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "unknown field",
			body:       `{"currency_pair":"EUR/MXN","extra":1}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "duplicate field",
			body:       `{"currency_pair":"EUR/MXN","currency_pair":"USD/EUR"}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "incorrectly cased field",
			body:       `{"CURRENCY_PAIR":"EUR/MXN"}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "conflicting field casing",
			body:       `{"currency_pair":"EUR/MXN","CURRENCY_PAIR":"USD/EUR"}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_JSON",
		},
		{
			name:       "invalid currency pair",
			body:       `{"currency_pair":"EURMXN"}`,
			svcErr:     domain.ErrInvalidCurrencyPair,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_CURRENCY_PAIR",
		},
		{
			name:       "unsupported currency",
			body:       `{"currency_pair":"GBP/MXN"}`,
			svcErr:     domain.ErrUnsupportedCurrency,
			wantStatus: http.StatusBadRequest,
			wantCode:   "UNSUPPORTED_CURRENCY",
		},
		{
			name:       "invalid idempotency key",
			body:       `{"currency_pair":"EUR/MXN"}`,
			svcErr:     domain.ErrInvalidIdempotencyKey,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_IDEMPOTENCY_KEY",
		},
		{
			name:       "idempotency conflict",
			body:       `{"currency_pair":"USD/MXN"}`,
			svcErr:     domain.ErrIdempotencyConflict,
			wantStatus: http.StatusConflict,
			wantCode:   "IDEMPOTENCY_CONFLICT",
		},
		{
			name:       "request deadline exceeded",
			body:       `{"currency_pair":"USD/MXN"}`,
			svcErr:     context.DeadlineExceeded,
			wantStatus: http.StatusServiceUnavailable,
			wantCode:   "SERVICE_UNAVAILABLE",
		},
		{
			name:       "unhandled internal error",
			body:       `{"currency_pair":"USD/MXN"}`,
			svcErr:     errors.New("secret db error"),
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := &stubQuoteService{
				requestUpdateFn: func(_ context.Context, _, _ string) (domain.QuoteUpdate, error) {
					return domain.QuoteUpdate{}, tc.svcErr
				},
			}
			router := NewRouter(svc, stubReadiness{}, testLogger())
			req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()

			router.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", rec.Code, tc.wantStatus)
			}
			var errResp errorEnvelope
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("decode error response: %v", err)
			}
			if errResp.Error.Code != tc.wantCode {
				t.Errorf("error.code = %q, want %q", errResp.Error.Code, tc.wantCode)
			}
			if strings.Contains(rec.Body.String(), "secret db error") {
				t.Error("internal error leaked into the response body")
			}
		})
	}

	t.Run("canceled context writes no body", func(t *testing.T) {
		svc := &stubQuoteService{
			requestUpdateFn: func(context.Context, string, string) (domain.QuoteUpdate, error) {
				return domain.QuoteUpdate{}, context.Canceled
			},
		}
		router := NewRouter(svc, stubReadiness{}, testLogger())
		req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", bytes.NewBufferString(`{"currency_pair":"EUR/MXN"}`))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()

		router.ServeHTTP(rec, req)

		if rec.Body.Len() != 0 {
			t.Fatalf("expected empty body on canceled context, got %q", rec.Body.String())
		}
	})
}

func TestCreateQuoteUpdateBodyLimit(t *testing.T) {
	svc := &stubQuoteService{requestUpdateFn: func(context.Context, string, string) (domain.QuoteUpdate, error) {
		t.Fatal("service called for oversized request")
		return domain.QuoteUpdate{}, nil
	}}
	router := NewRouter(svc, stubReadiness{}, testLogger())
	const valid = `{"currency_pair":"EUR/MXN"}`
	padding := strings.Repeat(" ", maxRequestBodyBytes-len(valid)+1)
	for _, body := range []string{padding + valid, valid + padding} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		var got errorEnvelope
		if rec.Code != http.StatusRequestEntityTooLarge || json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Error.Code != "PAYLOAD_TOO_LARGE" {
			t.Fatalf("expected 413 PAYLOAD_TOO_LARGE, got %d %s", rec.Code, rec.Body.String())
		}
	}
}

func TestGetQuoteByID(t *testing.T) {
	now := time.Date(2026, 12, 12, 0, 0, 1, 123456789, time.UTC)
	price := decimal.RequireFromString("21.452300")
	updateID := uuid.New()

	svc := &stubQuoteService{
		getByIDFn: func(_ context.Context, id uuid.UUID) (domain.QuoteUpdate, error) {
			if id == updateID {
				return domain.QuoteUpdate{
					ID:           updateID,
					CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"},
					Status:       domain.StatusCompleted,
					Price:        &price,
					FetchedAt:    &now,
					CreatedAt:    now.Add(-time.Second),
				}, nil
			}
			return domain.QuoteUpdate{}, domain.ErrNotFound
		},
	}
	router := NewRouter(svc, stubReadiness{}, testLogger())

	t.Run("completed quote", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/updates/"+updateID.String(), nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var resp quoteUpdateResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Price != "21.452300" {
			t.Errorf("price = %v, want 21.452300", resp.Price)
		}
		if resp.FetchedAt != "2026-12-12T00:00:01.123456789Z" {
			t.Errorf("updated_at = %v, want RFC3339Nano timestamp", resp.FetchedAt)
		}
	})

	for _, rawID := range []string{
		"not-a-uuid",
		strings.Repeat("z", 36),
		"x" + updateID.String() + "y",
		strings.ReplaceAll(updateID.String(), "-", ""),
		"urn:uuid:" + updateID.String(),
	} {
		t.Run("invalid uuid "+rawID, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/updates/"+rawID, nil)
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Errorf("status = %d, want 400", rec.Code)
			}
		})
	}

	t.Run("not found", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/updates/"+uuid.New().String(), nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("status = %d, want 404", rec.Code)
		}
	})
}

func TestFailedQuoteResponseUsesGenericError(t *testing.T) {
	resp := toQuoteUpdateResponse(domain.QuoteUpdate{
		ID:           uuid.New(),
		CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"},
		Status:       domain.StatusFailed,
		CreatedAt:    time.Date(2026, 12, 12, 0, 0, 0, 0, time.UTC),
	})
	if resp.Error != "quote update failed" {
		t.Fatalf("error = %v, want generic failure message", resp.Error)
	}
}

func TestCreateQuoteUpdateRequiresJSONContentType(t *testing.T) {
	svc := &stubQuoteService{requestUpdateFn: func(context.Context, string, string) (domain.QuoteUpdate, error) {
		t.Fatal("service called for unsupported content type")
		return domain.QuoteUpdate{}, nil
	}}
	router := NewRouter(svc, stubReadiness{}, testLogger())
	for _, tc := range []struct{ name, contentType string }{
		{name: "missing"},
		{name: "wrong", contentType: "text/plain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/api/v1/quotes/updates", strings.NewReader(`{"currency_pair":"EUR/MXN"}`))
			if tc.contentType != "" {
				req.Header.Set("Content-Type", tc.contentType)
			}
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			var got errorEnvelope
			if rec.Code != http.StatusUnsupportedMediaType || json.Unmarshal(rec.Body.Bytes(), &got) != nil || got.Error.Code != "UNSUPPORTED_MEDIA_TYPE" {
				t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
			}
		})
	}
}

func TestGetLatestQuote(t *testing.T) {
	now := time.Date(2026, 12, 12, 0, 0, 1, 123456789, time.UTC)
	updateID := uuid.New()

	svc := &stubQuoteService{
		getLatestFn: func(_ context.Context, rawPair string) (domain.LatestQuote, error) {
			if rawPair == "EUR/MXN" {
				return domain.LatestQuote{
					UpdateID:     updateID,
					CurrencyPair: domain.CurrencyPair{Base: "EUR", Quote: "MXN"},
					Price:        decimal.RequireFromString("0.0000544170"),
					FetchedAt:    now,
				}, nil
			}
			return domain.LatestQuote{}, domain.ErrNotFound
		},
	}
	router := NewRouter(svc, stubReadiness{}, testLogger())

	t.Run("success", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/latest?pair=EUR/MXN", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", rec.Code)
		}
		var resp latestQuoteResponse
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode response: %v", err)
		}
		if resp.Price != "0.0000544170" || resp.ID != updateID.String() || resp.FetchedAt != "2026-12-12T00:00:01.123456789Z" {
			t.Errorf("unexpected response: %+v", resp)
		}
	})

	t.Run("missing pair query param", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/latest", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("status = %d, want 400", rec.Code)
		}
	})

	t.Run("not found", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/v1/quotes/latest?pair=USD/MXN", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusNotFound {
			t.Errorf("status = %d, want 404", rec.Code)
		}
	})
}

func TestHealthAndDocsEndpoints(t *testing.T) {
	router := NewRouter(&stubQuoteService{}, stubReadiness{err: errors.New("db down")}, testLogger())

	t.Run("healthz ok", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("status = %d, want 200", rec.Code)
		}
	})

	t.Run("readyz unavailable when db ping fails", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503", rec.Code)
		}
	})

	t.Run("openapi yaml served", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/openapi.yaml", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "openapi: 3.0.3") {
			t.Errorf("unexpected openapi response: status=%d", rec.Code)
		}
	})

	t.Run("swagger ui served", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/docs", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "SwaggerUIBundle") {
			t.Errorf("unexpected docs response: status=%d", rec.Code)
		}
	})

	t.Run("unknown path returns JSON 404", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/missing", nil))
		if rec.Code != http.StatusNotFound || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("status=%d content-type=%q", rec.Code, rec.Header().Get("Content-Type"))
		}
	})

	t.Run("wrong method returns JSON 405", func(t *testing.T) {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodPut, "/api/v1/quotes/latest", nil))
		if rec.Code != http.StatusMethodNotAllowed || !strings.Contains(rec.Header().Get("Content-Type"), "application/json") {
			t.Fatalf("status=%d content-type=%q", rec.Code, rec.Header().Get("Content-Type"))
		}
	})
}
