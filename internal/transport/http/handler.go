package httptransport

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"exchange-rate-service/internal/domain"
)

const (
	maxRequestBodyBytes  = 64 << 10 // 64 KiB
	idempotencyHeader    = "Idempotency-Key"
	maxIdempotencyKeyLen = 128
	readyCheckTimeout    = 3 * time.Second
)

type QuoteStore interface {
	EnqueueUpdate(ctx context.Context, pair domain.CurrencyPair, key string) (uuid.UUID, bool, error)
	GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	GetLatestByPair(ctx context.Context, pair domain.CurrencyPair) (domain.LatestQuote, error)
}

type ReadinessChecker interface {
	Ping(ctx context.Context) error
}

type handler struct {
	store     QuoteStore
	supported []string
	notify    func()
	ready     ReadinessChecker
	logger    *slog.Logger
}

type quoteUpdateResponse struct {
	ID           string `json:"id"`
	CurrencyPair string `json:"currency_pair"`
	Status       string `json:"status"`
	Price        string `json:"price,omitempty"`
	FetchedAt    string `json:"updated_at,omitempty"`
	Error        string `json:"error,omitempty"`
	CreatedAt    string `json:"created_at"`
}

type latestQuoteResponse struct {
	ID           string `json:"id"`
	CurrencyPair string `json:"currency_pair"`
	Price        string `json:"price"`
	FetchedAt    string `json:"updated_at"`
}

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (h *handler) createQuoteUpdate(w http.ResponseWriter, r *http.Request) {
	if len(r.Header.Values(idempotencyHeader)) > 1 {
		h.writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key must be provided at most once")
		return
	}
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" {
		h.writeError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json")
		return
	}
	var req struct {
		CurrencyPair string `json:"currency_pair"`
	}
	body := http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	if err := json.UnmarshalRead(body, &req, json.RejectUnknownMembers(true)); err != nil {
		if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
			h.writeError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds the 64 KiB limit")
		} else if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
			h.handleDomainError(w, context.DeadlineExceeded)
		} else {
			h.writeError(w, http.StatusBadRequest, "INVALID_JSON", "request body must be a single JSON object containing only currency_pair")
		}
		return
	}
	pair, err := domain.ParseSupportedPair(req.CurrencyPair, h.supported)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}
	key, err := sanitizeIdempotencyKey(r.Header.Get(idempotencyHeader))
	if err != nil {
		h.handleDomainError(w, err)
		return
	}

	updateID, created, err := h.store.EnqueueUpdate(r.Context(), pair, key)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}
	if created && h.notify != nil {
		h.notify()
	}
	id := updateID.String()
	w.Header().Set("Location", updatesPath+"/"+id)
	h.writeJSON(w, http.StatusAccepted, map[string]string{"id": id})
}

func (h *handler) getQuoteByID(w http.ResponseWriter, r *http.Request) {
	rawID := chi.URLParam(r, "id")
	var id uuid.UUID
	// The UUID parser also accepts forms without hyphens or with surrounding braces.
	if len(rawID) != 36 || id.UnmarshalText([]byte(rawID)) != nil {
		h.writeError(w, http.StatusBadRequest, "INVALID_UPDATE_ID", "id must be a valid UUID")
		return
	}

	u, err := h.store.GetUpdateByID(r.Context(), id)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}
	resp := quoteUpdateResponse{
		ID:           u.ID.String(),
		CurrencyPair: u.CurrencyPair.String(),
		Status:       string(u.Status),
		CreatedAt:    u.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
	if u.Price != nil {
		resp.Price = *u.Price
	}
	if u.FetchedAt != nil {
		resp.FetchedAt = u.FetchedAt.UTC().Format(time.RFC3339Nano)
	}
	if u.Status == domain.StatusFailed {
		resp.Error = "quote update failed"
	}
	h.writeJSON(w, http.StatusOK, resp)
}

func (h *handler) getLatestQuote(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		h.writeError(w, http.StatusBadRequest, "INVALID_CURRENCY_PAIR", "query parameters must be valid URL-encoded values")
		return
	}
	if len(query["pair"]) > 1 {
		h.writeError(w, http.StatusBadRequest, "INVALID_CURRENCY_PAIR", "query parameter 'pair' must be provided once")
		return
	}
	rawPair := strings.TrimSpace(query.Get("pair"))
	if rawPair == "" {
		h.writeError(w, http.StatusBadRequest, "MISSING_CURRENCY_PAIR", "query parameter 'pair' is required (e.g., ?pair=EUR/MXN)")
		return
	}

	pair, err := domain.ParseSupportedPair(rawPair, h.supported)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}
	latest, err := h.store.GetLatestByPair(r.Context(), pair)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}

	h.writeJSON(w, http.StatusOK, latestQuoteResponse{
		ID:           latest.UpdateID.String(),
		CurrencyPair: latest.CurrencyPair.String(),
		Price:        latest.Price,
		FetchedAt:    latest.FetchedAt.UTC().Format(time.RFC3339Nano),
	})
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) readyz(w http.ResponseWriter, r *http.Request) {
	if h.ready != nil {
		ctx, cancel := context.WithTimeout(r.Context(), readyCheckTimeout)
		defer cancel()
		if err := h.ready.Ping(ctx); err != nil {
			h.logger.Error("readiness check failed", "error", err)
			h.writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "database is not reachable")
			return
		}
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *handler) handleDomainError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, context.Canceled):
		// The client disconnected or shutdown closed the connection.
		return
	case errors.Is(err, context.DeadlineExceeded):
		h.writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "request deadline exceeded")
	case errors.Is(err, domain.ErrInvalidCurrencyPair):
		h.writeError(w, http.StatusBadRequest, "INVALID_CURRENCY_PAIR", err.Error())
	case errors.Is(err, domain.ErrUnsupportedCurrency):
		h.writeError(w, http.StatusBadRequest, "UNSUPPORTED_CURRENCY", err.Error())
	case errors.Is(err, domain.ErrInvalidIdempotencyKey):
		h.writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", err.Error())
	case errors.Is(err, domain.ErrIdempotencyConflict):
		h.writeError(w, http.StatusConflict, "IDEMPOTENCY_CONFLICT", err.Error())
	case errors.Is(err, domain.ErrNotFound):
		h.writeError(w, http.StatusNotFound, "NOT_FOUND", "requested quote was not found")
	default:
		h.logger.Error("unhandled server error", "error", err)
		h.writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "an unexpected error occurred")
	}
}

func (h *handler) writeError(w http.ResponseWriter, status int, code, message string) {
	h.writeJSON(w, status, errorEnvelope{Error: errorDetail{Code: code, Message: message}})
}

func (h *handler) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.MarshalWrite(w, payload); err != nil {
		h.logger.Error("failed to encode json response", "error", err)
	}
}

func sanitizeIdempotencyKey(raw string) (string, error) {
	key := strings.TrimSpace(raw)
	switch {
	case !utf8.ValidString(raw):
		return "", fmt.Errorf("%w: value must be valid UTF-8", domain.ErrInvalidIdempotencyKey)
	case len(key) > maxIdempotencyKeyLen:
		return "", fmt.Errorf("%w: length exceeds %d bytes", domain.ErrInvalidIdempotencyKey, maxIdempotencyKeyLen)
	case strings.ContainsFunc(key, unicode.IsControl):
		return "", fmt.Errorf("%w: control characters are not allowed", domain.ErrInvalidIdempotencyKey)
	}
	return key, nil
}
