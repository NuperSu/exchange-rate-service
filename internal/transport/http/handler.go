package httptransport

import (
	"context"
	"encoding/json/v2"
	"errors"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"exchange-rate-service/api"
	"exchange-rate-service/internal/domain"
)

const (
	maxRequestBodyBytes = 64 << 10 // 64 KiB
	idempotencyHeader   = "Idempotency-Key"
	readyCheckTimeout   = 3 * time.Second
)

type QuoteService interface {
	RequestUpdate(ctx context.Context, rawPair, rawIdempotencyKey string) (domain.QuoteUpdate, error)
	GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	GetLatestQuote(ctx context.Context, rawPair string) (domain.LatestQuote, error)
}

type ReadinessChecker interface {
	Ping(ctx context.Context) error
}

type handler struct {
	svc    QuoteService
	ready  ReadinessChecker
	logger *slog.Logger
}

type createQuoteUpdateRequest struct {
	CurrencyPair string `json:"currency_pair"`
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
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		h.writeError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json")
		return
	}
	var req createQuoteUpdateRequest
	if !h.decodeUpdateRequest(w, r, &req) {
		return
	}

	idempotencyKey := r.Header.Get(idempotencyHeader)
	update, err := h.svc.RequestUpdate(r.Context(), req.CurrencyPair, idempotencyKey)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}

	w.Header().Set("Location", "/api/v1/quotes/updates/"+update.ID.String())
	h.writeJSON(w, http.StatusAccepted, toQuoteUpdateResponse(update))
}

func (h *handler) getQuoteByID(w http.ResponseWriter, r *http.Request) {
	rawID := chi.URLParam(r, "id")
	var id uuid.UUID
	// The UUID parser also accepts forms without hyphens or with surrounding braces.
	if len(rawID) != 36 || id.UnmarshalText([]byte(rawID)) != nil {
		h.writeError(w, http.StatusBadRequest, "INVALID_UPDATE_ID", "id must be a valid UUID")
		return
	}

	update, err := h.svc.GetUpdateByID(r.Context(), id)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}

	h.writeJSON(w, http.StatusOK, toQuoteUpdateResponse(update))
}

func (h *handler) getLatestQuote(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	if len(query["pair"]) > 1 {
		h.writeError(w, http.StatusBadRequest, "INVALID_CURRENCY_PAIR", "query parameter 'pair' must be provided once")
		return
	}
	rawPair := strings.TrimSpace(query.Get("pair"))
	if rawPair == "" {
		h.writeError(w, http.StatusBadRequest, "MISSING_CURRENCY_PAIR", "query parameter 'pair' is required (e.g., ?pair=EUR/MXN)")
		return
	}

	latest, err := h.svc.GetLatestQuote(r.Context(), rawPair)
	if err != nil {
		h.handleDomainError(w, err)
		return
	}

	h.writeJSON(w, http.StatusOK, latestQuoteResponse{
		ID:           latest.UpdateID.String(),
		CurrencyPair: latest.CurrencyPair.String(),
		Price:        domain.FormatPrice(latest.Price),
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
			h.logger.Error("readiness check failed", slog.Any("error", err))
			h.writeError(w, http.StatusServiceUnavailable, "SERVICE_UNAVAILABLE", "database is not reachable")
			return
		}
	}
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (h *handler) openAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	_, _ = w.Write(api.OpenAPISpec)
}

func (h *handler) swaggerUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(api.SwaggerUI)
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
		h.logger.Error("unhandled server error", slog.Any("error", err))
		h.writeError(w, http.StatusInternalServerError, "INTERNAL_ERROR", "an unexpected error occurred")
	}
}

func (h *handler) writeError(w http.ResponseWriter, status int, code, message string) {
	h.writeJSON(w, status, errorEnvelope{
		Error: errorDetail{
			Code:    code,
			Message: message,
		},
	})
}

func (h *handler) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.MarshalWrite(w, payload); err != nil {
		h.logger.Error("failed to encode json response", slog.Any("error", err))
	}
}

func (h *handler) decodeUpdateRequest(w http.ResponseWriter, r *http.Request, dst *createQuoteUpdateRequest) bool {
	body := http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
	err := json.UnmarshalRead(body, dst, json.RejectUnknownMembers(true))
	if err == nil {
		return true
	}

	if _, ok := errors.AsType[*http.MaxBytesError](err); ok {
		h.writeError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds the 64 KiB limit")
	} else if timeout, ok := errors.AsType[net.Error](err); ok && timeout.Timeout() {
		h.handleDomainError(w, context.DeadlineExceeded)
	} else {
		h.writeError(w, http.StatusBadRequest, "INVALID_JSON", "request body must be a single JSON object containing only currency_pair")
	}
	return false
}

func toQuoteUpdateResponse(u domain.QuoteUpdate) quoteUpdateResponse {
	resp := quoteUpdateResponse{
		ID:           u.ID.String(),
		CurrencyPair: u.CurrencyPair.String(),
		Status:       string(u.Status),
		CreatedAt:    u.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
	if u.Price != nil {
		resp.Price = domain.FormatPrice(*u.Price)
	}
	if u.FetchedAt != nil {
		resp.FetchedAt = u.FetchedAt.UTC().Format(time.RFC3339Nano)
	}
	if u.Status == domain.StatusFailed {
		resp.Error = "quote update failed"
	}
	return resp
}
