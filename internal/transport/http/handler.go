package httptransport

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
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

var errRequestBodyTooLarge = errors.New("request body exceeds the 64 KiB limit")

// QuoteService defines the application operations used by HTTP handlers.
type QuoteService interface {
	RequestUpdate(ctx context.Context, rawPair, rawIdempotencyKey string) (domain.QuoteUpdate, error)
	GetUpdateByID(ctx context.Context, id uuid.UUID) (domain.QuoteUpdate, error)
	GetLatestQuote(ctx context.Context, rawPair string) (domain.LatestQuote, error)
}

// ReadinessChecker verifies backing infrastructure connectivity.
type ReadinessChecker interface {
	Ping(ctx context.Context) error
}

// Handler serves JSON HTTP endpoints for quote updates, queries, health probes, and OpenAPI docs.
type Handler struct {
	svc    QuoteService
	ready  ReadinessChecker
	logger *slog.Logger
}

// NewHandler constructs a new HTTP Handler.
func NewHandler(svc QuoteService, ready ReadinessChecker, logger *slog.Logger) *Handler {
	if logger == nil {
		logger = slog.Default()
	}
	return &Handler{
		svc:    svc,
		ready:  ready,
		logger: logger,
	}
}

type createQuoteUpdateRequest struct {
	CurrencyPair string `json:"currency_pair"`
}

type quoteUpdateResponse struct {
	ID           string  `json:"id"`
	CurrencyPair string  `json:"currency_pair"`
	Status       string  `json:"status"`
	Price        *string `json:"price,omitempty"`
	UpdatedAt    *string `json:"updated_at,omitempty"`
	Error        *string `json:"error,omitempty"`
	CreatedAt    string  `json:"created_at"`
}

type latestQuoteResponse struct {
	ID           string `json:"id"`
	CurrencyPair string `json:"currency_pair"`
	Price        string `json:"price"`
	UpdatedAt    string `json:"updated_at"`
}

type errorEnvelope struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// CreateQuoteUpdate handles POST /api/v1/quotes/updates.
func (h *Handler) CreateQuoteUpdate(w http.ResponseWriter, r *http.Request) {
	mediaType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || !strings.EqualFold(mediaType, "application/json") {
		h.writeError(w, http.StatusUnsupportedMediaType, "UNSUPPORTED_MEDIA_TYPE", "Content-Type must be application/json")
		return
	}
	var req createQuoteUpdateRequest
	if err := decodeJSONBody(w, r, &req); err != nil {
		if errors.Is(err, errRequestBodyTooLarge) {
			h.writeError(w, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "request body exceeds the 64 KiB limit")
			return
		}
		h.writeError(w, http.StatusBadRequest, "INVALID_JSON", err.Error())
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

// GetQuoteByID handles GET /api/v1/quotes/updates/{id}.
func (h *Handler) GetQuoteByID(w http.ResponseWriter, r *http.Request) {
	rawID := strings.TrimSpace(chi.URLParam(r, "id"))
	id, err := uuid.Parse(rawID)
	if err != nil {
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

// GetLatestQuote handles GET /api/v1/quotes/latest?pair=EUR/MXN.
func (h *Handler) GetLatestQuote(w http.ResponseWriter, r *http.Request) {
	rawPair := strings.TrimSpace(r.URL.Query().Get("pair"))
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
		UpdatedAt:    latest.UpdatedAt.UTC().Format(time.RFC3339Nano),
	})
}

// Healthz handles GET /healthz.
func (h *Handler) Healthz(w http.ResponseWriter, _ *http.Request) {
	h.writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// Readyz handles GET /readyz.
func (h *Handler) Readyz(w http.ResponseWriter, r *http.Request) {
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

// OpenAPISpec handles GET /openapi.yaml.
func (h *Handler) OpenAPISpec(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(api.OpenAPISpec)
}

const swaggerUIHTML = `<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Exchange Rate Service — API Docs</title>
  <link rel="stylesheet" href="https://unpkg.com/swagger-ui-dist@5.18.2/swagger-ui.css" />
</head>
<body>
  <div id="swagger-ui"></div>
  <script src="https://unpkg.com/swagger-ui-dist@5.18.2/swagger-ui-bundle.js"></script>
  <script>
    window.onload = function () {
      SwaggerUIBundle({
        url: "openapi.yaml",
        dom_id: "#swagger-ui"
      });
    };
  </script>
</body>
</html>
`

// SwaggerUI handles GET /docs.
func (h *Handler) SwaggerUI(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(swaggerUIHTML))
}

func (h *Handler) handleDomainError(w http.ResponseWriter, err error) {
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

func (h *Handler) writeError(w http.ResponseWriter, status int, code, message string) {
	h.writeJSON(w, status, errorEnvelope{
		Error: errorDetail{
			Code:    code,
			Message: message,
		},
	})
}

func (h *Handler) writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		h.logger.Error("failed to encode json response", slog.Any("error", err))
	}
}

func decodeJSONBody(w http.ResponseWriter, r *http.Request, dst any) error {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxRequestBodyBytes))
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		if isMaxBytesError(err) {
			return errRequestBodyTooLarge
		}
		return errors.New("request body must be valid JSON")
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		if isMaxBytesError(err) {
			return errRequestBodyTooLarge
		}
		return errors.New("request body must contain a single JSON object")
	}
	return nil
}

func isMaxBytesError(err error) bool {
	var maxBytesErr *http.MaxBytesError
	return errors.As(err, &maxBytesErr)
}

func toQuoteUpdateResponse(u domain.QuoteUpdate) quoteUpdateResponse {
	resp := quoteUpdateResponse{
		ID:           u.ID.String(),
		CurrencyPair: u.CurrencyPair.String(),
		Status:       string(u.Status),
		CreatedAt:    u.CreatedAt.UTC().Format(time.RFC3339Nano),
	}
	if u.Price != nil {
		p := domain.FormatPrice(*u.Price)
		resp.Price = &p
	}
	if u.UpdatedAt != nil {
		ts := u.UpdatedAt.UTC().Format(time.RFC3339Nano)
		resp.UpdatedAt = &ts
	}
	if u.Status == domain.StatusFailed {
		message := "quote update failed"
		resp.Error = &message
	}
	return resp
}
