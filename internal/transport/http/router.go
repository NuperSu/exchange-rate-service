package httptransport

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"exchange-rate-service/api"
)

func NewRouter(svc QuoteService, ready ReadinessChecker, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	h := &handler{svc: svc, ready: ready, logger: logger}

	r := chi.NewRouter()
	r.Use(middleware.RequestID, h.logRequest, middleware.Recoverer)

	r.Get("/healthz", h.healthz)
	r.Get("/readyz", h.readyz)
	r.Get("/openapi.yaml", static("application/yaml", api.OpenAPISpec))
	r.Get("/docs", static("text/html", api.SwaggerUI))

	r.Route("/api/v1/quotes", func(r chi.Router) {
		r.Post("/updates", h.createQuoteUpdate)
		r.Get("/updates/{id}", h.getQuoteByID)
		r.Get("/latest", h.getLatestQuote)
	})
	r.NotFound(func(w http.ResponseWriter, _ *http.Request) {
		h.writeError(w, http.StatusNotFound, "NOT_FOUND", "resource was not found")
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, _ *http.Request) {
		h.writeError(w, http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED", "method is not allowed for this resource")
	})

	return r
}

func static(contentType string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", contentType+"; charset=utf-8")
		_, _ = w.Write(body)
	}
}

func (h *handler) logRequest(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		requestID := middleware.GetReqID(r.Context())
		if requestID != "" {
			ww.Header().Set("X-Request-ID", requestID)
		}
		next.ServeHTTP(ww, r)
		h.logger.Info("http request", "method", r.Method, "path", r.URL.Path,
			"status", ww.Status(), "bytes", ww.BytesWritten(), "duration", time.Since(start), "request_id", requestID)
	})
}
