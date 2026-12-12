# Currency Rate Quote Service

An asynchronous currency exchange rate quote service written in **Go**, backed by **PostgreSQL**, and fetching live reference rates from the **Frankfurter API** (`https://api.frankfurter.dev` — no API key required).

## Features

- **Asynchronous HTTP/JSON API**
  - `POST /api/v1/quotes/updates` — enqueues a quote refresh and immediately returns an update ID (`202 Accepted`) without calling external APIs in the request handler.
  - `GET /api/v1/quotes/updates/{id}` — returns the update status (`pending`, `processing`, `completed`, `failed`), exact decimal price, and update timestamp.
  - `GET /api/v1/quotes/latest?pair=EUR/MXN` — returns the latest completed price and update timestamp for a currency pair.
  - `GET /healthz` & `GET /readyz` — liveness and DB-backed readiness probes.
  - `GET /openapi.yaml` & `GET /docs` — embedded OpenAPI 3.0.3 specification and Swagger UI.
- **Financial Precision** — rates are decoded via `json.Number`, handled with `shopspring/decimal`, and stored as `NUMERIC(20, 8)` in PostgreSQL (zero `float64` usage).
- **Durable Hybrid Background Processing** — pending jobs are persisted in PostgreSQL first, then woken immediately via a non-blocking Go channel alongside a periodic `FOR UPDATE SKIP LOCKED` fallback poller with lease-based crash recovery (`locked_until`) and exponential retry backoff for transient upstream errors.
- **Two-Layer Idempotency (Configurable)**
  - **Explicit `Idempotency-Key` header** — persisted in `idempotency_keys`; retrying with the same key and currency pair returns the original `update_id` (even after completion), while reusing a key for a different pair returns `409 Conflict`.
  - **DB-backed in-flight deduplication (`INFLIGHT_DEDUP_ENABLED=true`)** — concurrent requests for a pair that already has a `pending`/`processing` update reuse that active `update_id` without spawning duplicate background jobs.
- **Zero-Touch Startup** — SQL migrations (`goose`) are embedded in the binary and applied automatically on boot.

---

## Architecture

```text
HTTP Client ──▶ chi Router & Handlers ──▶ QuoteService ──▶ PostgreSQL (quote_updates, idempotency_keys, latest_quotes)
                                               │                        ▲
                                               │ (non-blocking chan)    │ (FOR UPDATE SKIP LOCKED + poll fallback)
                                               ▼                        │
                                          Worker Pool ──────────────────┘
                                               │
                                               ▼
                                      Frankfurter API (/v2/rate/{base}/{quote})
```

### Project Layout

```text
cmd/server/                 # Application entrypoint & graceful shutdown wiring
internal/
  config/                   # Environment configuration loader & validation
  domain/                   # CurrencyPair validation, QuoteUpdate/LatestQuote models, errors
  provider/                 # RateProvider interface & Frankfurter API v2 client
  repository/postgres/      # pgxpool, embedded goose migrations, SQL queries & integration tests
  service/                  # Business logic & idempotency orchestration
  transport/http/           # chi router, JSON handlers, structured logging, OpenAPI/Swagger routes
  worker/                   # Hybrid channel + DB-polled worker pool with retries & graceful stop
migrations/                 # Embedded SQL schema migrations
api/                        # Embedded OpenAPI 3.0.3 specification (openapi.yaml)
```

---

## Quick Start (Docker Compose)

No external API keys or manual database setup are required.

```bash
docker compose up --build
```

The API will be available at `http://localhost:8080`, and interactive Swagger UI at `http://localhost:8080/docs`.

Use `make docker-down` to stop the stack and retain the database. `make docker-reset` deletes the database volume.

### Example Walkthrough (`curl`)

1. **Request an asynchronous quote update** (optional `Idempotency-Key` header):
   ```bash
   curl -i -X POST http://localhost:8080/api/v1/quotes/updates \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: req-eur-mxn-001" \
     -d '{"currency_pair": "EUR/MXN"}'
   ```
   Response (`202 Accepted`):
   ```json
   {
     "id": "0195a1b2-7c8d-7000-8000-000000000001",
     "currency_pair": "EUR/MXN",
     "status": "pending",
     "created_at": "2026-12-12T00:00:00Z"
   }
   ```

2. **Fetch the quote by update ID** (after a moment for background completion):
   ```bash
   curl http://localhost:8080/api/v1/quotes/updates/0195a1b2-7c8d-7000-8000-000000000001
   ```
   Response (`200 OK`):
   ```json
   {
     "id": "0195a1b2-7c8d-7000-8000-000000000001",
     "currency_pair": "EUR/MXN",
     "status": "completed",
     "price": "21.45230000",
     "updated_at": "2026-12-12T00:00:01Z",
     "created_at": "2026-12-12T00:00:00Z"
   }
   ```

3. **Fetch the latest quote for a currency pair**:
   ```bash
   curl "http://localhost:8080/api/v1/quotes/latest?pair=EUR/MXN"
   ```
   Response (`200 OK`):
   ```json
   {
     "id": "0195a1b2-7c8d-7000-8000-000000000001",
     "currency_pair": "EUR/MXN",
     "price": "21.45230000",
     "updated_at": "2026-12-12T00:00:01Z"
   }
   ```

4. **Test idempotency conflict (`409 Conflict`)**:
   ```bash
   curl -i -X POST http://localhost:8080/api/v1/quotes/updates \
     -H "Content-Type: application/json" \
     -H "Idempotency-Key: req-eur-mxn-001" \
     -d '{"currency_pair": "USD/MXN"}'
   ```

---

## Local Development (Without Docker for App)

1. Start PostgreSQL (e.g., `docker compose up -d postgres`).
2. Copy `.env.example` or export environment variables:
   ```bash
   export DATABASE_URL="postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable"
   ```
3. Build and run:
   ```bash
   make build
   ./bin/currency-rate-service
   ```

---

## Configuration

All settings are configurable via environment variables (see [`.env.example`](.env.example)):

| Variable | Default | Description |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP server listen address |
| `HTTP_READ_TIMEOUT` | `5s` | HTTP read timeout |
| `HTTP_WRITE_TIMEOUT` | `10s` | HTTP write timeout |
| `HTTP_IDLE_TIMEOUT` | `60s` | HTTP keep-alive idle timeout |
| `SHUTDOWN_TIMEOUT` | `15s` | Graceful shutdown budget for HTTP + workers |
| `LOG_LEVEL` | `info` | Structured JSON log level (`debug`, `info`, `warn`, `error`) |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable` | PostgreSQL connection string |
| `DB_MAX_CONNS` | `10` | Max connections in `pgxpool` |
| `DB_MIN_CONNS` | `2` | Min idle connections in `pgxpool` |
| `SUPPORTED_CURRENCIES` | `USD,EUR,MXN` | Comma-separated ISO-4217 currency allowlist |
| `INFLIGHT_DEDUP_ENABLED` | `true` | Reuse active `pending`/`processing` update for the same pair |
| `WORKER_COUNT` | `1` | Number of concurrent background worker goroutines |
| `WORKER_POLL_INTERVAL` | `2s` | Fallback DB polling interval for due/recovered jobs |
| `WORKER_LEASE_DURATION` | `30s` | Lease timeout before stuck `processing` jobs are reclaimed |
| `WORKER_MAX_ATTEMPTS` | `3` | Maximum attempts before marking a job `failed` |
| `WORKER_RETRY_BASE_DELAY` | `2s` | Base delay for exponential retry backoff on transient errors |
| `FRANKFURTER_BASE_URL` | `https://api.frankfurter.dev` | External Frankfurter API base URL |
| `FRANKFURTER_TIMEOUT` | `10s` | Upstream HTTP client timeout |

---

## Testing

### Unit Tests (with Race Detector)
```bash
make test-race
```

### PostgreSQL Integration Tests
Set an explicit disposable PostgreSQL URL with permission to create schemas. Each test creates and drops its own schema.
```bash
TEST_DATABASE_URL="postgres://postgres:postgres@localhost:5432/quotes_test?sslmode=disable" make test-integration
```
