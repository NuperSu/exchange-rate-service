# Exchange Rate Service

An asynchronous currency exchange rate quote service written in **Go**, backed by **PostgreSQL**, and fetching reference rates from the **Frankfurter API** (`https://api.frankfurter.dev` — no API key required).

## Features

- **Asynchronous HTTP/JSON API**
  - `POST /api/v1/quotes/updates` — enqueues a quote refresh and immediately returns an update ID (`202 Accepted`) without calling external APIs in the request handler.
  - `GET /api/v1/quotes/updates/{id}` — returns the update status (`pending`, `processing`, `completed`, `failed`), exact decimal price, and update timestamp.
  - `GET /api/v1/quotes/latest?pair=EUR/MXN` — returns the latest completed price and update timestamp for a currency pair.
  - `GET /healthz` & `GET /readyz` — liveness and DB-backed readiness probes.
  - `GET /openapi.yaml` & `GET /docs` — embedded OpenAPI 3.0.3 specification and Swagger UI.
- **Financial Precision** — rates are decoded via `json.Number`, handled with `shopspring/decimal`, and stored as PostgreSQL `NUMERIC` without a fixed scale. JSON responses preserve fractional digits, including trailing zeros. For example, `0.000054417` stays `"0.000054417"`. Scientific notation is expanded to plain decimal.
- **Durable Hybrid Background Processing** — pending jobs are persisted in PostgreSQL first, then woken immediately via a non-blocking Go channel alongside a periodic `FOR UPDATE SKIP LOCKED` fallback poller with lease-based crash recovery (`locked_until`) and exponential retry backoff for transient upstream errors.
- **Two-Layer Idempotency (Configurable)**
  - **Explicit `Idempotency-Key` header** — persisted in `idempotency_keys`; retrying with the same key and currency pair returns the original `update_id` (even after completion), while reusing a key for a different pair returns `409 Conflict`.
  - **DB-backed in-flight deduplication (`INFLIGHT_DEDUP_ENABLED=true`)** — concurrent requests for a pair that already has a `pending`/`processing` update reuse that active `update_id` without spawning duplicate background jobs.
- **Zero-Touch Startup** — Goose applies the embedded schema at startup. A PostgreSQL advisory lock serializes migrations when multiple instances start together.

---

## Quote lifecycle

Send a JSON object containing only `currency_pair` with `Content-Type: application/json`. Currency codes must contain three ASCII letters. The optional `Idempotency-Key` accepts up to 128 bytes of UTF-8. Reuse the same key when retrying after a timeout or lost connection.

Poll the update ID until its status is `completed` or `failed`. The service accepts a rate only when both provider currencies match the requested pair. It records `updated_at` when it receives the rate and returns UTC timestamps with fractional seconds when available. Frankfurter publishes reference rates, so separate updates may return the same price. A failed refresh leaves the last successful quote available.

Each claim increments an attempt counter. Only the active attempt can complete, retry or fail its job. A restart can repeat a provider request after a lease expires. Provider calls are bounded by `WORKER_MAX_ATTEMPTS`, including interrupted attempts. The worker retries temporary fetch and persistence errors with exponential backoff. A shutdown releases interrupted work immediately when attempts remain.

Update history and idempotency keys are retained indefinitely so IDs and keys remain valid. Monitor table growth on long-running deployments. Any future cleanup policy must keep active jobs and the latest successful quote for each pair, and define how long clients can replay keys.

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

Start with an empty PostgreSQL database. Compose provisions one on the first run. No external API key is required.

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
     "price": "21.517",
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
     "price": "21.517",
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
2. Export environment variables in the shell that starts the binary. This example uses the default Compose database.
   ```bash
   export DATABASE_URL="postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable"
   ```
3. Build and run:
   ```bash
   make build
   ./bin/exchange-rate-service
   ```

---

## Configuration

Docker Compose reads `.env` for variable substitution. Set `HTTP_PORT` to change the published port (default 8080). The container listens on `:8080` and Swagger uses the origin where you opened `/docs`. PostgreSQL is available on the host at `127.0.0.1:${POSTGRES_PORT:-5432}`. Compose passes application overrides through to Go and builds its database URL from `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB`. For native runs, set `HTTP_ADDR` and `DATABASE_URL` directly.

All timeouts must be positive. Keep `HTTP_REQUEST_TIMEOUT` below `HTTP_WRITE_TIMEOUT` to allow time for a JSON 503 response when a database operation times out. On shutdown, workers stop fetching and have up to five seconds to persist the result or release the job. HTTP requests drain concurrently. When `SHUTDOWN_TIMEOUT` expires, the server closes remaining connections and cancels their database work.

The worker lease must exceed the provider timeout by more than five seconds to allow time for persistence. See [`.env.example`](.env.example).

| Variable | Default | Description |
|---|---|---|
| `POSTGRES_PORT` | `5432` | Loopback port for PostgreSQL in Compose |
| `HTTP_PORT` | `8080` | Host port published by Docker Compose (container listens on `:8080`) |
| `HTTP_ADDR` | `:8080` | HTTP server listen address for native runs |
| `HTTP_READ_TIMEOUT` | `5s` | HTTP read timeout |
| `HTTP_REQUEST_TIMEOUT` | `5s` | Deadline for request handling, including database waits |
| `HTTP_WRITE_TIMEOUT` | `10s` | HTTP write timeout |
| `HTTP_IDLE_TIMEOUT` | `60s` | HTTP keep-alive idle timeout |
| `SHUTDOWN_TIMEOUT` | `15s` | Graceful shutdown budget for HTTP + workers |
| `LOG_LEVEL` | `info` | Structured JSON log level (`debug`, `info`, `warn`, `error`) |
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable` | PostgreSQL connection string |
| `DB_MAX_CONNS` | `10` | Max connections in `pgxpool` |
| `DB_MIN_CONNS` | `2` | Minimum connections in `pgxpool` |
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
Set an explicit disposable PostgreSQL URL with permission to create schemas. Each test creates and drops its own schema. With the default Compose credentials, create the test database once before running the suite.

```bash
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U postgres quotes_test  # once
TEST_DATABASE_URL="postgres://postgres:postgres@localhost:5432/quotes_test?sslmode=disable" make test-integration
```
