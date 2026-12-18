# Exchange Rate Service

This Go service fetches bid and ask quotes from [AwesomeAPI](https://docs.awesomeapi.com.br/api-de-moedas) in the background and stores their midpoint as the exchange rate. Request a refresh and use its ID to check the result, or look up the last successful rate by currency pair.

Docker Compose starts both the API and PostgreSQL 19 with no local Go or database install. Running natively requires Go 1.27 and PostgreSQL 19+.

## Quick start

```sh
docker compose up --build
```

Compose starts PostgreSQL 19 and the API on `http://localhost:8080`. On the first run, Goose creates the tables in an empty database. If several instances start together, a PostgreSQL advisory lock lets one run migrations at a time.

The service works without an API key, though AwesomeAPI caches unauthenticated quotes. For authenticated requests, set `AWESOMEAPI_KEY` in your local `.env` file before starting Compose, or export it when running the binary directly. The client sends the key in the [`x-api-key` header](https://docs.awesomeapi.com.br/instrucoes-api-key). Use HTTPS with a real key; plain HTTP is intended for local test providers.

Try the API in [Swagger UI](http://localhost:8080/docs) (loads assets from unpkg) or inspect the embedded [OpenAPI spec](api/openapi.yaml) at `/openapi.yaml`. `make docker-down` stops the stack and keeps the database. `make docker-reset` deletes the database volume.

## API

| Method | Path | Purpose | Success |
|---|---|---|---|
| `POST` | `/api/v1/quotes/updates` | Enqueue or reuse an async quote refresh | `202 Accepted` |
| `GET` | `/api/v1/quotes/updates/{id}` | Check status, price or failure of an update | `200 OK` |
| `GET` | `/api/v1/quotes/latest?pair=EUR/MXN` | Read the last successful rate for a pair | `200 OK` |
| `GET` | `/healthz` | Process liveness probe | `200 OK` |
| `GET` | `/readyz` | PostgreSQL readiness probe | `200 OK` / `503` |
| `GET` | `/docs` | Swagger UI | `200 OK` |
| `GET` | `/openapi.yaml` | OpenAPI 3.2.1 specification | `200 OK` |

Use two distinct three-letter ASCII currency codes. The default currencies are USD, EUR and MXN. `EUR/MXN` gives the price of one euro in Mexican pesos. See [`api/openapi.yaml`](api/openapi.yaml) for strict request validation rules, error codes and full schemas.

Request a refresh.

```sh
base=http://localhost:8080
curl -i "$base/api/v1/quotes/updates" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: req-eur-mxn-001' \
  -d '{"currency_pair":"EUR/MXN"}'
```

The `202 Accepted` response body contains only the update ID. Use the `Location` header for its current status and `X-Request-ID` to find the request in logs.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001"
}
```

Poll the path from the actual `Location` header while `status` is `pending` or `processing`. Set `update_path` to that header value, then run `curl "$base$update_path"`. Quote JSON responses use `Cache-Control: no-store`. The UUIDs below are examples.

A completed update includes the midpoint price and the UTC time when PostgreSQL recorded it. For example, a bid of `21.35680` and an ask of `21.35685` give `21.356825`.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "status": "completed",
  "price": "21.356825",
  "updated_at": "2026-12-12T00:00:01.123456Z",
  "created_at": "2026-12-12T00:00:00Z"
}
```

If the refresh fails, the same endpoint returns `200 OK` with `"status": "failed"` and `"error": "quote update failed"`.

To read the last successful rate without starting a refresh, query the pair directly.

```sh
curl "$base/api/v1/quotes/latest?pair=EUR/MXN"
```

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "price": "21.356825",
  "updated_at": "2026-12-12T00:00:01.123456Z"
}
```

Until the first successful refresh, this endpoint returns `404`. Subsequent failures leave the last successful rate available.

## Architecture

HTTP handlers never call AwesomeAPI. A `POST` writes a job row to PostgreSQL and signals a background worker pool; workers claim due rows, fetch bid and ask quotes, and persist the midpoint back to PostgreSQL.

```mermaid
flowchart LR
    Client["Client"] -->|"POST /updates"| API["HTTP API"]
    Client -->|"GET /updates/{id}, /latest"| API
    API -->|"enqueue / query"| DB[("PostgreSQL 19")]
    API -.->|"notify"| Workers["Worker Pool"]
    Workers -->|"claim (SKIP LOCKED) / save"| DB
    Workers -->|"fetch bid & ask"| Awesome["AwesomeAPI"]
```

```text
cmd/server/                   wiring, signal handling, startup migrations
internal/transport/http/      chi router, request validation, JSON v2 handlers, graceful drain
internal/worker/              background pool, notify/poll drain loop, exponential backoff
internal/provider/            AwesomeAPI client and exact decimal midpoint calculation
internal/repository/postgres/ pgx pool, Goose advisory-locked migrations, SQL queue and history
internal/domain/              core types, currency parsing, sentinel errors, price formatting
internal/config/              environment loading and cross-field timeout validation
migrations/                   embedded Goose SQL schema
api/                          embedded OpenAPI 3.2.1 spec and Swagger UI HTML
```

## Design decisions and tradeoffs

### PostgreSQL queue and worker leases

The `quote_updates` table holds both the job queue and the quote history. Workers claim due rows in `available_at`, `created_at`, `id` order with `FOR UPDATE SKIP LOCKED`, and one `available_at` column handles both retry backoff and processing lease expiry using PostgreSQL's clock. Each claim increments `attempts`, and terminal or retry updates guard on `status = 'processing' AND attempts = $n`, so an older worker cannot overwrite the job after another worker claims it. After creating a job, the service sends a non-blocking notification on a channel; periodic polling catches missed wakeups, due retries and restarts.

Keeping the queue in PostgreSQL avoids running a separate broker and makes state transitions atomic. The tradeoffs are periodic polling overhead, at-least-once fetching if a worker crashes between an upstream call and the database write, and an unbounded history table because updates and idempotency keys are not pruned automatically.

### Idempotency and in-flight deduplication

Retrying a request with the same `Idempotency-Key` and currency pair returns the original update ID even after the job completes or fails; reusing a key for a different supported pair returns `409 Conflict`. Replays still validate against the active currency allowlist; use GET by ID to read history after a currency is removed. Independently, a partial unique index allows only one `pending` or `processing` job per pair, so concurrent requests without the same key share the active refresh. Both paths use PostgreSQL 19's `ON CONFLICT DO SELECT` for get-or-create (wrapped in a transaction when binding a new key so a losing race rolls back any provisional job). PostgreSQL generates UUIDv7 IDs and reports whether the job was newly inserted. Key replay reads only the ID and pair; clients fetch status separately.

This keeps duplicate upstream traffic off AwesomeAPI, but has two tradeoffs. First, a `POST` that joins a job already in `processing` can receive a rate fetched moments before that request arrived. Second, `ON CONFLICT DO SELECT` requires PostgreSQL 19+ for native runs (Docker Compose handles this automatically).

### Exact midpoints and latest-quote ordering

The AwesomeAPI client checks that both currency codes match the request, both prices are positive and `bid <= ask`, then computes `(bid + ask) × 0.5` with `shopspring/decimal`. Only the midpoint is stored in PostgreSQL `NUMERIC`, and the API reads it back as text directly from PostgreSQL, without converting it to a float or re-parsing it. The decimal string uses the greater of the two input scales plus one extra place when the exact midpoint needs it.

PostgreSQL sets `fetched_at` with `clock_timestamp()` in the same statement that saves the price, so every worker orders latest quotes against one clock. The API exposes that timestamp as `updated_at`. It is not AwesomeAPI’s observation time or a guarantee of quote freshness. Ties break on the larger UUIDv7 `id`, backed by a partial index on completed rows.

### Failure handling and graceful shutdown

Temporary provider failures (timeouts, network errors, HTTP 408, 429 and 5xx) retry with exponential backoff up to `WORKER_MAX_ATTEMPTS`, while permanent errors fail immediately. The database stores a short failure reason; structured logs carry details. The API returns a generic `"quote update failed"` to API clients so upstream details do not leak. As a tradeoff, clients polling a failed update need logs to distinguish an unsupported pair from a provider outage.

On `SIGINT` or `SIGTERM`, workers stop claiming new jobs and receive a five-second window to save an in-flight result or release the job for retry while active HTTP requests finish. Interrupted attempts count toward `WORKER_MAX_ATTEMPTS`. At `SHUTDOWN_TIMEOUT`, the server closes remaining connections and cancels their database work. For Compose, keep `COMPOSE_STOP_GRACE_PERIOD` above `SHUTDOWN_TIMEOUT` so Docker leaves time for that cleanup.

## Local development and configuration

With Go 1.27 installed, you can run PostgreSQL 19 in Docker and the API on the host.

```sh
docker compose up -d --wait postgres
make build
./bin/exchange-rate-service
```

Compose reads `.env` and passes `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB` to pgx separately, so URI-escaping credentials is not needed. It publishes PostgreSQL on `127.0.0.1:5432` and the API on port `8080` (`POSTGRES_PORT` and `HTTP_PORT` override the host ports). The native binary reads environment variables directly from your shell. The API has no authentication and Compose publishes it on all host interfaces by default. Use a firewall or a local-only port mapping for an internal deployment.

See [`.env.example`](.env.example) for the full list of variables and defaults. The settings you are most likely to change are listed below.

| Variable | Default | Notes |
|---|---|---|
| `DATABASE_URL` | `postgres://postgres:postgres@localhost:5432/quotes?sslmode=disable` | Used by native runs |
| `HTTP_ADDR` | `:8080` | Bind address for native runs (`HTTP_PORT` sets the Compose host port) |
| `LOG_LEVEL` | `info` | Standard Go `slog` level: `debug`, `info`, `warn` or `error` |
| `SUPPORTED_CURRENCIES` | `USD,EUR,MXN` | Comma-separated, at least two distinct three-letter ASCII codes |
| `WORKER_COUNT` | `1` | Concurrent background workers |
| `WORKER_LEASE_DURATION` | `30s` | Lease before another worker can reclaim a stalled job |
| `WORKER_MAX_ATTEMPTS` | `3` | Total attempts per update, including interrupted ones |
| `AWESOMEAPI_TIMEOUT` | `10s` | Per-request timeout for AwesomeAPI |
| `COMPOSE_STOP_GRACE_PERIOD` | `20s` | Docker stop limit; keep it above the app’s `SHUTDOWN_TIMEOUT` |
| `AWESOMEAPI_KEY` | *(empty)* | Optional; removes AwesomeAPI caching when set |

Startup validates three timeout relationships:

- `HTTP_REQUEST_TIMEOUT < HTTP_WRITE_TIMEOUT` leaves time to write `503` for a body read or database timeout handled by an endpoint. A timeout before headers arrive can instead close the connection. `ReadTimeout` is capped at `min(HTTP_READ_TIMEOUT, HTTP_REQUEST_TIMEOUT)`.
- `WORKER_LEASE_DURATION > AWESOMEAPI_TIMEOUT + 5s` to leave room for database writes after an upstream timeout.
- `SHUTDOWN_TIMEOUT >= 5s` to cover the five-second worker persistence window during graceful shutdown.

## Tests

```sh
go vet ./...
make test-race
make lint
```

`make lint` requires golangci-lint v2. [GitHub Actions](.github/workflows/ci.yml) runs build, vet, race tests, PostgreSQL 19 integration tests, lint and a fresh Compose startup smoke test on pushes and pull requests.

Integration tests require a disposable database that allows schema creation; each test creates and drops its own schema. With the default Compose credentials, create `quotes_test` once and run the suite.

```sh
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U postgres quotes_test
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/quotes_test?sslmode=disable' make test-integration
```
