# Exchange Rate Service

This Go service fetches exchange rates from [Frankfurter](https://api.frankfurter.dev) in the background. Request a refresh, then use its ID to check the result. If you only need the last successful rate, query the currency pair directly.

## Run with Docker Compose

```sh
docker compose up --build
```

Compose starts PostgreSQL and the API. On the first run, the service creates its tables in an empty database. Frankfurter requires no API key.

Try the API in [Swagger UI](http://localhost:8080/docs) or read the [OpenAPI spec](api/openapi.yaml) at `/openapi.yaml`. Use `/healthz` to check the process and `/readyz` to check database connectivity.

`make docker-down` stops the stack and keeps the database. `make docker-reset` deletes the database volume.

## Request a quote

The default currencies are USD, EUR and MXN. A pair such as `EUR/MXN` gives the price of one euro in Mexican pesos. Each code must contain three ASCII letters, and the currencies must differ.

```sh
api=http://localhost:8080
curl -i "$api/api/v1/quotes/updates" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: req-eur-mxn-001' \
  -d '{"currency_pair":"EUR/MXN"}'
```

The server accepts only the `currency_pair` field. It returns `202 Accepted` with an update ID and a `Location` header. Each response includes an `X-Request-ID` that you can look up in the server logs.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "status": "pending",
  "created_at": "2026-12-12T00:00:00Z"
}
```

Use the path from your `Location` header in the first command. Poll while the status is `pending` or `processing`. The second command works independently of the refresh.

```sh
curl "$api/api/v1/quotes/updates/0195a1b2-7c8d-7000-8000-000000000001"
curl "$api/api/v1/quotes/latest?pair=EUR/MXN"
```

A completed update includes the price and fetch time.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "status": "completed",
  "price": "21.517",
  "updated_at": "2026-12-12T00:00:01.123456Z",
  "created_at": "2026-12-12T00:00:00Z"
}
```

`updated_at` is the UTC time when the worker fetched the rate. Frankfurter publishes reference rates, so separate updates may return the same price. A `failed` update includes an error and leaves the last successful quote available. The latest endpoint returns `404` until the pair has a completed update.

## Design decisions

### Idempotency and in-flight deduplication

The optional `Idempotency-Key` accepts up to 128 bytes of UTF-8. Reuse it after a timeout or lost connection. The same key and pair return the original ID even after the job completes or fails. Using that key for another pair returns `409 Conflict`. For a fresh rate after completion, use a new key or omit the header.

In-flight deduplication applies even without a key. By default, requests for the same pair share one pending or processing job. Several keys can therefore point to one update. Set `INFLIGHT_DEDUP_ENABLED=false` to allow concurrent refreshes of a pair. Explicit keys still work.

### At-least-once processing

PostgreSQL holds both the queue and the quote history in `quote_updates`. The handler commits a new job before waking a worker through a Go channel. Workers also poll PostgreSQL, so they can pick up work after a missed notification or restart. A PostgreSQL advisory lock lets only one instance apply Goose migrations at a time.

Workers use `FOR UPDATE SKIP LOCKED` to claim jobs without waiting on each other. A job can run more than once. If a worker fetches a rate and crashes before saving it, another worker can repeat the fetch after the lease expires. Each claim increments the attempt number. Only the current attempt can complete, reschedule or fail the job.

Temporary failures use exponential backoff. Interrupted attempts count toward `WORKER_MAX_ATTEMPTS`. On shutdown, workers stop fetching and have up to five seconds to save a result or release a job for retry. HTTP requests drain concurrently. At the shutdown deadline the server closes remaining connections and cancels their database work.

### Latest quote and decimal precision

A worker accepts a rate only if both currencies match the request. It writes the price and fetch time in one update. A partial index on completed rows lets PostgreSQL find the newest fetch for a pair. If two fetch times match, the larger update ID wins. The index grows with completed history, and the service retains updates and idempotency keys indefinitely.

The service reads rates as `json.Number`, uses `shopspring/decimal` in Go and stores prices as PostgreSQL `NUMERIC`. JSON responses use decimal strings to preserve fractional digits and trailing zeros, such as `"0.00005441700"`.

## Local development

To run the API on the host with Go 1.27 and the default Compose database, start PostgreSQL first.

```sh
docker compose up -d --wait postgres
make build
./bin/exchange-rate-service
```

See [`.env.example`](.env.example) for defaults. Compose reads `.env` and builds the database URL from `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB`. It publishes PostgreSQL on `127.0.0.1:5432` and the API on port `8080`. Override the host ports with `POSTGRES_PORT` and `HTTP_PORT`. For a native run, export `DATABASE_URL` and `HTTP_ADDR` in the shell if the defaults don't match your setup.

Keep `HTTP_REQUEST_TIMEOUT` below `HTTP_WRITE_TIMEOUT` so the server has time to return a JSON 503 when a database wait times out. Set `SHUTDOWN_TIMEOUT` to at least five seconds. `WORKER_LEASE_DURATION` must exceed `FRANKFURTER_TIMEOUT` by more than five seconds to leave time for persistence.

## Tests

```sh
go vet ./...
make test-race
make lint
```

`make lint` requires golangci-lint v2. [GitHub Actions](.github/workflows/ci.yml) runs these checks, builds the server and runs the integration tests against PostgreSQL 19.

Use a disposable database that allows schema creation. Each integration test creates and drops its own schema. With the default Compose credentials, create `quotes_test` once.

```sh
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U postgres quotes_test
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/quotes_test?sslmode=disable' make test-integration
```
