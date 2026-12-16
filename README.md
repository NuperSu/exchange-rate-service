# Exchange Rate Service

This Go service fetches bid and ask quotes from [AwesomeAPI](https://docs.awesomeapi.com.br/api-de-moedas) in the background and stores their midpoint as the exchange rate. Request a refresh and use its ID to check the result, or look up the last successful rate by currency pair.

## Run with Docker Compose

```sh
docker compose up --build
```

Compose starts PostgreSQL 19 and the API. Enqueueing requires PostgreSQL 19 or later for `ON CONFLICT DO SELECT`. On the first run, Goose creates the tables in an empty database. If several instances start together, a PostgreSQL advisory lock lets one run migrations at a time.

The service works without an API key. AwesomeAPI caches unauthenticated requests. For authenticated requests, set `AWESOMEAPI_KEY` in your local `.env` file before starting Compose, or export it when running the binary directly. The client sends the key in the [`x-api-key` header](https://docs.awesomeapi.com.br/instrucoes-api-key).

Try the API in [Swagger UI](http://localhost:8080/docs). The [OpenAPI spec](api/openapi.yaml) is available at `/openapi.yaml`. Use `/healthz` to check that the process is running and `/readyz` to check the database connection.

`make docker-down` stops the stack and keeps the database. `make docker-reset` deletes the database volume.

## Request a quote

Use two distinct three-letter ASCII currency codes. The default currencies are USD, EUR and MXN. `EUR/MXN` gives the price of one euro in Mexican pesos.

```sh
base=http://localhost:8080
curl -i "$base/api/v1/quotes/updates" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: req-eur-mxn-001' \
  -d '{"currency_pair":"EUR/MXN"}'
```

Send only `currency_pair` in the JSON body. The field name is case-sensitive and must appear exactly once. The `202 Accepted` response includes the update ID and a `Location` header. Use `X-Request-ID` to find the request in the server logs.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "status": "pending",
  "created_at": "2026-12-12T00:00:00Z"
}
```

Poll the path from your `Location` header while the status is `pending` or `processing`. Replace the example ID with yours.

```sh
curl "$base/api/v1/quotes/updates/0195a1b2-7c8d-7000-8000-000000000001"
```

A completed update includes the midpoint and the UTC time when PostgreSQL recorded the successful update. For example, a bid of `21.4708` and an ask of `21.4772` give a price of `21.4740`.

```json
{
  "id": "0195a1b2-7c8d-7000-8000-000000000001",
  "currency_pair": "EUR/MXN",
  "status": "completed",
  "price": "21.4740",
  "updated_at": "2026-12-12T00:00:01.123456Z",
  "created_at": "2026-12-12T00:00:00Z"
}
```

Separate refreshes may return the same price. If the refresh fails, the update has status `failed` and an `error` message.

To read the last successful rate without starting a refresh, query the pair directly.

```sh
curl "$base/api/v1/quotes/latest?pair=EUR/MXN"
```

Supply `pair` exactly once. Repeating it returns `400 Bad Request`. Until the first successful refresh, this endpoint returns `404`. Subsequent failures leave the last successful rate available.

## Design decisions

### Idempotency and in-flight deduplication

If a request times out or the connection drops, retry with the same `Idempotency-Key` and pair. You get the original update ID even after the job completes or fails. Reusing the key for a different pair returns `409 Conflict`. Send the optional header at most once. Repeated headers return `400 Bad Request`, even if their values match. The key must be valid UTF-8 and fit in 128 bytes after trimming whitespace.

A partial unique index allows one pending or processing job per pair. A request with a new key or no key shares that job if it exists. Once the job finishes, use a new key or omit the header to start another refresh.

### At-least-once processing

The `quote_updates` table holds both the queue and the quote history. Without an idempotency key, one SQL statement creates or reuses an active job. For a new key, a transaction saves the job and its key mapping together. If a concurrent request binds the key to a different job first, the losing transaction rolls back and the service checks the winning job’s pair.

After creating a job, the service signals a worker through a channel buffered to the worker count. Each worker keeps claiming jobs until none are due. A claim has a five-second timeout. If it times out, the worker tries again on the next notification or poll. Polling also catches missed notifications and picks up jobs after a restart.

Workers select due jobs in `available_at`, `created_at`, then `id` order and use `FOR UPDATE SKIP LOCKED` to claim different jobs without waiting on each other. PostgreSQL uses its own clock to set `available_at` for retries and lease expiry. Completed and failed jobs have a null `available_at` and stay out of the queue index. If a worker crashes after fetching a rate but before saving it, another worker can repeat the fetch once the lease expires. Each claim increments the attempt number. Only the current attempt can complete, reschedule or fail the job.

Workers retry temporary failures with exponential backoff. Interrupted attempts count toward `WORKER_MAX_ATTEMPTS`.

### Latest quote and decimal precision

The client checks that both currencies match the request, both prices are positive and the bid does not exceed the ask. It calculates `(bid + ask) × 0.5` with `shopspring/decimal`. Only the midpoint is stored as PostgreSQL `NUMERIC`. The API returns a decimal string that preserves the greater of the two input scales, with one extra decimal place if needed for the exact midpoint.

PostgreSQL sets `fetched_at` with `clock_timestamp()` in the same statement that saves the price. All workers use this shared clock for latest-quote ordering. The API exposes the timestamp as `updated_at`. A partial index on completed rows helps PostgreSQL find the most recent quote for a pair. If two timestamps match, the larger update ID wins. The service keeps updates and idempotency keys indefinitely, so the index grows with the history.

## Local development

With Go 1.27 installed, you can run the API on the host and PostgreSQL in Docker.

```sh
docker compose up -d --wait postgres
make build
./bin/exchange-rate-service
```

See [`.env.example`](.env.example) for the defaults. Compose reads `.env` and builds the database URL from `POSTGRES_USER`, `POSTGRES_PASSWORD` and `POSTGRES_DB`. It publishes PostgreSQL on `127.0.0.1:5432` and the API on port `8080`. Override the host ports with `POSTGRES_PORT` and `HTTP_PORT`.

The binary reads environment variables from your shell. Set `LOG_LEVEL` to a standard Go log level such as `debug`, `info`, `warn` or `error`. Export `DATABASE_URL` and `HTTP_ADDR` there if you need to override the defaults.

The server uses the shorter of `HTTP_READ_TIMEOUT` and `HTTP_REQUEST_TIMEOUT` to read the headers and body. Keep `HTTP_REQUEST_TIMEOUT` below `HTTP_WRITE_TIMEOUT` so the server has time to return HTTP 503 if a body read or database wait times out.

`WORKER_LEASE_DURATION` must exceed `AWESOMEAPI_TIMEOUT` by more than five seconds to allow time for database writes.

Set `SHUTDOWN_TIMEOUT` to at least five seconds. During shutdown, workers have five seconds to save a result or release a job for retry while active HTTP requests finish. At the deadline, the server closes remaining connections and cancels their database work.

## Tests

```sh
go vet ./...
make test-race
make lint
```

`make lint` requires golangci-lint v2. [GitHub Actions](.github/workflows/ci.yml) also builds the server and tests it against PostgreSQL 19.

Use a disposable database that allows schema creation. Each integration test creates and drops its own schema. With the default Compose credentials, create `quotes_test` once.

```sh
docker compose up -d --wait postgres
docker compose exec -T postgres createdb -U postgres quotes_test
TEST_DATABASE_URL='postgres://postgres:postgres@127.0.0.1:5432/quotes_test?sslmode=disable' make test-integration
```
