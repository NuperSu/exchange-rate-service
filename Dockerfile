# syntax=docker/dockerfile:1

FROM golang:1.27-alpine AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/currency-rate-service ./cmd/server

FROM alpine:3.25

RUN apk add --no-cache ca-certificates tzdata \
    && adduser -D -H -u 10001 appuser

WORKDIR /app
COPY --from=builder /out/currency-rate-service /app/currency-rate-service

USER appuser
EXPOSE 8080

ENTRYPOINT ["/app/currency-rate-service"]
