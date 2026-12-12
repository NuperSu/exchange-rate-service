.PHONY: build run test test-race test-integration lint docker-up docker-down docker-reset clean

APP_NAME := currency-rate-service
BIN_DIR := bin

build:
	go build -o $(BIN_DIR)/$(APP_NAME) ./cmd/server

run:
	go run ./cmd/server

test:
	go test -v ./...

test-race:
	go test -race -count=1 ./...

test-integration:
	INTEGRATION_TEST=1 go test -race -count=1 -v ./internal/repository/postgres/...

lint:
	golangci-lint run ./...

docker-up:
	docker compose up --build -d

docker-down:
	docker compose down

docker-reset:
	docker compose down -v

clean:
	rm -rf $(BIN_DIR) coverage.out
