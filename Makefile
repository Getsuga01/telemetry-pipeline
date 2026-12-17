# Makefile for Telemetry Pipeline (Go)
# Usage: make <target>

.PHONY: help build test lint fmt vet security docker-up docker-down k6 clean

# Default target
help:
	@echo "Telemetry Pipeline - Available targets:"
	@echo "  build         - Build the Go binary"
	@echo "  test          - Run all tests with coverage"
	@echo "  test-unit     - Run unit tests only"
	@echo "  test-integration - Run integration tests (requires docker)"
	@echo "  lint          - Run golangci-lint"
	@echo "  fmt           - Format code with gofmt"
	@echo "  vet           - Run go vet"
	@echo "  security      - Run security scans (govulncheck, trivy)"
	@echo "  docker-up     - Start all services with docker-compose"
	@echo "  docker-down   - Stop all services"
	@echo "  k6            - Run k6 load test (requires docker-up)"
	@echo "  k6-local      - Run k6 against local binary"
	@echo "  clean         - Clean build artifacts"
	@echo "  deps          - Download and tidy dependencies"
	@echo "  generate      - Generate code (if using code generation)"
	@echo "  verify        - Run all CI checks locally"

# Build
build:
	go build -ldflags="-s -w" -o bin/telemetry-pipeline ./cmd/server

# Test targets
test: test-unit test-integration

test-unit:
	go test -v -race -coverprofile=coverage.out -covermode=atomic ./internal/...

test-integration:
	docker compose up -d
	@sleep 5
	go test -v -tags=integration ./...
	docker compose down

# Code quality
lint:
	golangci-lint run --timeout=10m ./...

fmt:
	gofmt -w .
	goimports -w .

vet:
	go vet ./...

# Security
security:
	govulncheck ./...
	trivy fs --severity HIGH,CRITICAL .

# Docker
docker-up:
	docker compose up -d
	@echo "Waiting for services to be healthy..."
	@sleep 10
	@curl -sf http://localhost:8080/health || (echo "Health check failed" && exit 1)
	@echo "Services ready!"

docker-down:
	docker compose down -v

# k6 load test
k6: docker-up
	@sleep 5
	k6 run tests/load/loadtest.js
	docker compose down

k6-local: build
	./bin/telemetry-pipeline &
	@sleep 3
	k6 run tests/load/loadtest.js
	@pkill -f telemetry-pipeline || true

# Dependencies
deps:
	go mod download
	go mod tidy
	go mod verify

generate:
	go generate ./...

# Full verification (matches CI)
verify: fmt vet lint test-unit security
	@echo "All checks passed!"

# Clean
clean:
	rm -rf bin/
	rm -f coverage.out
	docker compose down -v --remove-orphans 2>/dev/null || true
	docker system prune -f --volumes 2>/dev/null || true