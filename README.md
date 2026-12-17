# Telemetry Pipeline

A high-throughput, real-time telemetry ingestion and anomaly detection pipeline built in Go. Designed to demonstrate cloud-native/platform engineering practices including durable buffering, backpressure handling, windowed aggregation, statistical anomaly detection, and full OpenTelemetry observability.

## Architecture

```
┌─────────────┐     ┌──────────────┐     ┌─────────────┐     ┌──────────────┐     ┌─────────────┐
│   Client    │────▶│  Ingestion   │────▶│  Redis      │────▶│   Worker     │────▶│ Aggregator  │
│  (Producer) │     │    API       │     │  Streams    │     │   Pool       │     │  & Detector │
└─────────────┘     └──────────────┘     └──────────────┘     └──────────────┘     └──────┬──────┘
                                                                                          │
                                                                                   ┌──────▼──────┐
                                                                                   │   Alert     │
                                                                                   │   Sink      │
                                                                                   │ (Postgres)  │
                                                                                   └─────────────┘
```

### Components

- **Ingestion API** (`/ingest`, `/health`, `/metrics`) — HTTP endpoint with schema validation, backpressure (429), and Prometheus metrics
- **Redis Streams** — Durable buffer with consumer groups for at-least-once delivery
- **Worker Pool** — Horizontal consumers with crash recovery via `XAUTOCLAIM`
- **Windowed Aggregator** — Tumbling time windows with late-event grace period
- **Anomaly Detector** — Z-score/EWMA based detection with configurable thresholds
- **Alert Sink** — Persists anomalies to PostgreSQL, logs alerts
- **Observability** — OpenTelemetry traces, Prometheus metrics, structured logging

## Quick Start

### Prerequisites

- Go 1.26+
- Docker & Docker Compose
- Make (optional)

### Using Docker Compose (Recommended)

```bash
# Start all services
docker compose up -d

# Verify health
curl http://localhost:8080/health
# {"status":"healthy","version":"dev","commit":"unknown","date":"unknown"}

# Check metrics
curl http://localhost:8080/metrics

# View logs
docker compose logs -f api

# Stop services
docker compose down -v
```

### Local Development

```bash
# Install dependencies
go mod download

# Run server (requires Redis & Postgres running)
go run ./cmd/server

# Run tests
go test -v -race ./...

# Run linter
golangci-lint run
```

## API Endpoints

### `POST /ingest`

Ingest a telemetry event.

**Request:**
```json
{
  "trace_id": "trace-abc123",
  "service": "api-gateway",
  "metric": "latency_ms",
  "value": 145.2,
  "timestamp": "2026-12-12T10:30:00Z"
}
```

**Responses:**
- `202 Accepted` — Event enqueued successfully
- `400 Bad Request` — Invalid payload
- `429 Too Many Requests` — Buffer near capacity (backpressure)

### `GET /health`

Health check endpoint.

**Response:**
```json
{
  "status": "healthy",
  "version": "dev",
  "commit": "abc123",
  "date": "2026-12-12T10:30:00Z"
}
```

### `GET /metrics`

Prometheus metrics exposition endpoint.

**Key Metrics:**

**Ingestion:**
- `events_ingested_total{service,metric}` — Counter of accepted events by service/metric
- `events_rejected_total{reason}` — Counter of rejected events (backpressure, validation, internal_error)
- `ingest_request_duration_seconds{status}` — Histogram of HTTP request latency by status code
- `ingest_event_size_bytes` — Histogram of ingested event sizes

**Buffer:**
- `buffer_pending` — Gauge of pending messages in Redis Stream
- `buffer_capacity` — Maximum buffer capacity
- `buffer_utilization{stream}` — Buffer utilization ratio (pending/capacity)

**Consumer:**
- `events_processed_total{status}` — Counter of processed events (success, failed, retried)
- `events_failed_total{error_type}` — Counter of events failed after all retries
- `consumer_batch_duration_seconds{worker}` — Histogram of batch processing duration
- `consumer_processing_latency_seconds{service}` — End-to-end latency from ingestion to processing
- `consumer_retries_total{attempt}` — Counter of retry attempts
- `consumer_in_flight` — Gauge of events currently being processed

**Aggregator:**
- `aggregator_windows_emitted_total{service,metric}` — Counter of emitted aggregation windows
- `aggregator_windows_active` — Gauge of currently open windows
- `aggregator_events_received_total{service,metric}` — Counter of events received by aggregator
- `aggregator_window_duration_seconds{service}` — Histogram of window processing duration

**Anomaly Detector:**
- `anomalies_detected_total{service,metric,method}` — Counter of detected anomalies (zscore/ewma)
- `detector_checks_total{result}` — Counter of detection checks (normal/anomaly)
- `detector_z_score{service,metric}` — Gauge of current z-score
- `detector_processing_latency_seconds{service}` — Histogram of detection processing latency

**Alert Sink:**
- `alerts_stored_total{service,metric}` — Counter of alerts stored in PostgreSQL
- `alerts_failed_total{error_type}` — Counter of failed alert storage
- `alert_batch_duration_seconds` — Histogram of alert batch write duration
- `alert_batch_size` — Histogram of alerts per batch

**System:**
- `go_info{version}` — Go runtime version info
- Standard Go runtime metrics (goroutines, GC, memory, etc.)

## Configuration

Environment variables (see `.env.example`):

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8080` | HTTP server port |
| `REDIS_ADDR` | `localhost:6379` | Redis address |
| `REDIS_STREAM_KEY` | `telemetry:events` | Redis Stream key |
| `REDIS_CONSUMER_GROUP` | `telemetry-workers` | Consumer group name |
| `POSTGRES_DSN` | `postgres://...` | PostgreSQL connection string |
| `OTEL_ENDPOINT` | `http://localhost:4317` | OTLP gRPC endpoint |
| `OTEL_SERVICE_NAME` | `telemetry-pipeline` | Service name for traces |
| `OTEL_ENABLED` | `true` | Enable OpenTelemetry |

## Testing

### Unit Tests

```bash
go test -v -race -coverprofile=coverage.out ./...
```

### Load Testing (k6)

```bash
# With Docker Compose running
docker run --rm -i --network host grafana/k6 run - < tests/load/loadtest.js

# Or locally with k6 installed
k6 run tests/load/loadtest.js
```

**SLOs:**
- Error rate < 1%
- P95 latency < 500ms
- Throughput > 500 req/s

### Integration Tests

```bash
docker compose up -d --wait
# Run integration tests against running services
docker compose down -v
```

## Observability

### Prometheus

Access at `http://localhost:9090`. Pre-configured to scrape:
- `telemetry-pipeline` (api:8080/metrics)
- `redis` (redis:6379)
- `postgres` (postgres:5432)
- `otel-collector` (otel-collector:8888)

### OpenTelemetry

Distributed tracing is implemented using OpenTelemetry Go SDK with OTLP export.

**Configuration:**
- `OTEL_ENABLED` — Enable/disable tracing (default: true)
- `OTEL_ENDPOINT` — OTLP gRPC/HTTP endpoint (default: http://localhost:4317)
- `OTEL_SERVICE_NAME` — Service name for traces (default: telemetry-pipeline)

**Trace Context Propagation:**
- W3C TraceContext format via HTTP headers
- Propagated across: Ingestion → Worker Pool → Aggregator → Anomaly Detector → Alert Sink
- Each span includes: service name, operation name, attributes (service, metric, trace_id, values)

**Exporters:**
- OTLP gRPC (primary) with fallback to OTLP HTTP
- Configured via `otel-collector-config.yml` to forward to Tempo/Jaeger and log to stdout

### Grafana Dashboards

Import dashboards for:
- Go runtime metrics
- Redis Stream lag
- PostgreSQL performance
- Custom business metrics (events ingested, anomalies detected)
- Distributed tracing (via Tempo/Jaeger)

### Structured Logging

All components use structured logging with trace IDs for correlation:
- Ingestion logs: request status, trace ID, service, metric
- Consumer logs: batch processing, retries, acknowledgments
- Aggregator logs: window emission, late events
- Detector logs: anomaly detection, z-scores, alerts fired
- Alert sink logs: batch writes, storage errors

## Project Structure

```
telemetry-pipeline/
├── cmd/server/           # Main entry point
├── internal/
│   ├── config/           # Configuration management
│   ├── ingestion/        # HTTP handlers, routing
│   ├── buffer/           # Redis Stream buffer implementation
│   ├── consumer/         # Worker pool, crash recovery
│   ├── aggregator/       # Windowed aggregation
│   ├── anomaly/          # Anomaly detection
│   ├── alert/            # Alert sink (Postgres)
│   └── observability/    # Tracing, metrics
├── tests/load/           # k6 load tests
├── scripts/              # Database initialization
├── docs/adr/             # Architecture Decision Records
├── docker-compose.yml    # Local development stack
├── Dockerfile            # Multi-stage build
├── prometheus.yml        # Prometheus config
├── otel-collector-config.yml
└── Makefile              # Common tasks
```

## CI/CD Pipeline

GitHub Actions workflow (`.github/workflows/ci.yml`):

1. **Lint & Test** — `gofmt`, `go vet`, `golangci-lint`, `go test -race`
2. **Security** — `govulncheck`, `trivy` (SARIF upload)
3. **Build** — Multi-stage Docker build
4. **Integration Test** — `docker compose up`, health/metrics verification, k6 load test
5. **Release** — Push to GHCR on main branch

## Architecture Decision Records

- [ADR-001: Redis Streams for Durable Buffering](docs/adr/ADR-001-redis-streams.md)
- [ADR-002: At-Least-Once Delivery](docs/adr/ADR-002-at-least-once.md)
- [ADR-003: Tumbling Window Aggregation](docs/adr/ADR-003-tumbling-windows.md)
- [ADR-004: At-Least-Once vs Exactly-Once](docs/adr/ADR-004-at-least-once-vs-exactly-once.md)

## Roadmap

- [ ] gRPC ingestion endpoint
- [ ] Exactly-once semantics with idempotent consumers
- [ ] Multi-tenant support
- [ ] Dynamic window sizing
- [ ] ML-based anomaly detection
- [ ] Webhook alert notifications
- [ ] Kubernetes deployment manifests

## License

MIT License — see [LICENSE](LICENSE) for details.