# Changelog - Telemetry Pipeline

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-12

### Added
- High-throughput ingestion API (`POST /ingest`) with JSON schema validation
- Redis Streams buffer with backpressure (429 at 80% capacity)
- In-memory buffer implementation for testing
- Worker pool consumer with configurable concurrency
- At-least-once delivery with XACK acknowledgment
- Crash recovery via XAUTOCLAIM on consumer restart
- Dead letter queue for repeatedly failing events
- Tumbling window aggregation (keyed by service+metric)
- Late-event grace buffer (allowed lateness)
- Anomaly detection: Z-score and EWMA methods
- Configurable alert thresholds and cooldown periods
- Alert sink: log-based + PostgreSQL batch storage
- OpenTelemetry tracing (OTLP gRPC/HTTP, W3C TraceContext)
- Prometheus metrics: ingestion, buffer, consumer, aggregator, detector, alerts
- k6 load test with SLO assertions (error rate < 1%, p95 < 500ms, throughput > 500 rps)
- ADR-004: At-least-once with idempotent processing chosen over exactly-once
- Comprehensive unit tests with idiomatic Go patterns

### Security
- Input validation on ingestion endpoint
- No secrets in code
- Dependency scanning with govulncheck + Trivy
- Buffer capacity limits prevent resource exhaustion

### Observability
- OpenTelemetry Go SDK with OTLP exporter
- Prometheus metrics at `/metrics`
- Health check at `/health`
- Structured logging with trace context
- W3C TraceContext propagation across all components

---

## [Unreleased]

### Planned
- Exactly-once semantics option with idempotent consumers
- Apache Kafka buffer alternative
- Horizontal pod autoscaler integration
- Multi-tenancy with namespace isolation
- Anomaly detection: Prophet, Isolation Forest
- Alert routing (PagerDuty, Slack, email)
- GraphQL API for querying aggregated metrics