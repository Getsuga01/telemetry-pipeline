# ADR-004: At-Least-Once vs Exactly-Once Delivery

**Status:** Accepted
**Date:** 2026-12-12
**Deciders:** Platform Engineering Team

## Context

The telemetry pipeline must guarantee that no telemetry events are lost during ingestion, processing, and alerting. The system uses Redis Streams as a durable buffer between the ingestion API and worker pool consumers. We need to decide on the delivery semantics:

- **At-least-once**: Events may be processed multiple times but are never lost. Requires idempotent processing or deduplication downstream.
- **Exactly-once**: Each event is processed exactly one time. Requires distributed transactions or idempotent consumers with deduplication keys.

## Decision

**We choose at-least-once delivery with idempotent processing.**

### Rationale

1. **Simplicity**: At-least-once is natively supported by Redis Streams via consumer groups and `XACK`/`XAUTOCLAIM`. Exactly-once requires additional infrastructure (distributed transactions, two-phase commit, or external deduplication store).

2. **Performance**: At-least-once adds minimal latency. Exactly-once coordination overhead would reduce throughput significantly.

3. **Telemetry Use Case**: Telemetry data (metrics, logs, traces) is inherently tolerant to occasional duplicates. Duplicate metrics can be handled by:
   - Using `(trace_id, service, metric, timestamp)` as a composite deduplication key
   - Aggregating with `max()` or `last()` instead of `sum()` for gauge-like metrics
   - Windowed aggregation naturally deduplicates within time windows

4. **Recovery Model**: Redis Streams `XAUTOCLAIM` on consumer restart provides automatic crash recovery for unacknowledged messages, implementing at-least-once semantics without additional code.

5. **Industry Precedent**: Kafka, Pulsar, and cloud pub/sub systems default to at-least-once; exactly-once is opt-in and rarely used for telemetry.

## Consequences

### Positive
- Lower latency and higher throughput
- Simpler implementation and debugging
- Natural fit for Redis Streams consumer group semantics
- Automatic crash recovery via `XAUTOCLAIM`

### Negative
- Downstream components (aggregator, anomaly detector, alert sink) must handle duplicates
- Requires careful design of deduplication keys
- Anomaly detection may fire duplicate alerts for the same event (mitigated by alert deduplication window)

## Implementation

1. **Ingestion**: Assign `trace_id` (client-provided or generated) as the Redis Stream message ID prefix for ordering
2. **Consumer**: Process batch → acknowledge with `XACK` only after successful forwarding to aggregator
3. **Aggregator**: Use `(trace_id, service, metric, window)` as deduplication key; ignore duplicates within grace period
4. **Alert Sink**: Deduplicate alerts by `(service, metric, window, anomaly_hash)` with 5-minute suppression window

## Alternatives Considered

### Exactly-Once with Transactional Outbox
- Use PostgreSQL transactional outbox pattern
- Adds write latency, complexity, and coupling to PostgreSQL

### Exactly-Once with Idempotent Consumer Keys
- Requires external deduplication store (Redis SET with TTL)
- Additional infrastructure and latency

### At-Most-Once (Fire-and-Forget)
- Unacceptable for telemetry — data loss during crashes or backpressure

## References

- [Redis Streams Consumer Groups](https://redis.io/docs/latest/develop/data-types/streams/consumer-groups/)
- [Kafka Delivery Semantics](https://kafka.apache.org/documentation/#semantics)
- [Building Reliable Systems with At-Least-Once Delivery](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)