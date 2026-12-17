package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Metrics holds all Prometheus metrics for the telemetry pipeline.
type Metrics struct {
	// Ingestion metrics
	EventsIngestedTotal   *prometheus.CounterVec
	EventsRejectedTotal   *prometheus.CounterVec
	IngestRequestDuration *prometheus.HistogramVec
	IngestEventSize       prometheus.Histogram

	// Buffer metrics
	BufferPending     prometheus.Gauge
	BufferCapacity    prometheus.Gauge
	BufferUtilization *prometheus.GaugeVec

	// Consumer metrics
	EventsProcessedTotal      *prometheus.CounterVec
	EventsFailedTotal         *prometheus.CounterVec
	ConsumerBatchDuration     *prometheus.HistogramVec
	ConsumerProcessingLatency *prometheus.HistogramVec
	ConsumerRetriesTotal      *prometheus.CounterVec
	ConsumerInFlight          prometheus.Gauge

	// Aggregator metrics
	AggregatorWindowsEmittedTotal *prometheus.CounterVec
	AggregatorWindowsActive       prometheus.Gauge
	AggregatorEventsReceivedTotal *prometheus.CounterVec
	AggregatorWindowDuration      *prometheus.HistogramVec

	// Anomaly detector metrics
	AnomaliesDetectedTotal    *prometheus.CounterVec
	DetectorChecksTotal       *prometheus.CounterVec
	DetectorZScore            *prometheus.GaugeVec
	DetectorProcessingLatency *prometheus.HistogramVec

	// Alert sink metrics
	AlertsStoredTotal  *prometheus.CounterVec
	AlertsFailedTotal  *prometheus.CounterVec
	AlertBatchDuration *prometheus.HistogramVec
	AlertBatchSize     *prometheus.HistogramVec

	// System metrics
	GoInfo *prometheus.GaugeVec
}

// NewMetrics creates and registers all Prometheus metrics.
// If reg is nil, metrics are registered with the default gatherer.
func NewMetrics(reg *prometheus.Registry) *Metrics {
	var m *Metrics

	if reg != nil {
		// Use custom registry
		m = createMetricsWithRegistry(reg)
	} else {
		// Use default registry
		m = createMetricsWithRegistry(prometheus.DefaultRegisterer)
	}

	return m
}

// createMetricsWithRegistry creates all metrics using the provided registry.
func createMetricsWithRegistry(reg prometheus.Registerer) *Metrics {
	factory := promauto.With(reg)

	// Define common buckets
	latencyBuckets := []float64{.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10}
	sizeBuckets := prometheus.ExponentialBuckets(100, 2, 10)
	batchBuckets := []float64{1, 5, 10, 25, 50, 100, 250, 500, 1000}

	return &Metrics{
		// Ingestion metrics
		EventsIngestedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "events_ingested_total", Help: "Total number of events successfully ingested"},
			[]string{"service", "metric"},
		),
		EventsRejectedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "events_rejected_total", Help: "Total number of events rejected (backpressure, validation errors)"},
			[]string{"reason"},
		),
		IngestRequestDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "ingest_request_duration_seconds", Help: "Duration of ingest HTTP requests", Buckets: latencyBuckets},
			[]string{"status"},
		),
		IngestEventSize: factory.NewHistogram(
			prometheus.HistogramOpts{Name: "ingest_event_size_bytes", Help: "Size of ingested events in bytes", Buckets: sizeBuckets},
		),

		// Buffer metrics
		BufferPending: factory.NewGauge(
			prometheus.GaugeOpts{Name: "buffer_pending", Help: "Current number of pending events in buffer"},
		),
		BufferCapacity: factory.NewGauge(
			prometheus.GaugeOpts{Name: "buffer_capacity", Help: "Maximum buffer capacity"},
		),
		BufferUtilization: factory.NewGaugeVec(
			prometheus.GaugeOpts{Name: "buffer_utilization", Help: "Buffer utilization ratio (pending/capacity)"},
			[]string{"stream"},
		),

		// Consumer metrics
		EventsProcessedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "events_processed_total", Help: "Total number of events processed by consumers"},
			[]string{"status"},
		),
		EventsFailedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "events_failed_total", Help: "Total number of events that failed processing after all retries"},
			[]string{"error_type"},
		),
		ConsumerBatchDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "consumer_batch_duration_seconds", Help: "Duration of consumer batch processing", Buckets: latencyBuckets},
			[]string{"worker"},
		),
		ConsumerProcessingLatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "consumer_processing_latency_seconds", Help: "End-to-end latency from event ingestion to processing completion", Buckets: latencyBuckets},
			[]string{"service"},
		),
		ConsumerRetriesTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "consumer_retries_total", Help: "Total number of consumer retry attempts"},
			[]string{"attempt"},
		),
		ConsumerInFlight: factory.NewGauge(
			prometheus.GaugeOpts{Name: "consumer_in_flight", Help: "Number of events currently being processed"},
		),

		// Aggregator metrics
		AggregatorWindowsEmittedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "aggregator_windows_emitted_total", Help: "Total number of aggregation windows emitted"},
			[]string{"service", "metric"},
		),
		AggregatorWindowsActive: factory.NewGauge(
			prometheus.GaugeOpts{Name: "aggregator_windows_active", Help: "Number of currently open aggregation windows"},
		),
		AggregatorEventsReceivedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "aggregator_events_received_total", Help: "Total number of events received by aggregator"},
			[]string{"service", "metric"},
		),
		AggregatorWindowDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "aggregator_window_duration_seconds", Help: "Duration of aggregation window processing", Buckets: latencyBuckets},
			[]string{"service"},
		),

		// Anomaly detector metrics
		AnomaliesDetectedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "anomalies_detected_total", Help: "Total number of anomalies detected"},
			[]string{"service", "metric", "method"},
		),
		DetectorChecksTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "detector_checks_total", Help: "Total number of anomaly detection checks performed"},
			[]string{"result"},
		),
		DetectorZScore: factory.NewGaugeVec(
			prometheus.GaugeOpts{Name: "detector_z_score", Help: "Current z-score for service/metric"},
			[]string{"service", "metric"},
		),
		DetectorProcessingLatency: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "detector_processing_latency_seconds", Help: "Duration of anomaly detection processing", Buckets: latencyBuckets},
			[]string{"service"},
		),

		// Alert sink metrics
		AlertsStoredTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "alerts_stored_total", Help: "Total number of alerts stored in PostgreSQL"},
			[]string{"service", "metric"},
		),
		AlertsFailedTotal: factory.NewCounterVec(
			prometheus.CounterOpts{Name: "alerts_failed_total", Help: "Total number of alerts that failed to store"},
			[]string{"error_type"},
		),
		AlertBatchDuration: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "alert_batch_duration_seconds", Help: "Duration of alert batch writes to PostgreSQL", Buckets: latencyBuckets},
			[]string{},
		),
		AlertBatchSize: factory.NewHistogramVec(
			prometheus.HistogramOpts{Name: "alert_batch_size", Help: "Number of alerts in each batch write", Buckets: batchBuckets},
			[]string{},
		),

		// System metrics
		GoInfo: factory.NewGaugeVec(
			prometheus.GaugeOpts{Name: "go_info", Help: "Go runtime information"},
			[]string{"version"},
		),
	}
}

// RecordIngested records a successfully ingested event.
func (m *Metrics) RecordIngested(service, metric string) {
	m.EventsIngestedTotal.WithLabelValues(service, metric).Inc()
}

// RecordRejected records a rejected event.
func (m *Metrics) RecordRejected(reason string) {
	m.EventsRejectedTotal.WithLabelValues(reason).Inc()
}

// RecordIngestDuration records the duration of an ingest request.
func (m *Metrics) RecordIngestDuration(status string, durationSeconds float64) {
	m.IngestRequestDuration.WithLabelValues(status).Observe(durationSeconds)
}

// RecordEventSize records the size of an ingested event.
func (m *Metrics) RecordEventSize(sizeBytes float64) {
	m.IngestEventSize.Observe(sizeBytes)
}

// UpdateBufferPending updates the buffer pending gauge.
func (m *Metrics) UpdateBufferPending(pending int64) {
	m.BufferPending.Set(float64(pending))
}

// SetBufferCapacity sets the buffer capacity gauge.
func (m *Metrics) SetBufferCapacity(capacity int64) {
	m.BufferCapacity.Set(float64(capacity))
}

// UpdateBufferUtilization updates the buffer utilization ratio.
func (m *Metrics) UpdateBufferUtilization(stream string, utilization float64) {
	m.BufferUtilization.WithLabelValues(stream).Set(utilization)
}

// RecordProcessed records a processed event.
func (m *Metrics) RecordProcessed(status string) {
	m.EventsProcessedTotal.WithLabelValues(status).Inc()
}

// RecordFailed records a failed event.
func (m *Metrics) RecordFailed(errorType string) {
	m.EventsFailedTotal.WithLabelValues(errorType).Inc()
}

// RecordBatchDuration records a consumer batch processing duration.
func (m *Metrics) RecordBatchDuration(worker string, durationSeconds float64) {
	m.ConsumerBatchDuration.WithLabelValues(worker).Observe(durationSeconds)
}

// RecordProcessingLatency records end-to-end processing latency.
func (m *Metrics) RecordProcessingLatency(service string, durationSeconds float64) {
	m.ConsumerProcessingLatency.WithLabelValues(service).Observe(durationSeconds)
}

// RecordRetry records a retry attempt.
func (m *Metrics) RecordRetry(attempt int) {
	m.ConsumerRetriesTotal.WithLabelValues(string(rune('0' + attempt))).Inc()
}

// UpdateInFlight updates the in-flight gauge.
func (m *Metrics) UpdateInFlight(count int64) {
	m.ConsumerInFlight.Set(float64(count))
}

// RecordWindowEmitted records an emitted aggregation window.
func (m *Metrics) RecordWindowEmitted(service, metric string) {
	m.AggregatorWindowsEmittedTotal.WithLabelValues(service, metric).Inc()
}

// UpdateActiveWindows updates the active windows gauge.
func (m *Metrics) UpdateActiveWindows(count int) {
	m.AggregatorWindowsActive.Set(float64(count))
}

// RecordAggregatorEvent records an event received by the aggregator.
func (m *Metrics) RecordAggregatorEvent(service, metric string) {
	m.AggregatorEventsReceivedTotal.WithLabelValues(service, metric).Inc()
}

// RecordWindowDuration records aggregator window processing duration.
func (m *Metrics) RecordWindowDuration(service string, durationSeconds float64) {
	m.AggregatorWindowDuration.WithLabelValues(service).Observe(durationSeconds)
}

// RecordAnomaly records a detected anomaly.
func (m *Metrics) RecordAnomaly(service, metric, method string) {
	m.AnomaliesDetectedTotal.WithLabelValues(service, metric, method).Inc()
}

// RecordDetectorCheck records an anomaly detection check result.
func (m *Metrics) RecordDetectorCheck(result string) {
	m.DetectorChecksTotal.WithLabelValues(result).Inc()
}

// UpdateZScore updates the current z-score for a service/metric.
func (m *Metrics) UpdateZScore(service, metric string, zScore float64) {
	m.DetectorZScore.WithLabelValues(service, metric).Set(zScore)
}

// RecordDetectorLatency records anomaly detection processing latency.
func (m *Metrics) RecordDetectorLatency(service string, durationSeconds float64) {
	m.DetectorProcessingLatency.WithLabelValues(service).Observe(durationSeconds)
}

// RecordAlertStored records a stored alert.
func (m *Metrics) RecordAlertStored(service, metric string) {
	m.AlertsStoredTotal.WithLabelValues(service, metric).Inc()
}

// RecordAlertFailed records a failed alert storage.
func (m *Metrics) RecordAlertFailed(errorType string) {
	m.AlertsFailedTotal.WithLabelValues(errorType).Inc()
}

// RecordAlertBatchDuration records alert batch write duration.
func (m *Metrics) RecordAlertBatchDuration(durationSeconds float64) {
	m.AlertBatchDuration.WithLabelValues().Observe(durationSeconds)
}

// RecordAlertBatchSize records alert batch size.
func (m *Metrics) RecordAlertBatchSize(size float64) {
	m.AlertBatchSize.WithLabelValues().Observe(size)
}

// SetGoInfo sets the Go version info.
func (m *Metrics) SetGoInfo(version string) {
	m.GoInfo.WithLabelValues(version).Set(1)
}
