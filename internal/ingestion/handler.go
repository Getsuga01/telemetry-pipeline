package ingestion

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"go.opentelemetry.io/otel/trace"
)

// IngestHandlerConfig holds configuration for the ingest handler.
type IngestHandlerConfig struct {
	// BackpressureThreshold is the fraction of buffer capacity (0.0-1.0) at which to start returning 429.
	// Default: 0.8 (80%)
	BackpressureThreshold float64
}

// IngestHandler handles POST /ingest requests with backpressure.
type IngestHandler struct {
	buffer            buffer.Buffer
	config            IngestHandlerConfig
	backpressureLimit int64
	metrics           *observability.Metrics
	tracer            *observability.Tracer
}

// NewIngestHandler creates a new ingest handler.
func NewIngestHandler(buf buffer.Buffer, config IngestHandlerConfig) *IngestHandler {
	if config.BackpressureThreshold <= 0 {
		config.BackpressureThreshold = 0.8
	}
	if config.BackpressureThreshold > 1.0 {
		config.BackpressureThreshold = 1.0
	}

	return &IngestHandler{
		buffer: buf,
		config: config,
	}
}

// SetMetrics sets the observability metrics for the handler.
func (h *IngestHandler) SetMetrics(m *observability.Metrics) {
	h.metrics = m
}

// SetTracer sets the observability tracer for the handler.
func (h *IngestHandler) SetTracer(t *observability.Tracer) {
	h.tracer = t
}

// ServeHTTP handles the HTTP request for ingestion.
func (h *IngestHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	startTime := time.Now()

	// Start trace span if tracer is available
	var span trace.Span
	if h.tracer != nil && h.tracer.Enabled {
		ctx, span = h.tracer.StartSpanWithAttributes(ctx, "ingest",
			observability.StringAttribute("http.method", r.Method),
			observability.StringAttribute("http.path", r.URL.Path),
		)
		defer span.End()
	}

	// Update buffer pending metric
	pending := int64(0)
	if h.buffer != nil {
		pending = h.buffer.Pending()
	}
	if h.metrics != nil {
		h.metrics.UpdateBufferPending(pending)
	}

	// Check backpressure
	if h.shouldApplyBackpressure(pending) {
		if h.metrics != nil {
			h.metrics.RecordRejected("backpressure")
			h.metrics.RecordIngestDuration("429", time.Since(startTime).Seconds())
		}
		if h.tracer != nil {
			observability.RecordError(ctx, buffer.ErrBufferFull)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":"buffer near capacity, try again later"}`))
		return
	}

	// Only accept POST
	if r.Method != http.MethodPost {
		if h.metrics != nil {
			h.metrics.RecordRejected("method_not_allowed")
			h.metrics.RecordIngestDuration("405", time.Since(startTime).Seconds())
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusMethodNotAllowed)
		_, _ = w.Write([]byte(`{"error":"method not allowed"}`))
		return
	}

	// Parse JSON body
	var event events.Event
	if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
		if h.metrics != nil {
			h.metrics.RecordRejected("validation")
			h.metrics.RecordIngestDuration("400", time.Since(startTime).Seconds())
		}
		if h.tracer != nil {
			observability.RecordError(ctx, err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"invalid JSON payload"}`))
		return
	}

	// Validate event
	if err := event.Validate(); err != nil {
		if h.metrics != nil {
			h.metrics.RecordRejected("validation")
			h.metrics.RecordIngestDuration("400", time.Since(startTime).Seconds())
		}
		if h.tracer != nil {
			observability.RecordError(ctx, err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"error":"` + err.Error() + `"}`))
		return
	}

	// Record event size
	eventBytes, _ := json.Marshal(event)
	if h.metrics != nil {
		h.metrics.RecordEventSize(float64(len(eventBytes)))
	}

	// Convert to non-pointer value for storage
	storageEvent := event
	if storageEvent.Value != nil {
		v := *storageEvent.Value
		storageEvent.Value = &v
	}

	// Add trace context to event if available
	if h.tracer != nil && h.tracer.Enabled {
		storageEvent.TraceID = observability.TraceID(ctx)
		if storageEvent.TraceID == "" {
			storageEvent.TraceID = event.TraceID // Use client-provided trace ID
		}
	}

	// Enqueue event
	if h.buffer != nil {
		if err := h.buffer.Enqueue(ctx, storageEvent); err != nil {
			if err == buffer.ErrBufferFull {
				if h.metrics != nil {
					h.metrics.RecordRejected("backpressure")
					h.metrics.RecordIngestDuration("429", time.Since(startTime).Seconds())
				}
				if h.tracer != nil {
					observability.RecordError(ctx, err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(`{"error":"buffer full"}`))
				return
			}
			if h.metrics != nil {
				h.metrics.RecordRejected("internal_error")
				h.metrics.RecordIngestDuration("500", time.Since(startTime).Seconds())
			}
			if h.tracer != nil {
				observability.RecordError(ctx, err)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":"internal server error"}`))
			return
		}
	}

	// Success
	if h.metrics != nil {
		h.metrics.RecordIngested(event.Service, event.Metric)
		h.metrics.RecordIngestDuration("202", time.Since(startTime).Seconds())
	}
	if h.tracer != nil && h.tracer.Enabled {
		observability.SetAttributes(ctx,
			observability.StringAttribute("service", event.Service),
			observability.StringAttribute("metric", event.Metric),
			observability.Float64Attribute("value", event.GetValue()),
		)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"status":"accepted"}`))
}

// shouldApplyBackpressure checks if we should return 429 based on buffer capacity.
func (h *IngestHandler) shouldApplyBackpressure(pending int64) bool {
	return pending >= h.backpressureLimit
}

// SetBackpressureLimit sets the pending count at which to apply backpressure.
// This is called during initialization when buffer capacity is known.
func (h *IngestHandler) SetBackpressureLimit(limit int64) {
	h.backpressureLimit = int64(float64(limit) * h.config.BackpressureThreshold)
}

// HealthHandler handles GET /health requests.
func HealthHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"healthy","timestamp":` + time.Now().Format(time.RFC3339) + `}`))
}
