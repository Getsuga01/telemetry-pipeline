package ingestion

import (
	"net/http"

	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRouter creates an HTTP handler with all ingestion routes.
func NewRouter(handler *IngestHandler) http.Handler {
	mux := http.NewServeMux()

	// Ingestion endpoint
	mux.Handle("/ingest", handler)

	// Health check endpoint
	mux.HandleFunc("/health", HealthHandler)

	// Prometheus metrics endpoint
	mux.Handle("/metrics", promhttp.HandlerFor(
		prometheus.DefaultGatherer,
		promhttp.HandlerOpts{},
	))

	return mux
}

// NewRouterWithRegistry creates a router with a custom Prometheus registry.
func NewRouterWithRegistry(handler *IngestHandler, reg *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()

	mux.Handle("/ingest", handler)
	mux.HandleFunc("/health", HealthHandler)
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	return mux
}

// NewRouterWithObservability creates a router with observability middleware.
func NewRouterWithObservability(handler *IngestHandler, tracer *observability.Tracer, reg *prometheus.Registry) http.Handler {
	mux := http.NewServeMux()

	// Wrap handler with tracing middleware if tracer is available
	var ingestHandler http.Handler = handler
	if tracer != nil && tracer.Enabled {
		ingestHandler = tracer.HTTPMiddleware(handler)
	}

	mux.Handle("/ingest", ingestHandler)
	mux.HandleFunc("/health", HealthHandler)
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))

	return mux
}
