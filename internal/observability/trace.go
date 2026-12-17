package observability

import (
	"context"
	"fmt"
	"log"
	"net/http"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"
)

// TracerConfig holds configuration for the OpenTelemetry tracer.
type TracerConfig struct {
	// Enabled controls whether tracing is enabled.
	Enabled bool
	// ServiceName is the service name for traces.
	ServiceName string
	// Endpoint is the OTLP endpoint (gRPC or HTTP).
	Endpoint string
	// Insecure disables TLS for the OTLP connection.
	Insecure bool
	// SamplingRate is the trace sampling rate (0.0 to 1.0).
	SamplingRate float64
}

// DefaultTracerConfig returns a default configuration.
func DefaultTracerConfig() TracerConfig {
	return TracerConfig{
		Enabled:      true,
		ServiceName:  "telemetry-pipeline",
		Endpoint:     "http://localhost:4317",
		Insecure:     true,
		SamplingRate: 1.0,
	}
}

// Tracer wraps the OpenTelemetry tracer provider and provides
// convenient methods for starting spans with trace context propagation.
type Tracer struct {
	provider *sdktrace.TracerProvider
	tracer   trace.Tracer
	Enabled  bool
}

// NewTracer creates a new OpenTelemetry tracer with OTLP exporter.
func NewTracer(config TracerConfig) (*Tracer, error) {
	if !config.Enabled {
		log.Println("OpenTelemetry tracing disabled")
		return &Tracer{Enabled: false}, nil
	}

	if config.ServiceName == "" {
		config.ServiceName = "telemetry-pipeline"
	}
	if config.SamplingRate <= 0 {
		config.SamplingRate = 1.0
	}
	if config.SamplingRate > 1.0 {
		config.SamplingRate = 1.0
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Create OTLP exporter (try gRPC first, fall back to HTTP)
	var exporter sdktrace.SpanExporter
	var err error

	if config.Insecure {
		// Try gRPC first
		exporter, err = otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(config.Endpoint),
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			// Fall back to HTTP
			log.Printf("gRPC exporter failed, falling back to HTTP: %v", err)
			exporter, err = otlptracehttp.New(ctx,
				otlptracehttp.WithEndpoint(config.Endpoint),
				otlptracehttp.WithInsecure(),
			)
		}
	} else {
		exporter, err = otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(config.Endpoint),
		)
		if err != nil {
			exporter, err = otlptracehttp.New(ctx,
				otlptracehttp.WithEndpoint(config.Endpoint),
			)
		}
	}

	if err != nil {
		return nil, fmt.Errorf("failed to create OTLP exporter: %w", err)
	}

	// Create resource with service name
	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceName(config.ServiceName),
			semconv.ServiceVersion("1.0.0"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create resource: %w", err)
	}

	// Create tracer provider with batch span processor
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(config.SamplingRate))),
	)

	// Set global tracer provider
	otel.SetTracerProvider(tp)

	// Set global propagator for W3C trace context propagation
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	tracer := tp.Tracer(config.ServiceName)

	log.Printf("OpenTelemetry tracer initialized: service=%s, endpoint=%s", config.ServiceName, config.Endpoint)

	return &Tracer{
		provider: tp,
		tracer:   tracer,
		Enabled:  true,
	}, nil
}

// Shutdown gracefully shuts down the tracer provider.
func (t *Tracer) Shutdown(ctx context.Context) error {
	if t.provider != nil {
		return t.provider.Shutdown(ctx)
	}
	return nil
}

// StartSpan starts a new span with the given name and options.
// Returns the span and a context with the span injected.
func (t *Tracer) StartSpan(ctx context.Context, name string, opts ...trace.SpanStartOption) (context.Context, trace.Span) {
	if !t.Enabled || t.tracer == nil {
		// Return a no-op span if tracing is disabled
		return ctx, trace.SpanFromContext(ctx)
	}
	return t.tracer.Start(ctx, name, opts...)
}

// StartSpanWithAttributes starts a new span with attributes.
func (t *Tracer) StartSpanWithAttributes(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, trace.Span) {
	if !t.Enabled || t.tracer == nil {
		return ctx, trace.SpanFromContext(ctx)
	}
	return t.tracer.Start(ctx, name, trace.WithAttributes(attrs...))
}

// Inject injects the trace context into a carrier for propagation.
func (t *Tracer) Inject(ctx context.Context, carrier propagation.TextMapCarrier) {
	if !t.Enabled {
		return
	}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
}

// Extract extracts the trace context from a carrier.
func (t *Tracer) Extract(ctx context.Context, carrier propagation.TextMapCarrier) context.Context {
	if !t.Enabled {
		return ctx
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// GetTracer returns the underlying OpenTelemetry tracer.
func (t *Tracer) GetTracer() trace.Tracer {
	if !t.Enabled {
		return otel.Tracer("noop")
	}
	return t.tracer
}

// SpanFromContext returns the span from the context.
func SpanFromContext(ctx context.Context) trace.Span {
	return trace.SpanFromContext(ctx)
}

// AddEvent adds an event to the current span.
func AddEvent(ctx context.Context, name string, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		span.AddEvent(name, trace.WithAttributes(attrs...))
	}
}

// RecordError records an error on the current span.
func RecordError(ctx context.Context, err error, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() && err != nil {
		span.RecordError(err, trace.WithAttributes(attrs...))
	}
}

// SetAttributes sets attributes on the current span.
func SetAttributes(ctx context.Context, attrs ...attribute.KeyValue) {
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		span.SetAttributes(attrs...)
	}
}

// TraceID returns the trace ID from the context as a string.
func TraceID(ctx context.Context) string {
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		return span.SpanContext().TraceID().String()
	}
	return ""
}

// SpanID returns the span ID from the context as a string.
func SpanID(ctx context.Context) string {
	span := trace.SpanFromContext(ctx)
	if span.SpanContext().IsValid() {
		return span.SpanContext().SpanID().String()
	}
	return ""
}

// StringAttribute creates a string attribute for tracing.
func StringAttribute(key, value string) attribute.KeyValue {
	return attribute.String(key, value)
}

// Float64Attribute creates a float64 attribute for tracing.
func Float64Attribute(key string, value float64) attribute.KeyValue {
	return attribute.Float64(key, value)
}

// IntAttribute creates an int attribute for tracing.
func IntAttribute(key string, value int) attribute.KeyValue {
	return attribute.Int(key, value)
}

// BoolAttribute creates a bool attribute for tracing.
func BoolAttribute(key string, value bool) attribute.KeyValue {
	return attribute.Bool(key, value)
}

// HTTPMiddleware creates an HTTP middleware that extracts trace context
// from incoming requests and starts a span for the request.
func (t *Tracer) HTTPMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !t.Enabled {
			next.ServeHTTP(w, r)
			return
		}

		// Extract trace context from incoming request
		ctx := t.Extract(r.Context(), propagation.HeaderCarrier(r.Header))

		// Start a new span for the HTTP request
		ctx, span := t.StartSpan(ctx, fmt.Sprintf("%s %s", r.Method, r.URL.Path),
			trace.WithAttributes(
				attribute.String("http.method", r.Method),
				attribute.String("http.url", r.URL.String()),
				attribute.String("http.scheme", r.URL.Scheme),
				attribute.String("net.host.name", r.Host),
			),
		)
		defer span.End()

		// Wrap response writer to capture status code
		wrapped := &responseWriter{ResponseWriter: w, statusCode: http.StatusOK}

		// Call next handler with trace context
		next.ServeHTTP(wrapped, r.WithContext(ctx))

		// Record response status
		span.SetAttributes(attribute.Int("http.status_code", wrapped.statusCode))
		if wrapped.statusCode >= 400 {
			span.SetAttributes(attribute.Bool("error", true))
		}
	})
}

// responseWriter wraps http.ResponseWriter to capture status code.
type responseWriter struct {
	http.ResponseWriter
	statusCode int
}

func (rw *responseWriter) WriteHeader(code int) {
	rw.statusCode = code
	rw.ResponseWriter.WriteHeader(code)
}
