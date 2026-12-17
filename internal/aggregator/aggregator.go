package aggregator

import (
	"context"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"go.opentelemetry.io/otel/trace"
)

// AggregatorConfig holds configuration for the aggregator.
type AggregatorConfig struct {
	// WindowSize is the duration of each tumbling window.
	WindowSize time.Duration
	// GracePeriod is the additional time to accept late events for a window.
	GracePeriod time.Duration
	// FlushInterval is how often to check for and emit closed windows.
	FlushInterval time.Duration
	// OutputBuffer is the buffer size for the output channel.
	OutputBuffer int
	// Metrics is the observability metrics instance.
	Metrics *observability.Metrics
	// Tracer is the observability tracer instance.
	Tracer *observability.Tracer
}

// DefaultAggregatorConfig returns a default configuration.
func DefaultAggregatorConfig() AggregatorConfig {
	return AggregatorConfig{
		WindowSize:    1 * time.Second,
		GracePeriod:   500 * time.Millisecond,
		FlushInterval: 100 * time.Millisecond,
		OutputBuffer:  1000,
	}
}

// Aggregator consumes events and produces windowed aggregations.
type Aggregator struct {
	config      AggregatorConfig
	windowMgr   *WindowManager
	outputCh    chan *WindowResult
	flushTicker *time.Ticker
	stopCh      chan struct{}
	wg          sync.WaitGroup
	started     bool
	mu          sync.Mutex
}

// NewAggregator creates a new aggregator with the given configuration.
func NewAggregator(config AggregatorConfig) *Aggregator {
	if config.WindowSize <= 0 {
		config.WindowSize = 1 * time.Second
	}
	if config.GracePeriod < 0 {
		config.GracePeriod = 500 * time.Millisecond
	}
	if config.FlushInterval <= 0 {
		config.FlushInterval = 100 * time.Millisecond
	}
	if config.OutputBuffer <= 0 {
		config.OutputBuffer = 1000
	}

	return &Aggregator{
		config:    config,
		windowMgr: NewWindowManager(config.WindowSize, config.GracePeriod),
		outputCh:  make(chan *WindowResult, config.OutputBuffer),
		stopCh:    make(chan struct{}),
	}
}

// SetOutput sets the output channel for window results.
func (a *Aggregator) SetOutput(ch chan *WindowResult) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.outputCh = ch
}

// Start begins the aggregator's flush loop.
func (a *Aggregator) Start(ctx context.Context) error {
	a.mu.Lock()
	defer a.mu.Unlock()

	if a.started {
		return nil // Already started
	}

	a.started = true
	a.flushTicker = time.NewTicker(a.config.FlushInterval)

	a.wg.Add(1)
	go a.flushLoop(ctx)

	return nil
}

// Stop gracefully stops the aggregator, emitting any remaining open windows.
func (a *Aggregator) Stop() {
	a.mu.Lock()
	if !a.started {
		a.mu.Unlock()
		return
	}
	a.started = false
	close(a.stopCh)
	if a.flushTicker != nil {
		a.flushTicker.Stop()
	}
	a.mu.Unlock()

	a.wg.Wait()

	// Emit any remaining open windows
	results := a.windowMgr.CloseExpiredWindows()
	for _, r := range results {
		select {
		case a.outputCh <- r:
		default:
			// Channel full or closed, drop
		}
	}

	close(a.outputCh)
}

// Process processes a single event, adding it to the appropriate window.
func (a *Aggregator) Process(ctx context.Context, event events.Event) error {
	if event.Value == nil {
		return nil // Skip events with nil value
	}

	// Start trace span for event processing
	var span trace.Span
	if a.config.Tracer != nil && a.config.Tracer.Enabled {
		ctx, span = a.config.Tracer.StartSpanWithAttributes(ctx, "aggregator.process_event",
			observability.StringAttribute("trace_id", event.TraceID),
			observability.StringAttribute("service", event.Service),
			observability.StringAttribute("metric", event.Metric),
			observability.Float64Attribute("value", *event.Value),
		)
		defer span.End()
	}

	key := WindowKey{
		Service: event.Service,
		Metric:  event.Metric,
	}

	wa := a.windowMgr.GetWindow(key, event.Timestamp)
	if wa != nil {
		wa.Add(*event.Value)
	}

	// Record metrics
	if a.config.Metrics != nil {
		a.config.Metrics.RecordAggregatorEvent(event.Service, event.Metric)
	}

	return nil
}

// flushLoop periodically checks for and emits closed windows.
func (a *Aggregator) flushLoop(ctx context.Context) {
	defer a.wg.Done()

	for {
		select {
		case <-a.stopCh:
			return
		case <-ctx.Done():
			return
		case <-a.flushTicker.C:
			flushStartTime := time.Now()
			results := a.windowMgr.CloseExpiredWindows()
			for _, r := range results {
				select {
				case a.outputCh <- r:
					// Record metrics for emitted window
					if a.config.Metrics != nil {
						a.config.Metrics.RecordWindowEmitted(r.Key.Service, r.Key.Metric)
						a.config.Metrics.RecordWindowDuration(r.Key.Service, time.Since(flushStartTime).Seconds())
					}
					// Trace context for window emission
					if a.config.Tracer != nil && a.config.Tracer.Enabled {
						// The window result will be processed by detector downstream
						_ = r // Window result emitted
					}
				case <-a.stopCh:
					return
				case <-ctx.Done():
					return
				}
			}

			// Update active windows gauge
			if a.config.Metrics != nil {
				a.config.Metrics.UpdateActiveWindows(a.windowMgr.GetOpenWindowCount())
			}
		}
	}
}

// Output returns the output channel for reading window results.
func (a *Aggregator) Output() <-chan *WindowResult {
	return a.outputCh
}

// GetOpenWindowCount returns the number of currently open windows.
func (a *Aggregator) GetOpenWindowCount() int {
	return a.windowMgr.GetOpenWindowCount()
}
