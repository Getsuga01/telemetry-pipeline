package consumer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"go.opentelemetry.io/otel/trace"
)

// WorkerPoolConfig holds configuration for the worker pool.
type WorkerPoolConfig struct {
	// Buffer is the event buffer to consume from.
	Buffer buffer.Buffer
	// AggregatorChan is the channel to forward processed events to.
	AggregatorChan AggregatorChannel
	// WorkerCount is the number of worker goroutines.
	WorkerCount int
	// BatchSize is the maximum number of events to process in a single batch.
	BatchSize int
	// BatchTimeout is the maximum time to wait for a full batch before processing.
	BatchTimeout time.Duration
	// ProcessingTimeout is the maximum time allowed for processing a single batch.
	ProcessingTimeout time.Duration
	// MaxRetries is the maximum number of retry attempts for failed events.
	MaxRetries int
	// RecoveryHandler handles events that exceed max retries (dead letter).
	RecoveryHandler RecoveryHandler
	// Metrics is the observability metrics instance.
	Metrics *observability.Metrics
	// Tracer is the observability tracer instance.
	Tracer *observability.Tracer
}

// WorkerPool manages a pool of workers that consume events from a buffer.
type WorkerPool struct {
	config      WorkerPoolConfig
	workers     []*worker
	wg          sync.WaitGroup
	stopCh      chan struct{}
	forceStopCh chan struct{} // For crash simulation - stops without waiting
	stopped     atomic.Bool
	started     atomic.Bool
	inFlight    atomic.Int64 // Number of events currently being processed
	mu          sync.Mutex
}

// worker represents a single worker goroutine.
type worker struct {
	id       int
	pool     *WorkerPool
	stopCh   chan struct{}
	active   atomic.Bool
	eventsCh chan []events.Event
}

// NewWorkerPool creates a new worker pool with the given configuration.
func NewWorkerPool(config WorkerPoolConfig) (*WorkerPool, error) {
	if config.Buffer == nil {
		return nil, ErrNilBuffer
	}
	if config.AggregatorChan == nil {
		return nil, ErrNilAggregatorChannel
	}
	if config.WorkerCount <= 0 {
		config.WorkerCount = 1
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 100
	}
	if config.BatchTimeout <= 0 {
		config.BatchTimeout = 100 * time.Millisecond
	}
	if config.ProcessingTimeout <= 0 {
		config.ProcessingTimeout = 30 * time.Second
	}
	if config.MaxRetries < 0 {
		config.MaxRetries = 3
	}

	wp := &WorkerPool{
		config:      config,
		workers:     make([]*worker, config.WorkerCount),
		stopCh:      make(chan struct{}),
		forceStopCh: make(chan struct{}),
	}

	for i := 0; i < config.WorkerCount; i++ {
		wp.workers[i] = &worker{
			id:       i,
			pool:     wp,
			stopCh:   make(chan struct{}),
			eventsCh: make(chan []events.Event, 1),
		}
	}

	return wp, nil
}

// SetMetrics sets the observability metrics for the worker pool.
func (wp *WorkerPool) SetMetrics(m *observability.Metrics) {
	wp.config.Metrics = m
}

// SetTracer sets the observability tracer for the worker pool.
func (wp *WorkerPool) SetTracer(t *observability.Tracer) {
	wp.config.Tracer = t
}

// Start begins processing events from the buffer.
func (wp *WorkerPool) Start(ctx context.Context) error {
	if !wp.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	wp.wg.Add(len(wp.workers))
	for _, w := range wp.workers {
		go w.run(ctx)
	}

	// Start the dispatcher that reads from buffer and distributes to workers
	go wp.dispatch(ctx)

	return nil
}

// Stop gracefully shuts down the worker pool, waiting for in-flight work.
func (wp *WorkerPool) Stop() {
	if !wp.stopped.CompareAndSwap(false, true) {
		return
	}

	close(wp.stopCh)
	wp.wg.Wait()

	// Worker channels are closed by dispatch's defer
}

// ForceStop immediately stops the worker pool without waiting for in-flight work.
// Used for crash simulation.
func (wp *WorkerPool) ForceStop() {
	if !wp.stopped.CompareAndSwap(false, true) {
		return
	}

	close(wp.stopCh)
	close(wp.forceStopCh)
	// Don't wait - simulate crash
}

// InFlightCount returns the number of events currently being processed.
func (wp *WorkerPool) InFlightCount() int64 {
	return wp.inFlight.Load()
}

// dispatch reads from buffer and distributes batches to workers.
func (wp *WorkerPool) dispatch(ctx context.Context) {
	defer func() {
		// Signal all workers to stop by closing their channels
		for _, w := range wp.workers {
			close(w.eventsCh)
		}
	}()

	ticker := time.NewTicker(wp.config.BatchTimeout)
	defer ticker.Stop()

	nextWorker := 0
	for {
		select {
		case <-wp.stopCh:
			return
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Try to dequeue events
			batch, err := wp.config.Buffer.Dequeue(ctx, wp.config.BatchSize)
			if err != nil {
				// Log error but continue
				continue
			}
			if len(batch) == 0 {
				continue
			}

			// Send batch to a worker (round-robin)
			workerIdx := nextWorker
			nextWorker = (nextWorker + 1) % len(wp.workers)
			select {
			case wp.workers[workerIdx].eventsCh <- batch:
			case <-wp.stopCh:
				// Re-queue the batch if we're stopping
				for _, e := range batch {
					_ = wp.config.Buffer.Enqueue(ctx, e)
				}
				return
			case <-ctx.Done():
				for _, e := range batch {
					_ = wp.config.Buffer.Enqueue(ctx, e)
				}
				return
			}
		}
	}
}

// run is the main loop for a worker.
func (w *worker) run(ctx context.Context) {
	defer w.pool.wg.Done()

	for {
		select {
		case <-w.stopCh:
			return
		case <-ctx.Done():
			return
		case batch, ok := <-w.eventsCh:
			if !ok {
				return // Channel closed
			}
			w.active.Store(true)
			// Track in-flight events
			w.pool.inFlight.Add(int64(len(batch)))
			if w.pool.config.Metrics != nil {
				w.pool.config.Metrics.UpdateInFlight(w.pool.inFlight.Load())
			}
			w.processBatch(ctx, batch)
			w.pool.inFlight.Add(-int64(len(batch)))
			if w.pool.config.Metrics != nil {
				w.pool.config.Metrics.UpdateInFlight(w.pool.inFlight.Load())
			}
			w.active.Store(false)
		}
	}
}

// processBatch processes a batch of events with retry logic.
func (w *worker) processBatch(ctx context.Context, batch []events.Event) {
	// Start trace span for batch processing
	var processingCtx context.Context
	var cancel context.CancelFunc
	var span trace.Span
	if w.pool.config.Tracer != nil && w.pool.config.Tracer.Enabled {
		processingCtx, span = w.pool.config.Tracer.StartSpanWithAttributes(ctx, "consumer.process_batch",
			observability.IntAttribute("batch_size", len(batch)),
			observability.StringAttribute("worker_id", string(rune('0'+w.id))),
		)
		// Apply timeout to the traced context
		processingCtx, cancel = context.WithTimeout(processingCtx, w.pool.config.ProcessingTimeout)
		defer cancel()
		defer span.End()
	} else {
		processingCtx, cancel = context.WithTimeout(ctx, w.pool.config.ProcessingTimeout)
		defer cancel()
	}

	batchStartTime := time.Now()

	// Try to process the batch
	err := w.processWithRetry(processingCtx, batch)
	if err != nil {
		// All retries exhausted - send to dead letter queue
		if w.pool.config.Metrics != nil {
			w.pool.config.Metrics.RecordProcessed("failed")
			w.pool.config.Metrics.RecordFailed("max_retries_exceeded")
		}
		if w.pool.config.RecoveryHandler != nil {
			for _, e := range batch {
				_ = w.pool.config.RecoveryHandler.HandleFailedEvent(ctx, e, err)
			}
		}
		// Don't ack - let them be reclaimed on restart
		if w.pool.config.Tracer != nil {
			observability.RecordError(processingCtx, err)
		}
		return
	}

	// Success - acknowledge all events in batch
	ids := make([]string, len(batch))
	for i, e := range batch {
		ids[i] = e.ID
	}
	_ = w.pool.config.Buffer.Ack(processingCtx, ids)

	// Record metrics
	if w.pool.config.Metrics != nil {
		w.pool.config.Metrics.RecordProcessed("success")
		duration := time.Since(batchStartTime).Seconds()
		w.pool.config.Metrics.RecordBatchDuration(string(rune('0'+w.id)), duration)

		// Record per-event processing latency (ingestion to processing complete)
		for _, e := range batch {
			if e.Timestamp > 0 {
				latency := time.Since(time.UnixMilli(e.Timestamp)).Seconds()
				w.pool.config.Metrics.RecordProcessingLatency(e.Service, latency)
			}
		}
	}

	if w.pool.config.Tracer != nil {
		observability.SetAttributes(processingCtx,
			observability.StringAttribute("status", "success"),
			observability.Float64Attribute("duration_seconds", time.Since(batchStartTime).Seconds()),
		)
	}
}

// processWithRetry attempts to process a batch with retries.
func (w *worker) processWithRetry(ctx context.Context, batch []events.Event) error {
	var lastErr error

	for attempt := 0; attempt <= w.pool.config.MaxRetries; attempt++ {
		if attempt > 0 {
			// Exponential backoff
			backoff := time.Duration(attempt*attempt) * 100 * time.Millisecond
			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return ctx.Err()
			case <-w.stopCh:
				return context.Canceled
			}

			// Record retry metric
			if w.pool.config.Metrics != nil {
				w.pool.config.Metrics.RecordRetry(attempt)
			}
			if w.pool.config.Tracer != nil {
				observability.AddEvent(ctx, "retry_attempt",
					observability.IntAttribute("attempt", attempt),
				)
			}
		}

		err := w.processBatchOnce(ctx, batch)
		if err == nil {
			return nil // Success
		}

		lastErr = err

		// Check if context cancelled
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}

	return lastErr
}

// processBatchOnce processes a batch once (single attempt).
func (w *worker) processBatchOnce(ctx context.Context, batch []events.Event) error {
	for _, e := range batch {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-w.stopCh:
			return context.Canceled
		default:
			// Start span for individual event processing
			eventCtx := ctx
			var span trace.Span
			if w.pool.config.Tracer != nil && w.pool.config.Tracer.Enabled {
				eventCtx, span = w.pool.config.Tracer.StartSpanWithAttributes(ctx, "consumer.process_event",
					observability.StringAttribute("trace_id", e.TraceID),
					observability.StringAttribute("service", e.Service),
					observability.StringAttribute("metric", e.Metric),
				)
				defer span.End()
			}

			err := w.pool.config.AggregatorChan.Send(eventCtx, e)
			if err != nil {
				if w.pool.config.Tracer != nil && w.pool.config.Tracer.Enabled {
					observability.RecordError(eventCtx, err)
				}
				return err
			}
		}
	}
	return nil
}

// WorkerPool errors
var (
	ErrNilBuffer            = &ConsumerError{Msg: "buffer is nil"}
	ErrNilAggregatorChannel = &ConsumerError{Msg: "aggregator channel is nil"}
	ErrAlreadyStarted       = &ConsumerError{Msg: "worker pool already started"}
	ErrWorkerPoolNotStarted = &ConsumerError{Msg: "worker pool not started"}
)

// ConsumerError represents an error in the consumer package.
type ConsumerError struct {
	Msg string
}

func (e *ConsumerError) Error() string {
	return e.Msg
}
