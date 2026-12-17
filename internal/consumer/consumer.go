package consumer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
)

// AggregatorChannel defines the interface for sending processed events to the aggregator.
type AggregatorChannel interface {
	Send(ctx context.Context, event events.Event) error
}

// ConsumerConfig holds configuration for the consumer.
type ConsumerConfig struct {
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
	// ClaimMinIdleTime is the minimum idle time before claiming pending messages (crash recovery).
	ClaimMinIdleTime time.Duration
}

// Consumer manages the event consumption lifecycle with crash recovery.
type Consumer struct {
	config          ConsumerConfig
	workerPool      *WorkerPool
	recoveryManager *RecoveryManager
	stopCh          chan struct{}
	stopped         atomic.Bool
	started         atomic.Bool
	mu              sync.Mutex
	inFlight        atomic.Int64 // Number of events currently being processed
}

// NewConsumer creates a new consumer with the given configuration.
func NewConsumer(config ConsumerConfig) (*Consumer, error) {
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
	if config.ClaimMinIdleTime <= 0 {
		config.ClaimMinIdleTime = 30 * time.Second
	}

	wpConfig := WorkerPoolConfig{
		Buffer:            config.Buffer,
		AggregatorChan:    config.AggregatorChan,
		WorkerCount:       config.WorkerCount,
		BatchSize:         config.BatchSize,
		BatchTimeout:      config.BatchTimeout,
		ProcessingTimeout: config.ProcessingTimeout,
		MaxRetries:        config.MaxRetries,
		RecoveryHandler:   config.RecoveryHandler,
	}

	wp, err := NewWorkerPool(wpConfig)
	if err != nil {
		return nil, err
	}

	rm := NewRecoveryManager(config.Buffer, "telemetry-workers", "consumer", config.ClaimMinIdleTime)

	c := &Consumer{
		config:          config,
		workerPool:      wp,
		recoveryManager: rm,
		stopCh:          make(chan struct{}),
	}

	return c, nil
}

// Start begins consuming events, including crash recovery of stale messages.
func (c *Consumer) Start(ctx context.Context) error {
	if !c.started.CompareAndSwap(false, true) {
		return ErrAlreadyStarted
	}

	// Phase 1: Crash recovery - claim stale messages from previous runs
	if err := c.recoverStaleMessages(ctx); err != nil {
		// Log error but continue - recovery is best effort
		// In production, you'd want structured logging here
	}

	// Phase 2: Start worker pool for normal processing
	if err := c.workerPool.Start(ctx); err != nil {
		return err
	}

	return nil
}

// recoverStaleMessages claims unacknowledged messages from crashed consumers
// and re-enqueues them for normal processing by the worker pool.
// This implements the XAUTOCLAIM pattern for at-least-once delivery.
func (c *Consumer) recoverStaleMessages(ctx context.Context) error {
	// Try to claim stale messages in batches
	batchSize := c.config.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.stopCh:
			return context.Canceled
		default:
			claimed, err := c.recoveryManager.RecoverStaleMessages(ctx, batchSize)
			if err != nil {
				// If no more stale messages, we're done
				if err == buffer.ErrNoMessages || err == context.Canceled {
					return nil
				}
				// Other errors - log and continue
				return err
			}

			if len(claimed) == 0 {
				return nil // No more stale messages
			}

			// Re-enqueue claimed messages so they can be processed by the worker pool
			// This ensures they go through the normal processing pipeline with retries, etc.
			for _, e := range claimed {
				if err := c.config.Buffer.Enqueue(ctx, e); err != nil {
					// If we can't re-enqueue, log error but continue
					// In production, you'd want structured logging here
					continue
				}
			}
			// Note: We don't ack here - the worker pool will ack after successful processing
		}
	}
}

// Stop gracefully shuts down the consumer, waiting for in-flight work to complete.
func (c *Consumer) Stop() {
	if !c.stopped.CompareAndSwap(false, true) {
		return
	}

	close(c.stopCh)

	// Wait for in-flight events to complete (with timeout)
	// Give workers time to finish their current batches
	deadline := time.Now().Add(30 * time.Second)
	for c.workerPool.InFlightCount() > 0 {
		if time.Now().After(deadline) {
			break // Timeout - force stop
		}
		time.Sleep(10 * time.Millisecond)
	}

	c.workerPool.Stop()
}

// StopMidBatch stops the consumer immediately without waiting for in-flight work.
// This simulates a crash for testing crash recovery.
func (c *Consumer) StopMidBatch() {
	if !c.stopped.CompareAndSwap(false, true) {
		return
	}

	close(c.stopCh)
	c.workerPool.ForceStop()
	// Note: We don't wait for in-flight work - this simulates a crash
}

// IsRunning returns true if the consumer is currently running.
func (c *Consumer) IsRunning() bool {
	return c.started.Load() && !c.stopped.Load()
}

// InFlightCount returns the number of events currently being processed.
func (c *Consumer) InFlightCount() int64 {
	return c.inFlight.Load()
}

// WorkerPool returns the underlying worker pool for advanced usage.
func (c *Consumer) WorkerPool() *WorkerPool {
	return c.workerPool
}
