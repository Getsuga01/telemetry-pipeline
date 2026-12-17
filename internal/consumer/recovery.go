package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/redis/go-redis/v9"
)

// RecoveryHandler defines the interface for handling failed events.
type RecoveryHandler interface {
	// HandleFailedEvent is called when an event has exceeded max retries.
	HandleFailedEvent(ctx context.Context, event events.Event, err error) error
}

// DeadLetterConfig holds configuration for dead letter queue.
type DeadLetterConfig struct {
	// RedisClient is the Redis client for dead letter stream.
	RedisClient *redis.Client
	// StreamKey is the Redis Stream key for dead letters.
	StreamKey string
	// MaxRetries is the maximum number of retries before dead-lettering.
	MaxRetries int
}

// DeadLetterHandler implements RecoveryHandler using a Redis Stream as dead letter queue.
type DeadLetterHandler struct {
	client     *redis.Client
	streamKey  string
	maxRetries int
}

// NewDeadLetterHandler creates a new dead letter handler.
func NewDeadLetterHandler(config DeadLetterConfig) (*DeadLetterHandler, error) {
	if config.RedisClient == nil {
		return nil, errors.New("redis client is required")
	}
	if config.StreamKey == "" {
		config.StreamKey = "telemetry:dead-letter"
	}
	if config.MaxRetries <= 0 {
		config.MaxRetries = 3
	}

	return &DeadLetterHandler{
		client:     config.RedisClient,
		streamKey:  config.StreamKey,
		maxRetries: config.MaxRetries,
	}, nil
}

// HandleFailedEvent adds the failed event to the dead letter stream.
func (dl *DeadLetterHandler) HandleFailedEvent(ctx context.Context, event events.Event, err error) error {
	// Create dead letter entry with failure metadata
	deadLetter := DeadLetterEntry{
		Event:      event,
		Error:      err.Error(),
		FailedAt:   time.Now().UnixMilli(),
		RetryCount: dl.maxRetries,
	}

	data, err := json.Marshal(deadLetter)
	if err != nil {
		return err
	}

	args := &redis.XAddArgs{
		Stream: dl.streamKey,
		Values: map[string]interface{}{
			"data": string(data),
		},
	}

	return dl.client.XAdd(ctx, args).Err()
}

// DeadLetterEntry represents a failed event in the dead letter queue.
type DeadLetterEntry struct {
	Event      events.Event `json:"event"`
	Error      string       `json:"error"`
	FailedAt   int64        `json:"failed_at"`
	RetryCount int          `json:"retry_count"`
}

// InMemoryRecoveryHandler is a test implementation that stores failed events in memory.
type InMemoryRecoveryHandler struct {
	mu         sync.Mutex
	failed     []FailedEvent
	maxRetries int
}

type FailedEvent struct {
	Event      events.Event
	Error      error
	FailedAt   time.Time
	RetryCount int
}

// NewInMemoryRecoveryHandler creates a new in-memory recovery handler for testing.
func NewInMemoryRecoveryHandler(maxRetries int) *InMemoryRecoveryHandler {
	if maxRetries <= 0 {
		maxRetries = 3
	}
	return &InMemoryRecoveryHandler{
		failed:     make([]FailedEvent, 0),
		maxRetries: maxRetries,
	}
}

func (h *InMemoryRecoveryHandler) HandleFailedEvent(ctx context.Context, event events.Event, err error) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.failed = append(h.failed, FailedEvent{
		Event:      event,
		Error:      err,
		FailedAt:   time.Now(),
		RetryCount: h.maxRetries,
	})
	return nil
}

// GetFailedEvents returns all failed events.
func (h *InMemoryRecoveryHandler) GetFailedEvents() []FailedEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	result := make([]FailedEvent, len(h.failed))
	copy(result, h.failed)
	return result
}

// Clear removes all failed events.
func (h *InMemoryRecoveryHandler) Clear() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.failed = nil
}

// RetryableError wraps an error to indicate it's retryable.
type RetryableError struct {
	Err error
}

func (e *RetryableError) Error() string {
	return e.Err.Error()
}

func (e *RetryableError) Unwrap() error {
	return e.Err
}

// IsRetryable checks if an error is retryable.
func IsRetryable(err error) bool {
	var re *RetryableError
	return errors.As(err, &re)
}

// WrapRetryable wraps an error as retryable.
func WrapRetryable(err error) error {
	return &RetryableError{Err: err}
}

// RecoveryManager manages crash recovery for consumers.
type RecoveryManager struct {
	buffer        buffer.Buffer
	consumerGroup string
	consumerName  string
	minIdleTime   time.Duration
}

// NewRecoveryManager creates a new recovery manager.
func NewRecoveryManager(buf buffer.Buffer, consumerGroup, consumerName string, minIdleTime time.Duration) *RecoveryManager {
	return &RecoveryManager{
		buffer:        buf,
		consumerGroup: consumerGroup,
		consumerName:  consumerName,
		minIdleTime:   minIdleTime,
	}
}

// RecoverStaleMessages claims and returns stale (unacknowledged) messages.
// This should be called on consumer startup to recover from crashes.
func (rm *RecoveryManager) RecoverStaleMessages(ctx context.Context, count int) ([]events.Event, error) {
	// Use ClaimStale to only get messages that have been idle long enough
	return rm.buffer.ClaimStale(ctx, count, rm.minIdleTime)
}
