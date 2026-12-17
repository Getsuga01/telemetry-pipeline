package buffer

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/events"
)

// Buffer defines the interface for event buffering with backpressure support.
type Buffer interface {
	// Enqueue adds an event to the buffer. Returns ErrBufferFull if at capacity.
	Enqueue(ctx context.Context, event events.Event) error
	// Dequeue retrieves up to count events from the buffer.
	Dequeue(ctx context.Context, count int) ([]events.Event, error)
	// ClaimStale retrieves events that have been delivered but not acknowledged
	// for at least minIdleTime (for crash recovery).
	ClaimStale(ctx context.Context, count int, minIdleTime time.Duration) ([]events.Event, error)
	// Ack acknowledges processed events by their IDs.
	Ack(ctx context.Context, ids []string) error
	// Pending returns the number of unacknowledged events in the buffer.
	Pending() int64
	// Close gracefully shuts down the buffer.
	Close() error
}

// ErrNoMessages is returned when no messages are available.
var ErrNoMessages = errors.New("no messages available")

// ErrBufferFull is returned when the buffer is at capacity.
var ErrBufferFull = errors.New("buffer full")

// ErrBufferClosed is returned when operations are performed on a closed buffer.
var ErrBufferClosed = errors.New("buffer closed")

// inMemoryBuffer is a thread-safe in-memory implementation of Buffer for testing.
type inMemoryBuffer struct {
	mu         sync.RWMutex
	events     []*bufferedEvent
	pending    map[string]*bufferedEvent
	capacity   int
	closed     bool
	ackCounter uint64
}

type bufferedEvent struct {
	ID          string
	Event       events.Event
	EnqueuedAt  time.Time
	Delivered   bool      // Whether this event has been dequeued but not acked
	DeliveredAt time.Time // When the event was last delivered (for crash recovery)
}

// NewInMemoryBuffer creates a new in-memory buffer with the given capacity.
func NewInMemoryBuffer(capacity int) Buffer {
	return &inMemoryBuffer{
		events:   make([]*bufferedEvent, 0, capacity),
		pending:  make(map[string]*bufferedEvent),
		capacity: capacity,
	}
}

func (b *inMemoryBuffer) Enqueue(ctx context.Context, event events.Event) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return ErrBufferClosed
	}

	if len(b.events) >= b.capacity {
		return ErrBufferFull
	}

	b.ackCounter++
	id := generateEventID(b.ackCounter)

	be := &bufferedEvent{
		ID:         id,
		Event:      event,
		EnqueuedAt: time.Now(),
		Delivered:  false,
	}

	b.events = append(b.events, be)
	b.pending[id] = be

	return nil
}

func (b *inMemoryBuffer) Dequeue(ctx context.Context, count int) ([]events.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil, ErrBufferClosed
	}

	if count <= 0 {
		count = len(b.events)
	}

	var result []events.Event
	var remaining []*bufferedEvent

	dequeued := 0
	now := time.Now()
	for _, be := range b.events {
		if dequeued >= count {
			remaining = append(remaining, be)
			continue
		}

		// Mark as delivered but keep in pending until acked
		be.Delivered = true
		be.DeliveredAt = now
		// Include the buffer-assigned ID in the returned event
		event := be.Event
		event.ID = be.ID
		result = append(result, event)
		dequeued++
		remaining = append(remaining, be)
	}

	b.events = remaining
	return result, nil
}

// ClaimStale retrieves events that have been delivered but not acknowledged
// for at least minIdleTime (for crash recovery).
// Claimed events are REMOVED from the buffer (transferred to new consumer).
func (b *inMemoryBuffer) ClaimStale(ctx context.Context, count int, minIdleTime time.Duration) ([]events.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil, ErrBufferClosed
	}

	if count <= 0 {
		count = len(b.events)
	}

	var result []events.Event
	var remaining []*bufferedEvent
	now := time.Now()
	claimed := 0

	for _, be := range b.events {
		if claimed >= count {
			remaining = append(remaining, be)
			continue
		}

		// Only claim events that are delivered but not acked, and have been idle long enough
		if be.Delivered && now.Sub(be.DeliveredAt) >= minIdleTime {
			// Remove from buffer (transfer ownership to new consumer)
			event := be.Event
			event.ID = be.ID
			result = append(result, event)
			claimed++
			// Don't add to remaining - event is removed from buffer
			continue
		}
		remaining = append(remaining, be)
	}

	b.events = remaining
	return result, nil
}

func (b *inMemoryBuffer) Ack(ctx context.Context, ids []string) error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return ErrBufferClosed
	}

	for _, id := range ids {
		if be, ok := b.pending[id]; ok && be.Delivered {
			delete(b.pending, id)
			// Also remove from events slice if still there
			for i, e := range b.events {
				if e.ID == id {
					b.events = append(b.events[:i], b.events[i+1:]...)
					break
				}
			}
		}
	}

	return nil
}

func (b *inMemoryBuffer) Pending() int64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return int64(len(b.pending))
}

func (b *inMemoryBuffer) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return ErrBufferClosed
	}

	b.closed = true
	b.events = nil
	b.pending = nil
	return nil
}

// generateEventID generates a unique event ID.
func generateEventID(counter uint64) string {
	return "evt-" + time.Now().Format("20060102150405.000000") + "-" + string(rune('a'+(counter%26)))
}
