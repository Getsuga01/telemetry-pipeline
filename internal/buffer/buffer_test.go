package buffer

import (
	"context"
	"testing"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ptr(f float64) *float64 {
	return &f
}

// TestBuffer_EnqueueDequeue tests basic enqueue and dequeue operations
func TestBuffer_EnqueueDequeue(t *testing.T) {
	buf := NewInMemoryBuffer(100) // Use in-memory buffer for unit tests
	defer buf.Close()

	ctx := context.Background()

	event := events.Event{
		TraceID:   "trace-123",
		Service:   "api-gateway",
		Metric:    "latency_ms",
		Value:     ptr(42.5),
		Timestamp: time.Now().UnixMilli(),
	}

	// Enqueue event
	err := buf.Enqueue(ctx, event)
	require.NoError(t, err)

	// Dequeue event
	eventsList, err := buf.Dequeue(ctx, 10)
	require.NoError(t, err)
	assert.Len(t, eventsList, 1)
	assert.Equal(t, event.TraceID, eventsList[0].TraceID)
	assert.Equal(t, event.Service, eventsList[0].Service)
	assert.Equal(t, event.Metric, eventsList[0].Metric)
	assert.Equal(t, *event.Value, *eventsList[0].Value)
}

// TestBuffer_Pending tracks pending entries for backpressure
func TestBuffer_Pending(t *testing.T) {
	buf := NewInMemoryBuffer(100)
	defer buf.Close()

	ctx := context.Background()

	// Initially no pending
	assert.Equal(t, int64(0), buf.Pending())

	// Enqueue 5 events
	for i := 0; i < 5; i++ {
		event := events.Event{
			TraceID:   "trace-" + string(rune('0'+i)),
			Service:   "test-service",
			Metric:    "test_metric",
			Value:     ptr(float64(i)),
			Timestamp: time.Now().UnixMilli(),
		}
		err := buf.Enqueue(ctx, event)
		require.NoError(t, err)
	}

	// Should have 5 pending
	assert.Equal(t, int64(5), buf.Pending())

	// Dequeue 3 events
	eventsList, err := buf.Dequeue(ctx, 3)
	require.NoError(t, err)
	assert.Len(t, eventsList, 3)

	// Pending should still be 5 until acked
	assert.Equal(t, int64(5), buf.Pending())

	// Ack the 3 events
	ids := make([]string, len(eventsList))
	for i, e := range eventsList {
		ids[i] = e.ID
	}
	buf.Ack(ctx, ids)

	// Now pending should be 2
	assert.Equal(t, int64(2), buf.Pending())
}

// TestBuffer_CapacityLimit tests buffer capacity limiting
func TestBuffer_CapacityLimit(t *testing.T) {
	buf := NewInMemoryBuffer(3) // Small capacity for testing
	defer buf.Close()

	ctx := context.Background()

	// Fill buffer to capacity
	for i := 0; i < 3; i++ {
		event := events.Event{
			TraceID:   "trace-" + string(rune('0'+i)),
			Service:   "test",
			Metric:    "metric",
			Value:     ptr(float64(i)),
			Timestamp: time.Now().UnixMilli(),
		}
		err := buf.Enqueue(ctx, event)
		require.NoError(t, err, "Enqueue %d should succeed", i)
	}

	// Next enqueue should fail (buffer full)
	event := events.Event{
		TraceID:   "trace-overflow",
		Service:   "test",
		Metric:    "metric",
		Value:     ptr(999),
		Timestamp: time.Now().UnixMilli(),
	}
	err := buf.Enqueue(ctx, event)
	assert.Error(t, err, "Enqueue should fail when buffer is full")
	assert.Equal(t, ErrBufferFull, err)
}

// TestBuffer_AckRemovesPending tests that ack removes entries from pending
func TestBuffer_AckRemovesPending(t *testing.T) {
	buf := NewInMemoryBuffer(100)
	defer buf.Close()

	ctx := context.Background()

	event := events.Event{
		TraceID:   "trace-ack",
		Service:   "test",
		Metric:    "metric",
		Value:     ptr(1.0),
		Timestamp: time.Now().UnixMilli(),
	}

	err := buf.Enqueue(ctx, event)
	require.NoError(t, err)

	eventsList, err := buf.Dequeue(ctx, 1)
	require.NoError(t, err)
	require.Len(t, eventsList, 1)

	// Ack the event
	buf.Ack(ctx, []string{eventsList[0].ID})

	// Pending should be 0
	assert.Equal(t, int64(0), buf.Pending())

	// Dequeue should return empty
	eventsList, err = buf.Dequeue(ctx, 10)
	require.NoError(t, err)
	assert.Empty(t, eventsList)
}

// TestBuffer_Close tests graceful shutdown
func TestBuffer_Close(t *testing.T) {
	buf := NewInMemoryBuffer(100)

	ctx := context.Background()
	event := events.Event{
		TraceID:   "trace-close",
		Service:   "test",
		Metric:    "metric",
		Value:     ptr(1.0),
		Timestamp: time.Now().UnixMilli(),
	}

	err := buf.Enqueue(ctx, event)
	require.NoError(t, err)

	err = buf.Close()
	require.NoError(t, err)

	// Operations after close should fail
	err = buf.Enqueue(ctx, event)
	assert.Error(t, err)
}
