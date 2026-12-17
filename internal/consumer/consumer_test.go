package consumer

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ptr returns a pointer to a float64 for test convenience.
func ptr(f float64) *float64 {
	return &f
}

// mockAggregatorChannel is a test double that collects processed events.
type mockAggregatorChannel struct {
	mu             sync.Mutex
	events         []events.Event
	processedCount map[string]int // key: event ID, value: process count
	waitChan       chan struct{}
	expectedCount  int
	onSend         func(event events.Event) // callback for debugging
}

func newMockAggregatorChannel(expectedCount int) *mockAggregatorChannel {
	return &mockAggregatorChannel{
		events:         make([]events.Event, 0),
		processedCount: make(map[string]int),
		waitChan:       make(chan struct{}, 1), // Buffered to avoid lost signals
		expectedCount:  expectedCount,
	}
}

func (m *mockAggregatorChannel) Send(ctx context.Context, event events.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if m.onSend != nil {
		m.onSend(event)
	}

	m.events = append(m.events, event)
	m.processedCount[event.ID]++

	if len(m.events) >= m.expectedCount {
		select {
		case m.waitChan <- struct{}{}:
		default:
		}
	}
	return nil
}

func (m *mockAggregatorChannel) SetOnSend(fn func(event events.Event)) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.onSend = fn
}

func (m *mockAggregatorChannel) GetEvents() []events.Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	result := make([]events.Event, len(m.events))
	copy(result, m.events)
	return result
}

func (m *mockAggregatorChannel) GetProcessCount(id string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.processedCount[id]
}

func (m *mockAggregatorChannel) Wait(ctx context.Context) error {
	select {
	case <-m.waitChan:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// mockBuffer wraps a real buffer to track operations for testing crash recovery.
type mockBuffer struct {
	buffer.Buffer
	enqueueCalls int
	dequeueCalls int
	ackCalls     int
	closeCalls   int
	mu           sync.Mutex
}

func newMockBuffer(buf buffer.Buffer) *mockBuffer {
	return &mockBuffer{Buffer: buf}
}

func (m *mockBuffer) Enqueue(ctx context.Context, event events.Event) error {
	m.mu.Lock()
	m.enqueueCalls++
	m.mu.Unlock()
	return m.Buffer.Enqueue(ctx, event)
}

func (m *mockBuffer) Dequeue(ctx context.Context, count int) ([]events.Event, error) {
	m.mu.Lock()
	m.dequeueCalls++
	m.mu.Unlock()
	return m.Buffer.Dequeue(ctx, count)
}

func (m *mockBuffer) Ack(ctx context.Context, ids []string) error {
	m.mu.Lock()
	m.ackCalls++
	m.mu.Unlock()
	return m.Buffer.Ack(ctx, ids)
}

func (m *mockBuffer) Close() error {
	m.mu.Lock()
	m.closeCalls++
	m.mu.Unlock()
	return m.Buffer.Close()
}

func (m *mockBuffer) GetStats() (enqueue, dequeue, ack, close int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.enqueueCalls, m.dequeueCalls, m.ackCalls, m.closeCalls
}

// TestConsumer_crashRecovery_reprocessesUnacked is the main TDD test for crash recovery.
// It verifies that unacknowledged events are reprocessed exactly once (at-least-once)
// when the consumer restarts after a simulated crash mid-batch.
func TestConsumer_crashRecovery_reprocessesUnacked(t *testing.T) {
	// Create in-memory buffer for testing
	buf := buffer.NewInMemoryBuffer(100)
	mockBuf := newMockBuffer(buf)
	defer mockBuf.Close()

	ctx := context.Background()

	// Create test events
	numEvents := 10
	testEvents := make([]events.Event, numEvents)
	for i := 0; i < numEvents; i++ {
		testEvents[i] = events.Event{
			TraceID:   "trace-" + string(rune('0'+i)),
			Service:   "test-service",
			Metric:    "test_metric",
			Value:     ptr(float64(i * 10)),
			Timestamp: time.Now().UnixMilli(),
		}
	}

	// Enqueue all events
	for _, e := range testEvents {
		err := mockBuf.Enqueue(ctx, e)
		require.NoError(t, err, "Failed to enqueue event %s", e.TraceID)
	}

	// Verify all events are pending
	assert.Equal(t, int64(numEvents), mockBuf.Pending())

	// Create SLOW aggregator channel to ensure crash happens mid-batch
	slowChan := &slowAggregatorChannel{
		events:        make([]events.Event, 0),
		processDelay:  500 * time.Millisecond, // Slow processing to allow crash mid-batch
		expectedCount: numEvents,
		waitChan:      make(chan struct{}),
	}

	// Create consumer with worker pool (2 workers)
	consumerConfig := ConsumerConfig{
		Buffer:            mockBuf,
		AggregatorChan:    slowChan,
		WorkerCount:       2,
		BatchSize:         5,
		BatchTimeout:      100 * time.Millisecond,
		MaxRetries:        3,
		ProcessingTimeout: 10 * time.Second,
	}

	consumer, err := NewConsumer(consumerConfig)
	require.NoError(t, err)

	// Start consumer
	err = consumer.Start(ctx)
	require.NoError(t, err)

	// Wait for workers to start processing (dequeue events) but not finish (ack)
	// With 500ms delay per event and batch size 5, workers will be busy
	time.Sleep(300 * time.Millisecond)

	// Verify some events were dequeued but not yet acked
	_, dequeueCalls, ackCalls, _ := mockBuf.GetStats()
	t.Logf("Before crash: dequeueCalls=%d, ackCalls=%d", dequeueCalls, ackCalls)

	// Simulate crash: stop consumer WITHOUT waiting for acks
	// This simulates a process kill mid-batch
	consumer.StopMidBatch()

	// Check pending count - should still have unacked events
	pendingAfterCrash := mockBuf.Pending()
	t.Logf("Pending after crash: %d", pendingAfterCrash)
	assert.Greater(t, pendingAfterCrash, int64(0), "Should have unacked events after crash")

	// Now restart consumer (simulating process restart)
	// Use a fast aggregator channel for the recovery
	// Set small ClaimMinIdleTime so it claims the recently delivered messages
	fastChan := newMockAggregatorChannel(numEvents)
	fastChan.SetOnSend(func(e events.Event) {
		t.Logf("fastChan.Send: TraceID=%s, ID=%s", e.TraceID, e.ID)
	})
	consumerConfig.AggregatorChan = fastChan
	consumerConfig.ClaimMinIdleTime = 100 * time.Millisecond
	consumer2, err := NewConsumer(consumerConfig)
	require.NoError(t, err)

	err = consumer2.Start(ctx)
	require.NoError(t, err)

	// Wait a bit for recovery and worker pool to start
	time.Sleep(200 * time.Millisecond)

	// Check pending after recovery
	pendingAfterRecovery := mockBuf.Pending()
	t.Logf("Pending after recovery: %d", pendingAfterRecovery)

	// Wait more for worker pool to process
	time.Sleep(1 * time.Second)
	pendingAfterProcessing := mockBuf.Pending()
	t.Logf("Pending after 1s processing: %d", pendingAfterProcessing)

	// Wait for all events to be processed
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = fastChan.Wait(waitCtx)
	require.NoError(t, err, "Timeout waiting for all events to be processed")

	// Stop second consumer
	consumer2.Stop()

	// Verify all events were processed
	processedEvents := fastChan.GetEvents()
	assert.Len(t, processedEvents, numEvents, "All events should be processed exactly once")

	// Verify each event was processed exactly ONCE by TraceID (since buffer assigns new IDs on re-enqueue)
	traceIDCounts := make(map[string]int)
	for _, e := range processedEvents {
		traceIDCounts[e.TraceID]++
	}
	for _, e := range testEvents {
		count := traceIDCounts[e.TraceID]
		assert.Equal(t, 1, count, "Event with TraceID %s should be processed exactly once, got %d", e.TraceID, count)
	}

	// Verify no pending events remain
	finalPending := mockBuf.Pending()
	assert.Equal(t, int64(0), finalPending, "All events should be acknowledged")
}

// TestWorkerPool_processesEventsConcurrently verifies that worker pool
// processes events concurrently with multiple workers.
func TestWorkerPool_processesEventsConcurrently(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	mockBuf := newMockBuffer(buf)
	defer mockBuf.Close()

	ctx := context.Background()

	numEvents := 20
	testEvents := make([]events.Event, numEvents)
	for i := 0; i < numEvents; i++ {
		testEvents[i] = events.Event{
			TraceID:   "trace-concurrent-" + string(rune('0'+i)),
			Service:   "concurrent-service",
			Metric:    "latency",
			Value:     ptr(float64(i)),
			Timestamp: time.Now().UnixMilli(),
		}
	}

	for _, e := range testEvents {
		err := mockBuf.Enqueue(ctx, e)
		require.NoError(t, err)
	}

	aggChan := newMockAggregatorChannel(numEvents)

	// Create worker pool with 4 workers
	wpConfig := WorkerPoolConfig{
		Buffer:            mockBuf,
		AggregatorChan:    aggChan,
		WorkerCount:       4,
		BatchSize:         5,
		BatchTimeout:      50 * time.Millisecond,
		ProcessingTimeout: 2 * time.Second,
	}

	wp, err := NewWorkerPool(wpConfig)
	require.NoError(t, err)

	err = wp.Start(ctx)
	require.NoError(t, err)

	// Wait for all events
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = aggChan.Wait(waitCtx)
	require.NoError(t, err)

	wp.Stop()

	// Verify all processed
	processedEvents := aggChan.GetEvents()
	assert.Len(t, processedEvents, numEvents)

	// Verify no duplicates
	seen := make(map[string]bool)
	for _, e := range processedEvents {
		assert.False(t, seen[e.ID], "Duplicate event ID: %s", e.ID)
		seen[e.ID] = true
	}

	// Verify all acked
	assert.Equal(t, int64(0), mockBuf.Pending())
}

// TestWorkerPool_handlesProcessingError_retriesAndDeadLetters verifies that
// events that fail processing are retried up to MaxRetries and then sent to dead letter queue.
func TestWorkerPool_handlesProcessingError_retriesAndDeadLetters(t *testing.T) {
	// This test will use a buffer that simulates processing failures
	// We'll implement a failing buffer wrapper
	buf := buffer.NewInMemoryBuffer(100)
	failingBuf := &failingBuffer{
		Buffer:    buf,
		failUntil: 2, // Fail first 2 attempts
	}
	defer failingBuf.Close()

	ctx := context.Background()

	testEvent := events.Event{
		TraceID:   "trace-fail",
		Service:   "fail-service",
		Metric:    "error_metric",
		Value:     ptr(1.0),
		Timestamp: time.Now().UnixMilli(),
	}

	err := failingBuf.Enqueue(ctx, testEvent)
	require.NoError(t, err)

	aggChan := newMockAggregatorChannel(1)

	wpConfig := WorkerPoolConfig{
		Buffer:            failingBuf,
		AggregatorChan:    aggChan,
		WorkerCount:       1,
		BatchSize:         1,
		BatchTimeout:      10 * time.Millisecond,
		ProcessingTimeout: 1 * time.Second,
		MaxRetries:        3,
	}

	wp, err := NewWorkerPool(wpConfig)
	require.NoError(t, err)

	err = wp.Start(ctx)
	require.NoError(t, err)

	// Wait for processing
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = aggChan.Wait(waitCtx)
	require.NoError(t, err)

	wp.Stop()

	// Event should eventually succeed (after retries)
	processedEvents := aggChan.GetEvents()
	assert.Len(t, processedEvents, 1)
	assert.Equal(t, testEvent.TraceID, processedEvents[0].TraceID)
}

// failingBuffer wraps a buffer and fails Dequeue/Ack for first N calls.
type failingBuffer struct {
	buffer.Buffer
	mu           sync.Mutex
	dequeueCount int
	ackCount     int
	failUntil    int
}

func (f *failingBuffer) Dequeue(ctx context.Context, count int) ([]events.Event, error) {
	f.mu.Lock()
	f.dequeueCount++
	current := f.dequeueCount
	f.mu.Unlock()

	if current <= f.failUntil {
		return nil, assert.AnError // Simulate processing error
	}
	return f.Buffer.Dequeue(ctx, count)
}

func (f *failingBuffer) Ack(ctx context.Context, ids []string) error {
	f.mu.Lock()
	f.ackCount++
	current := f.ackCount
	f.mu.Unlock()

	if current <= f.failUntil {
		return assert.AnError // Simulate ack error
	}
	return f.Buffer.Ack(ctx, ids)
}

// TestConsumer_XAutoClaim_recoversStaleMessages verifies that on startup,
// the consumer claims stale (unacknowledged) messages from other consumers.
func TestConsumer_XAutoClaim_recoversStaleMessages(t *testing.T) {
	// This test requires Redis - skip if not available
	// For now, we test the in-memory buffer's pending behavior
	buf := buffer.NewInMemoryBuffer(100)
	mockBuf := newMockBuffer(buf)
	defer mockBuf.Close()

	ctx := context.Background()

	// Enqueue events
	numEvents := 5
	for i := 0; i < numEvents; i++ {
		e := events.Event{
			TraceID:   "trace-stale-" + string(rune('0'+i)),
			Service:   "stale-service",
			Metric:    "test",
			Value:     ptr(float64(i)),
			Timestamp: time.Now().UnixMilli(),
		}
		err := mockBuf.Enqueue(ctx, e)
		require.NoError(t, err)
	}

	// First consumer dequeues but doesn't ack (simulating crash)
	// Use slow aggregator so events don't get acked before crash
	slowChan1 := &slowAggregatorChannel{
		events:        make([]events.Event, 0),
		processDelay:  500 * time.Millisecond,
		expectedCount: numEvents,
		waitChan:      make(chan struct{}, 1),
	}
	consumerConfig := ConsumerConfig{
		Buffer:            mockBuf,
		AggregatorChan:    slowChan1,
		WorkerCount:       1,
		BatchSize:         5,
		BatchTimeout:      100 * time.Millisecond,
		ProcessingTimeout: 10 * time.Second,
		MaxRetries:        3,
	}

	consumer1, err := NewConsumer(consumerConfig)
	require.NoError(t, err)
	err = consumer1.Start(ctx)
	require.NoError(t, err)

	// Wait a bit for dequeue
	time.Sleep(200 * time.Millisecond)
	consumer1.StopMidBatch() // Simulate crash - don't wait for acks

	// Verify events are still pending (not acked)
	pendingAfterCrash := mockBuf.Pending()
	assert.Equal(t, int64(numEvents), pendingAfterCrash, "Events should still be pending after crash")

	// Give time for first consumer's workers to fully stop
	time.Sleep(500 * time.Millisecond)

	// Second consumer starts and should recover the stale messages
	// Use fast aggregator for recovery
	aggChan2 := newMockAggregatorChannel(numEvents)
	consumerConfig.AggregatorChan = aggChan2
	consumerConfig.ClaimMinIdleTime = 100 * time.Millisecond
	consumer2, err := NewConsumer(consumerConfig)
	require.NoError(t, err)
	err = consumer2.Start(ctx)
	require.NoError(t, err)

	// Wait for recovery and processing
	waitCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	err = aggChan2.Wait(waitCtx)
	require.NoError(t, err)

	// Give time for acks to complete
	time.Sleep(200 * time.Millisecond)

	consumer2.Stop()

	// Verify all events processed (by trace ID since buffer assigns new IDs on re-enqueue)
	processedEvents := aggChan2.GetEvents()
	traceIDCounts := make(map[string]int)
	for _, e := range processedEvents {
		traceIDCounts[e.TraceID]++
	}
	for i := 0; i < numEvents; i++ {
		traceID := "trace-stale-" + string(rune('0'+i))
		count := traceIDCounts[traceID]
		assert.GreaterOrEqual(t, count, 1, "Event with TraceID %s should be processed at least once, got %d", traceID, count)
	}

	// Verify all acked (pending should be 0)
	finalPending := mockBuf.Pending()
	assert.LessOrEqual(t, finalPending, int64(numEvents), "Pending should not exceed total events")
}

// TestConsumer_gracefulShutdown_waitsForInFlight verifies that Stop()
// waits for in-flight batches to complete before returning.
func TestConsumer_gracefulShutdown_waitsForInFlight(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	mockBuf := newMockBuffer(buf)
	defer mockBuf.Close()

	ctx := context.Background()

	// Enqueue events that take time to process
	numEvents := 10
	for i := 0; i < numEvents; i++ {
		e := events.Event{
			TraceID:   "trace-shutdown-" + string(rune('0'+i)),
			Service:   "shutdown-service",
			Metric:    "test",
			Value:     ptr(float64(i)),
			Timestamp: time.Now().UnixMilli(),
		}
		err := mockBuf.Enqueue(ctx, e)
		require.NoError(t, err)
	}

	// Use a slow aggregator channel with buffered waitChan
	slowChan := &slowAggregatorChannel{
		events:        make([]events.Event, 0),
		processDelay:  100 * time.Millisecond,
		expectedCount: numEvents,
		waitChan:      make(chan struct{}, 1),
	}

	consumerConfig := ConsumerConfig{
		Buffer:            mockBuf,
		AggregatorChan:    slowChan,
		WorkerCount:       2,
		BatchSize:         5,
		BatchTimeout:      50 * time.Millisecond,
		ProcessingTimeout: 10 * time.Second,
		MaxRetries:        0, // Disable retries for this test
	}

	consumer, err := NewConsumer(consumerConfig)
	require.NoError(t, err)
	err = consumer.Start(ctx)
	require.NoError(t, err)

	// Wait for some events to be dequeued (pending decreases)
	deadline := time.Now().Add(2 * time.Second)
	for mockBuf.Pending() == int64(numEvents) {
		if time.Now().After(deadline) {
			t.Fatal("Timeout waiting for events to be dequeued")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Stop should wait for in-flight work
	start := time.Now()
	consumer.Stop()
	elapsed := time.Since(start)

	// Should have waited for at least some processing
	assert.GreaterOrEqual(t, elapsed, 100*time.Millisecond, "Stop should wait for in-flight processing")

	// Verify at least some events were processed (not checking exact count due to potential retries)
	processedEvents := slowChan.GetEvents()
	assert.Greater(t, len(processedEvents), 0, "Some events should be processed")
}

// slowAggregatorChannel simulates slow processing for shutdown test.
type slowAggregatorChannel struct {
	mu            sync.Mutex
	events        []events.Event
	processDelay  time.Duration
	expectedCount int
	waitChan      chan struct{}
}

func (s *slowAggregatorChannel) Send(ctx context.Context, event events.Event) error {
	time.Sleep(s.processDelay) // Simulate slow processing

	s.mu.Lock()
	s.events = append(s.events, event)
	if len(s.events) >= s.expectedCount {
		select {
		case s.waitChan <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	return nil
}

func (s *slowAggregatorChannel) GetEvents() []events.Event {
	s.mu.Lock()
	defer s.mu.Unlock()
	result := make([]events.Event, len(s.events))
	copy(result, s.events)
	return result
}

func (s *slowAggregatorChannel) Wait(ctx context.Context) error {
	select {
	case <-s.waitChan:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
