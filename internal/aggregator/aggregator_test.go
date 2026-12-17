package aggregator

import (
	"context"
	"testing"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAggregator_tumblingWindows tests that events are correctly aggregated into
// fixed tumbling windows keyed by service+metric, including late events within grace period.
func TestAggregator_tumblingWindows(t *testing.T) {
	ctx := context.Background()

	// Create aggregator with shorter window for faster testing
	config := AggregatorConfig{
		WindowSize:    100 * time.Millisecond,
		GracePeriod:   50 * time.Millisecond,
		FlushInterval: 20 * time.Millisecond,
	}
	agg := NewAggregator(config)

	// Channel to collect emitted window results
	resultsCh := make(chan *WindowResult, 10)
	agg.SetOutput(resultsCh)

	// Start the aggregator
	err := agg.Start(ctx)
	require.NoError(t, err)
	defer agg.Stop()

	// Use a fixed time base for deterministic testing
	baseTime := time.Now().UnixMilli()
	baseTime = baseTime - (baseTime % 100) // Align to 100ms boundary
	window1Start := baseTime
	window1End := window1Start + 100
	window2Start := window1End
	window2End := window2Start + 100

	// Feed events for window 1 (timestamps clearly in window 1: < window1End)
	eventsWindow1 := []events.Event{
		{TraceID: "t1", Service: "svc-a", Metric: "latency", Value: float64Ptr(10.0), Timestamp: window1Start + 10},
		{TraceID: "t2", Service: "svc-a", Metric: "latency", Value: float64Ptr(20.0), Timestamp: window1Start + 20},
		{TraceID: "t3", Service: "svc-a", Metric: "latency", Value: float64Ptr(30.0), Timestamp: window1Start + 30},
		{TraceID: "t4", Service: "svc-b", Metric: "cpu", Value: float64Ptr(50.0), Timestamp: window1Start + 40},
		{TraceID: "t5", Service: "svc-b", Metric: "cpu", Value: float64Ptr(60.0), Timestamp: window1Start + 50},
	}

	// Feed events for window 2 (timestamps clearly in window 2: >= window1End + gracePeriod = window1Start + 150)
	// This avoids the grace period overlap region [window1End, window1End + gracePeriod)
	eventsWindow2 := []events.Event{
		{TraceID: "t6", Service: "svc-a", Metric: "latency", Value: float64Ptr(15.0), Timestamp: window2Start + 60}, // baseTime + 160
		{TraceID: "t7", Service: "svc-a", Metric: "latency", Value: float64Ptr(25.0), Timestamp: window2Start + 70}, // baseTime + 170
		{TraceID: "t8", Service: "svc-b", Metric: "cpu", Value: float64Ptr(55.0), Timestamp: window2Start + 80},     // baseTime + 180
	}

	// Send all events
	for _, e := range eventsWindow1 {
		require.NoError(t, agg.Process(ctx, e))
	}
	for _, e := range eventsWindow2 {
		require.NoError(t, agg.Process(ctx, e))
	}

	// Wait for window 1 to close (100ms window + 50ms grace)
	time.Sleep(200 * time.Millisecond)
	window1Results := collectWindowResults(t, resultsCh, 2, 2*time.Second)

	// Wait for window 2 to close
	time.Sleep(200 * time.Millisecond)
	window2Results := collectWindowResults(t, resultsCh, 2, 2*time.Second)

	// Verify window 1 results
	require.Len(t, window1Results, 2)
	for _, wr := range window1Results {
		if wr.Key.Service == "svc-a" && wr.Key.Metric == "latency" {
			assert.Equal(t, int64(3), wr.Count)
			assert.Equal(t, 60.0, wr.Sum)
			assert.Equal(t, 20.0, wr.Avg)
			assert.Equal(t, 10.0, wr.Min)
			assert.Equal(t, 30.0, wr.Max)
			assert.Equal(t, window1Start, wr.WindowStart)
			assert.Equal(t, window1End, wr.WindowEnd)
		} else if wr.Key.Service == "svc-b" && wr.Key.Metric == "cpu" {
			assert.Equal(t, int64(2), wr.Count)
			assert.Equal(t, 110.0, wr.Sum)
			assert.Equal(t, 55.0, wr.Avg)
			assert.Equal(t, 50.0, wr.Min)
			assert.Equal(t, 60.0, wr.Max)
			assert.Equal(t, window1Start, wr.WindowStart)
			assert.Equal(t, window1End, wr.WindowEnd)
		} else {
			t.Errorf("Unexpected window result: %+v", wr)
		}
	}

	// Verify window 2 results
	require.Len(t, window2Results, 2)
	for _, wr := range window2Results {
		if wr.Key.Service == "svc-a" && wr.Key.Metric == "latency" {
			assert.Equal(t, int64(2), wr.Count)
			assert.Equal(t, 40.0, wr.Sum)
			assert.Equal(t, 20.0, wr.Avg)
			assert.Equal(t, 15.0, wr.Min)
			assert.Equal(t, 25.0, wr.Max)
			assert.Equal(t, window2Start, wr.WindowStart)
			assert.Equal(t, window2End, wr.WindowEnd)
		} else if wr.Key.Service == "svc-b" && wr.Key.Metric == "cpu" {
			assert.Equal(t, int64(1), wr.Count)
			assert.Equal(t, 55.0, wr.Sum)
			assert.Equal(t, 55.0, wr.Avg)
			assert.Equal(t, 55.0, wr.Min)
			assert.Equal(t, 55.0, wr.Max)
			assert.Equal(t, window2Start, wr.WindowStart)
			assert.Equal(t, window2End, wr.WindowEnd)
		} else {
			t.Errorf("Unexpected window result: %+v", wr)
		}
	}
}

// TestAggregator_lateEventsWithinGrace tests that late-arriving events within
// the grace period are included in the correct window.
func TestAggregator_lateEventsWithinGrace(t *testing.T) {
	ctx := context.Background()

	config := AggregatorConfig{
		WindowSize:    100 * time.Millisecond,
		GracePeriod:   50 * time.Millisecond,
		FlushInterval: 20 * time.Millisecond,
	}
	agg := NewAggregator(config)

	resultsCh := make(chan *WindowResult, 10)
	agg.SetOutput(resultsCh)

	err := agg.Start(ctx)
	require.NoError(t, err)
	defer agg.Stop()

	now := time.Now().UnixMilli()
	windowStart := now - (now % 100)
	windowEnd := windowStart + 100

	// Event in the middle of the window
	e1 := events.Event{
		TraceID: "t1", Service: "svc-a", Metric: "latency",
		Value: float64Ptr(10.0), Timestamp: windowStart + 50,
	}

	// Late event arriving after window end but within grace period
	e2 := events.Event{
		TraceID: "t2", Service: "svc-a", Metric: "latency",
		Value: float64Ptr(20.0), Timestamp: windowEnd + 25, // 25ms after window, within 50ms grace
	}

	// Event arriving after grace period (should go to next window)
	e3 := events.Event{
		TraceID: "t3", Service: "svc-a", Metric: "latency",
		Value: float64Ptr(30.0), Timestamp: windowEnd + 75, // 75ms after window, outside 50ms grace
	}

	require.NoError(t, agg.Process(ctx, e1))
	require.NoError(t, agg.Process(ctx, e2))
	require.NoError(t, agg.Process(ctx, e3))

	// Wait for first window to close
	results := collectWindowResults(t, resultsCh, 1, 2*time.Second)
	require.Len(t, results, 1)
	// e1 and e2 should be in window 1 (e2 within grace)
	assert.Equal(t, int64(2), results[0].Count)
	assert.Equal(t, 30.0, results[0].Sum)

	// Wait for second window
	results = collectWindowResults(t, resultsCh, 1, 2*time.Second)
	require.Len(t, results, 1)
	// e3 should be in window 2
	assert.Equal(t, int64(1), results[0].Count)
	assert.Equal(t, 30.0, results[0].Sum)
}

// TestWindow_keyedByServiceMetric tests that windows are correctly keyed
// by service+metric combination.
func TestWindow_keyedByServiceMetric(t *testing.T) {
	ctx := context.Background()

	config := AggregatorConfig{
		WindowSize:  100 * time.Millisecond,
		GracePeriod: 50 * time.Millisecond,
	}
	agg := NewAggregator(config)

	resultsCh := make(chan *WindowResult, 10)
	agg.SetOutput(resultsCh)

	err := agg.Start(ctx)
	require.NoError(t, err)
	defer agg.Stop()

	now := time.Now().UnixMilli()
	windowStart := now - (now % 100)

	// Same metric, different services
	e1 := events.Event{TraceID: "t1", Service: "svc-a", Metric: "latency", Value: float64Ptr(10.0), Timestamp: windowStart + 10}
	e2 := events.Event{TraceID: "t2", Service: "svc-b", Metric: "latency", Value: float64Ptr(20.0), Timestamp: windowStart + 20}
	// Same service, different metrics
	e3 := events.Event{TraceID: "t3", Service: "svc-a", Metric: "cpu", Value: float64Ptr(30.0), Timestamp: windowStart + 30}

	require.NoError(t, agg.Process(ctx, e1))
	require.NoError(t, agg.Process(ctx, e2))
	require.NoError(t, agg.Process(ctx, e3))

	results := collectWindowResults(t, resultsCh, 3, 2*time.Second)
	require.Len(t, results, 3)

	keys := make(map[WindowKey]bool)
	for _, r := range results {
		keys[r.Key] = true
	}

	assert.True(t, keys[WindowKey{Service: "svc-a", Metric: "latency"}])
	assert.True(t, keys[WindowKey{Service: "svc-b", Metric: "latency"}])
	assert.True(t, keys[WindowKey{Service: "svc-a", Metric: "cpu"}])
}

func collectWindowResults(t *testing.T, ch chan *WindowResult, expectedCount int, timeout time.Duration) []*WindowResult {
	t.Helper()
	results := make([]*WindowResult, 0, expectedCount)
	deadline := time.Now().Add(timeout)
	for len(results) < expectedCount {
		select {
		case r := <-ch:
			results = append(results, r)
		case <-time.After(time.Until(deadline)):
			t.Fatalf("Timeout waiting for %d window results, got %d", expectedCount, len(results))
		}
	}
	return results
}

func float64Ptr(v float64) *float64 {
	return &v
}
