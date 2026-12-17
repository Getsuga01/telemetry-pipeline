package anomaly

import (
	"context"
	"testing"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/aggregator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestDetector_zScoreAlert tests that the detector fires an alert only when
// a value exceeds the z-score threshold, not on normal variance.
func TestDetector_zScoreAlert(t *testing.T) {
	ctx := context.Background()

	config := DetectorConfig{
		Method:        ZScoreMethod,
		Threshold:     3.0, // 3 sigma
		MinSamples:    10,  // Need at least 10 samples to compute statistics
		WindowSize:    100, // Use last 100 window results for stats
		AlertCooldown: 5 * time.Second,
	}
	detector := NewDetector(config)

	alertsCh := make(chan *AnomalyAlert, 10)
	detector.SetAlertOutput(alertsCh)

	err := detector.Start(ctx)
	require.NoError(t, err)
	defer detector.Stop()

	// Feed normal values (mean ~100, std ~5)
	// Generate 15 normal values to establish baseline
	for i := 0; i < 15; i++ {
		value := 100.0 + float64(i%5-2)*5.0 // 90, 95, 100, 105, 110 pattern
		wr := &aggregator.WindowResult{
			Key:         aggregator.WindowKey{Service: "svc-a", Metric: "latency"},
			WindowStart: time.Now().Add(-time.Duration(15-i) * time.Second).UnixMilli(),
			WindowEnd:   time.Now().Add(-time.Duration(14-i) * time.Second).UnixMilli(),
			Count:       10,
			Sum:         value * 10,
			Avg:         value,
			Min:         value - 2,
			Max:         value + 2,
		}
		require.NoError(t, detector.Process(ctx, wr))
	}

	// No alerts should have fired yet (establishing baseline)
	select {
	case alert := <-alertsCh:
		t.Errorf("Unexpected alert during baseline: %+v", alert)
	case <-time.After(100 * time.Millisecond):
		// Good, no alerts
	}

	// Feed a spike value (z-score > 3)
	// With mean ~100 and std ~7, a value of 130+ gives z-score > 3
	spikeWr := &aggregator.WindowResult{
		Key:         aggregator.WindowKey{Service: "svc-a", Metric: "latency"},
		WindowStart: time.Now().UnixMilli(),
		WindowEnd:   time.Now().Add(time.Second).UnixMilli(),
		Count:       10,
		Sum:         1500.0, // avg = 150
		Avg:         150.0,
		Min:         145.0,
		Max:         155.0,
	}
	require.NoError(t, detector.Process(ctx, spikeWr))

	// Alert should fire
	select {
	case alert := <-alertsCh:
		assert.Equal(t, "svc-a", alert.Key.Service)
		assert.Equal(t, "latency", alert.Key.Metric)
		assert.Equal(t, 150.0, alert.Value)
		assert.True(t, alert.ZScore > 3.0)
		assert.Equal(t, ZScoreMethod, alert.Method)
	case <-time.After(2 * time.Second):
		t.Fatal("Expected alert for spike value, but none fired")
	}

	// Feed another normal value - should not alert due to cooldown
	normalWr := &aggregator.WindowResult{
		Key:         aggregator.WindowKey{Service: "svc-a", Metric: "latency"},
		WindowStart: time.Now().Add(time.Second).UnixMilli(),
		WindowEnd:   time.Now().Add(2 * time.Second).UnixMilli(),
		Count:       10,
		Sum:         1020.0,
		Avg:         102.0,
		Min:         100.0,
		Max:         104.0,
	}
	require.NoError(t, detector.Process(ctx, normalWr))

	select {
	case alert := <-alertsCh:
		t.Errorf("Unexpected alert during cooldown: %+v", alert)
	case <-time.After(100 * time.Millisecond):
		// Good, no alerts due to cooldown
	}
}

// TestDetector_ewmaAlert tests EWMA-based anomaly detection.
func TestDetector_ewmaAlert(t *testing.T) {
	ctx := context.Background()

	config := DetectorConfig{
		Method:        EWMAMethod,
		Threshold:     2.5, // Lower threshold for EWMA
		Alpha:         0.5, // Higher alpha for faster reaction
		MinSamples:    5,
		WindowSize:    50,
		AlertCooldown: 1 * time.Second,
	}
	detector := NewDetector(config)

	alertsCh := make(chan *AnomalyAlert, 10)
	detector.SetAlertOutput(alertsCh)

	err := detector.Start(ctx)
	require.NoError(t, err)
	defer detector.Stop()

	// Feed stable values with small variance to establish baseline variance
	stableValues := []float64{49.0, 51.0, 50.0, 50.5, 49.5, 50.0, 51.0, 49.0, 50.0, 50.5}
	for i, v := range stableValues {
		wr := &aggregator.WindowResult{
			Key:         aggregator.WindowKey{Service: "svc-b", Metric: "cpu"},
			WindowStart: time.Now().Add(-time.Duration(10-i) * time.Second).UnixMilli(),
			WindowEnd:   time.Now().Add(-time.Duration(9-i) * time.Second).UnixMilli(),
			Count:       10,
			Sum:         v * 10,
			Avg:         v,
			Min:         v - 0.5,
			Max:         v + 0.5,
		}
		require.NoError(t, detector.Process(ctx, wr))
	}

	// No alerts during stable period
	select {
	case alert := <-alertsCh:
		t.Errorf("Unexpected alert during stable period: %+v", alert)
	case <-time.After(100 * time.Millisecond):
	}

	// Feed anomaly - sudden jump
	spikeWr := &aggregator.WindowResult{
		Key:         aggregator.WindowKey{Service: "svc-b", Metric: "cpu"},
		WindowStart: time.Now().UnixMilli(),
		WindowEnd:   time.Now().Add(time.Second).UnixMilli(),
		Count:       10,
		Sum:         1200.0, // avg = 120
		Avg:         120.0,
		Min:         118.0,
		Max:         122.0,
	}
	require.NoError(t, detector.Process(ctx, spikeWr))

	// Alert should fire (EWMA will detect deviation from predicted)
	select {
	case alert := <-alertsCh:
		assert.Equal(t, "svc-b", alert.Key.Service)
		assert.Equal(t, "cpu", alert.Key.Metric)
		assert.Equal(t, 120.0, alert.Value)
		assert.True(t, alert.ZScore > 2.5)
		assert.Equal(t, EWMAMethod, alert.Method)
	case <-time.After(2 * time.Second):
		t.Fatal("Expected alert for EWMA spike, but none fired")
	}
}

// TestDetector_differentKeys tests that detector maintains separate state per service+metric.
func TestDetector_differentKeys(t *testing.T) {
	ctx := context.Background()

	config := DetectorConfig{
		Method:        ZScoreMethod,
		Threshold:     2.0, // Lower threshold for test
		MinSamples:    5,
		WindowSize:    20,
		AlertCooldown: 1 * time.Second,
	}
	detector := NewDetector(config)

	alertsCh := make(chan *AnomalyAlert, 10)
	detector.SetAlertOutput(alertsCh)

	err := detector.Start(ctx)
	require.NoError(t, err)
	defer detector.Stop()

	// Feed normal values for svc-a/latency with small variance
	latencyValues := []float64{99.0, 101.0, 100.0, 100.5, 99.5, 100.0, 101.0, 99.0}
	for i, v := range latencyValues {
		wr := &aggregator.WindowResult{
			Key:         aggregator.WindowKey{Service: "svc-a", Metric: "latency"},
			WindowStart: time.Now().Add(-time.Duration(8-i) * time.Second).UnixMilli(),
			WindowEnd:   time.Now().Add(-time.Duration(7-i) * time.Second).UnixMilli(),
			Count:       10,
			Sum:         v * 10,
			Avg:         v,
			Min:         v - 0.5,
			Max:         v + 0.5,
		}
		require.NoError(t, detector.Process(ctx, wr))
	}

	// Feed normal values for svc-b/cpu with small variance
	cpuValues := []float64{49.0, 51.0, 50.0, 50.5, 49.5, 50.0, 51.0, 49.0}
	for i, v := range cpuValues {
		wr := &aggregator.WindowResult{
			Key:         aggregator.WindowKey{Service: "svc-b", Metric: "cpu"},
			WindowStart: time.Now().Add(-time.Duration(8-i) * time.Second).UnixMilli(),
			WindowEnd:   time.Now().Add(-time.Duration(7-i) * time.Second).UnixMilli(),
			Count:       10,
			Sum:         v * 10,
			Avg:         v,
			Min:         v - 0.5,
			Max:         v + 0.5,
		}
		require.NoError(t, detector.Process(ctx, wr))
	}

	// No alerts yet
	select {
	case alert := <-alertsCh:
		t.Errorf("Unexpected alert: %+v", alert)
	case <-time.After(100 * time.Millisecond):
	}

	// Spike for svc-a/latency only
	spikeWr := &aggregator.WindowResult{
		Key:         aggregator.WindowKey{Service: "svc-a", Metric: "latency"},
		WindowStart: time.Now().UnixMilli(),
		WindowEnd:   time.Now().Add(time.Second).UnixMilli(),
		Count:       10,
		Sum:         1500.0,
		Avg:         150.0,
		Min:         148.0,
		Max:         152.0,
	}
	require.NoError(t, detector.Process(ctx, spikeWr))

	// Should get alert for svc-a/latency
	select {
	case alert := <-alertsCh:
		assert.Equal(t, "svc-a", alert.Key.Service)
		assert.Equal(t, "latency", alert.Key.Metric)
	case <-time.After(2 * time.Second):
		t.Fatal("Expected alert for svc-a/latency spike")
	}

	// No alert for svc-b/cpu
	select {
	case alert := <-alertsCh:
		t.Errorf("Unexpected alert for svc-b/cpu: %+v", alert)
	case <-time.After(200 * time.Millisecond):
		// Good
	}
}
