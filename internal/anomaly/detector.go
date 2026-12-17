package anomaly

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/aggregator"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"go.opentelemetry.io/otel/trace"
)

// DetectionMethod represents the anomaly detection algorithm.
type DetectionMethod string

const (
	// ZScoreMethod uses z-score (standard score) for anomaly detection.
	ZScoreMethod DetectionMethod = "zscore"
	// EWMAMethod uses Exponentially Weighted Moving Average for anomaly detection.
	EWMAMethod DetectionMethod = "ewma"
)

// DetectorConfig holds configuration for the anomaly detector.
type DetectorConfig struct {
	// Method is the detection algorithm to use.
	Method DetectionMethod
	// Threshold is the z-score threshold for triggering an alert.
	Threshold float64
	// Alpha is the smoothing factor for EWMA (0 < alpha <= 1).
	Alpha float64
	// MinSamples is the minimum number of samples before detection starts.
	MinSamples int
	// WindowSize is the maximum number of historical windows to keep for stats.
	WindowSize int
	// AlertCooldown is the minimum time between alerts for the same key.
	AlertCooldown time.Duration
	// Metrics is the observability metrics instance.
	Metrics *observability.Metrics
	// Tracer is the observability tracer instance.
	Tracer *observability.Tracer
}

// DefaultDetectorConfig returns a default configuration.
func DefaultDetectorConfig() DetectorConfig {
	return DetectorConfig{
		Method:        ZScoreMethod,
		Threshold:     3.0,
		Alpha:         0.3,
		MinSamples:    10,
		WindowSize:    100,
		AlertCooldown: 5 * time.Second,
	}
}

// AnomalyAlert represents an anomaly detection alert.
type AnomalyAlert struct {
	Key       aggregator.WindowKey
	Timestamp int64
	Value     float64
	ZScore    float64
	Mean      float64
	StdDev    float64
	Method    DetectionMethod
	Window    *aggregator.WindowResult
}

// StatsTracker maintains running statistics for a key.
type StatsTracker struct {
	key         aggregator.WindowKey
	method      DetectionMethod
	values      []float64 // For z-score: recent window averages
	ewmaMean    float64   // For EWMA
	ewmaVar     float64   // For EWMA variance
	alpha       float64
	windowSize  int
	minSamples  int
	initialized bool
	lastAlert   time.Time
	mu          sync.Mutex
}

// NewStatsTracker creates a new stats tracker.
func NewStatsTracker(key aggregator.WindowKey, method DetectionMethod, alpha float64, windowSize, minSamples int) *StatsTracker {
	return &StatsTracker{
		key:        key,
		method:     method,
		values:     make([]float64, 0, windowSize),
		alpha:      alpha,
		windowSize: windowSize,
		minSamples: minSamples,
	}
}

// Add adds a new window average to the tracker (updates internal state).
func (st *StatsTracker) Add(value float64) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.method == EWMAMethod {
		if !st.initialized {
			st.ewmaMean = value
			st.ewmaVar = 0
			st.initialized = true
		} else {
			// Update EWMA mean
			diff := value - st.ewmaMean
			st.ewmaMean = st.alpha*value + (1-st.alpha)*st.ewmaMean
			// Update EWMA variance (using squared difference from old mean)
			st.ewmaVar = st.alpha*diff*diff + (1-st.alpha)*st.ewmaVar
		}
	} else {
		// Z-score method: keep rolling window of values
		st.values = append(st.values, value)
		if len(st.values) > st.windowSize {
			st.values = st.values[1:]
		}
	}
}

// CheckAndAdd computes z-score using current state, then updates with the new value.
// Returns (zScore, mean, stdDev, shouldAlert).
// For EWMA, uses pre-update mean/variance for z-score calculation.
func (st *StatsTracker) CheckAndAdd(value float64, threshold float64) (float64, float64, float64, bool) {
	st.mu.Lock()
	defer st.mu.Unlock()

	var zScore, mean, stdDev float64
	shouldAlert := false

	if st.method == EWMAMethod {
		if !st.initialized {
			// First value - initialize but don't alert
			st.ewmaMean = value
			st.ewmaVar = 0
			st.initialized = true
			return 0, value, 0, false
		}

		// Compute z-score using PRE-UPDATE mean and variance
		stdDev = math.Sqrt(st.ewmaVar)
		if stdDev > 0 {
			zScore = (value - st.ewmaMean) / stdDev
			mean = st.ewmaMean
			shouldAlert = math.Abs(zScore) >= threshold
		} else {
			zScore = 0
			mean = st.ewmaMean
			shouldAlert = false
		}

		// Now update with the new value
		diff := value - st.ewmaMean
		st.ewmaMean = st.alpha*value + (1-st.alpha)*st.ewmaMean
		st.ewmaVar = st.alpha*diff*diff + (1-st.alpha)*st.ewmaVar

		return zScore, mean, stdDev, shouldAlert
	}

	// Z-score method: check against historical values, then add
	if len(st.values) >= st.minSamples {
		n := float64(len(st.values))
		var sum, sumSq float64
		for _, v := range st.values {
			sum += v
			sumSq += v * v
		}
		mean = sum / n
		variance := sumSq/n - mean*mean
		if variance < 0 {
			variance = 0
		}
		stdDev = math.Sqrt(variance)
		if stdDev > 0 {
			zScore = (value - mean) / stdDev
			shouldAlert = math.Abs(zScore) >= threshold
		}
	}

	// Add to rolling window
	st.values = append(st.values, value)
	if len(st.values) > st.windowSize {
		st.values = st.values[1:]
	}

	return zScore, mean, stdDev, shouldAlert
}

// ComputeZScore computes the z-score for a value.
func (st *StatsTracker) ComputeZScore(value float64) (float64, float64, float64) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.method == EWMAMethod {
		if !st.initialized || len(st.values) < st.minSamples {
			return 0, st.ewmaMean, 0
		}
		stdDev := math.Sqrt(st.ewmaVar)
		if stdDev == 0 {
			return 0, st.ewmaMean, 0
		}
		z := (value - st.ewmaMean) / stdDev
		return z, st.ewmaMean, stdDev
	}

	// Z-score method
	if len(st.values) < st.minSamples {
		return 0, 0, 0
	}

	// Compute mean and std dev of historical values
	n := float64(len(st.values))
	var sum, sumSq float64
	for _, v := range st.values {
		sum += v
		sumSq += v * v
	}
	mean := sum / n
	variance := sumSq/n - mean*mean
	if variance < 0 {
		variance = 0 // Numerical stability
	}
	stdDev := math.Sqrt(variance)
	if stdDev == 0 {
		return 0, mean, 0
	}
	z := (value - mean) / stdDev
	return z, mean, stdDev
}

// CanAlert checks if enough time has passed since the last alert.
func (st *StatsTracker) CanAlert(cooldown time.Duration) bool {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.lastAlert.IsZero() {
		return true
	}
	return time.Since(st.lastAlert) >= cooldown
}

// RecordAlert records that an alert was fired.
func (st *StatsTracker) RecordAlert() {
	st.mu.Lock()
	defer st.mu.Unlock()
	st.lastAlert = time.Now()
}

// GetKey returns the key for this tracker.
func (st *StatsTracker) GetKey() aggregator.WindowKey {
	return st.key
}

// Detector detects anomalies in windowed aggregations.
type Detector struct {
	config   DetectorConfig
	trackers map[aggregator.WindowKey]*StatsTracker
	alertCh  chan *AnomalyAlert
	stopCh   chan struct{}
	wg       sync.WaitGroup
	started  bool
	mu       sync.Mutex
}

// NewDetector creates a new anomaly detector.
func NewDetector(config DetectorConfig) *Detector {
	if config.Threshold <= 0 {
		config.Threshold = 3.0
	}
	if config.Alpha <= 0 || config.Alpha > 1 {
		config.Alpha = 0.3
	}
	if config.MinSamples <= 0 {
		config.MinSamples = 10
	}
	if config.WindowSize <= 0 {
		config.WindowSize = 100
	}
	if config.AlertCooldown <= 0 {
		config.AlertCooldown = 5 * time.Second
	}

	return &Detector{
		config:   config,
		trackers: make(map[aggregator.WindowKey]*StatsTracker),
		alertCh:  make(chan *AnomalyAlert, 100),
		stopCh:   make(chan struct{}),
	}
}

// SetAlertOutput sets the output channel for alerts.
func (d *Detector) SetAlertOutput(ch chan *AnomalyAlert) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.alertCh = ch
}

// Start begins the detector.
func (d *Detector) Start(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	if d.started {
		return nil
	}

	d.started = true
	return nil
}

// Stop gracefully stops the detector.
func (d *Detector) Stop() {
	d.mu.Lock()
	if !d.started {
		d.mu.Unlock()
		return
	}
	d.started = false
	close(d.stopCh)
	d.mu.Unlock()

	d.wg.Wait()
	close(d.alertCh)
}

// Process processes a window result and checks for anomalies.
func (d *Detector) Process(ctx context.Context, wr *aggregator.WindowResult) error {
	if wr == nil || wr.Count == 0 {
		return nil
	}

	processStartTime := time.Now()

	// Start trace span for anomaly detection
	var span trace.Span
	if d.config.Tracer != nil && d.config.Tracer.Enabled {
		ctx, span = d.config.Tracer.StartSpanWithAttributes(ctx, "anomaly.detector.process",
			observability.StringAttribute("service", wr.Key.Service),
			observability.StringAttribute("metric", wr.Key.Metric),
			observability.Float64Attribute("window_avg", wr.Avg),
			observability.IntAttribute("window_count", int(wr.Count)),
		)
		defer span.End()
	}

	key := wr.Key
	value := wr.Avg

	d.mu.Lock()
	tracker, ok := d.trackers[key]
	if !ok {
		tracker = NewStatsTracker(key, d.config.Method, d.config.Alpha, d.config.WindowSize, d.config.MinSamples)
		d.trackers[key] = tracker
	}
	d.mu.Unlock()

	// Check for anomaly and update tracker atomically
	zScore, mean, stdDev, shouldAlert := tracker.CheckAndAdd(value, d.config.Threshold)

	// Record metrics
	if d.config.Metrics != nil {
		d.config.Metrics.RecordDetectorLatency(wr.Key.Service, time.Since(processStartTime).Seconds())
		d.config.Metrics.UpdateZScore(wr.Key.Service, wr.Key.Metric, zScore)

		if shouldAlert && tracker.CanAlert(d.config.AlertCooldown) {
			d.config.Metrics.RecordAnomaly(wr.Key.Service, wr.Key.Metric, string(d.config.Method))
			d.config.Metrics.RecordDetectorCheck("anomaly")
		} else {
			d.config.Metrics.RecordDetectorCheck("normal")
		}
	}

	if shouldAlert && tracker.CanAlert(d.config.AlertCooldown) {
		alert := &AnomalyAlert{
			Key:       key,
			Timestamp: time.Now().UnixMilli(),
			Value:     value,
			ZScore:    zScore,
			Mean:      mean,
			StdDev:    stdDev,
			Method:    d.config.Method,
			Window:    wr,
		}
		tracker.RecordAlert()

		if d.config.Tracer != nil {
			observability.SetAttributes(ctx,
				observability.StringAttribute("alert", "true"),
				observability.Float64Attribute("z_score", zScore),
				observability.Float64Attribute("mean", mean),
				observability.Float64Attribute("std_dev", stdDev),
				observability.StringAttribute("method", string(d.config.Method)),
			)
		}

		select {
		case d.alertCh <- alert:
		case <-d.stopCh:
			return context.Canceled
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return nil
}

// AlertOutput returns the alert output channel.
func (d *Detector) AlertOutput() <-chan *AnomalyAlert {
	return d.alertCh
}
