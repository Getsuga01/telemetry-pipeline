package aggregator

import (
	"sync"
	"time"
)

// WindowKey uniquely identifies a window by service and metric.
type WindowKey struct {
	Service string
	Metric  string
}

// WindowAggregation holds the running aggregation state for a window.
type WindowAggregation struct {
	Key         WindowKey
	WindowStart int64 // Unix milliseconds
	WindowEnd   int64 // Unix milliseconds (exclusive)
	Count       int64
	Sum         float64
	Min         float64
	Max         float64
	closed      bool
	mu          sync.Mutex
}

// NewWindowAggregation creates a new window aggregation.
func NewWindowAggregation(key WindowKey, windowStart, windowEnd int64) *WindowAggregation {
	return &WindowAggregation{
		Key:         key,
		WindowStart: windowStart,
		WindowEnd:   windowEnd,
		Count:       0,
		Sum:         0,
		Min:         0, // Will be set on first add
		Max:         0, // Will be set on first add
		closed:      false,
	}
}

// Add adds a value to the window aggregation.
func (w *WindowAggregation) Add(value float64) {
	w.mu.Lock()
	defer w.mu.Unlock()

	if w.closed {
		return // Ignore adds to closed window
	}

	if w.Count == 0 {
		w.Min = value
		w.Max = value
	} else {
		if value < w.Min {
			w.Min = value
		}
		if value > w.Max {
			w.Max = value
		}
	}
	w.Count++
	w.Sum += value
}

// Avg returns the average value.
func (w *WindowAggregation) Avg() float64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.Count == 0 {
		return 0
	}
	return w.Sum / float64(w.Count)
}

// Close marks the window as closed and returns the final result.
func (w *WindowAggregation) Close() *WindowResult {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	return w.toResult()
}

// toResult converts the aggregation to a WindowResult (must hold lock).
func (w *WindowAggregation) toResult() *WindowResult {
	avg := float64(0)
	if w.Count > 0 {
		avg = w.Sum / float64(w.Count)
	}
	return &WindowResult{
		Key:         w.Key,
		WindowStart: w.WindowStart,
		WindowEnd:   w.WindowEnd,
		Count:       w.Count,
		Sum:         w.Sum,
		Avg:         avg,
		Min:         w.Min,
		Max:         w.Max,
	}
}

// IsClosed returns true if the window is closed.
func (w *WindowAggregation) IsClosed() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.closed
}

// WindowResult represents a completed window aggregation.
type WindowResult struct {
	Key         WindowKey
	WindowStart int64
	WindowEnd   int64
	Count       int64
	Sum         float64
	Avg         float64
	Min         float64
	Max         float64
}

// WindowManager manages tumbling windows with late-event grace period.
type WindowManager struct {
	windows     map[WindowKey]map[int64]*WindowAggregation // key -> windowStart -> aggregation
	mu          sync.RWMutex
	windowSize  time.Duration
	gracePeriod time.Duration
	nowFunc     func() int64 // For testing
}

// NewWindowManager creates a new window manager.
func NewWindowManager(windowSize, gracePeriod time.Duration) *WindowManager {
	return &WindowManager{
		windows:     make(map[WindowKey]map[int64]*WindowAggregation),
		windowSize:  windowSize,
		gracePeriod: gracePeriod,
		nowFunc:     func() int64 { return time.Now().UnixMilli() },
	}
}

// SetNowFunc sets a custom time function (for testing).
func (wm *WindowManager) SetNowFunc(f func() int64) {
	wm.nowFunc = f
}

// GetWindow returns the window for the given key and timestamp.
// Implements extended window semantics (allowed lateness):
//   - Events are assigned to their natural window based on timestamp
//   - A window accepts events with timestamps in [window_start, window_end + grace_period)
//   - This creates an overlap region where events could go to either window;
//     they are assigned to the earlier window (the one "still open" due to grace period)
func (wm *WindowManager) GetWindow(key WindowKey, timestamp int64) *WindowAggregation {
	wm.mu.Lock()
	defer wm.mu.Unlock()

	windowStart := wm.getWindowStart(timestamp)
	windowEnd := windowStart + wm.windowSize.Milliseconds()

	// Check if there's an existing window for this key/start
	keyWindows, ok := wm.windows[key]
	if !ok {
		keyWindows = make(map[int64]*WindowAggregation)
		wm.windows[key] = keyWindows
	}

	// Check if window exists
	if wa, ok := keyWindows[windowStart]; ok {
		return wa
	}

	// Check if timestamp falls within the grace period of the previous window
	// Previous window's acceptance range: [prevWindowStart, prevWindowEnd + gracePeriod)
	prevWindowStart := windowStart - wm.windowSize.Milliseconds()
	if prevWA, ok := keyWindows[prevWindowStart]; ok {
		prevWindowEnd := prevWindowStart + wm.windowSize.Milliseconds()
		graceEnd := prevWindowEnd + wm.gracePeriod.Milliseconds()
		// If timestamp is in [prevWindowEnd, graceEnd), add to previous window (allowed lateness)
		if timestamp >= prevWindowEnd && timestamp < graceEnd && !prevWA.IsClosed() {
			return prevWA
		}
	}

	// Check if the natural window for this timestamp is already closed
	// A window is closed when now - gracePeriod >= windowEnd
	now := wm.nowFunc()
	if windowEnd <= now-wm.gracePeriod.Milliseconds() {
		// Window is closed - event is too late
		return nil
	}

	// Create new window for the natural time range
	wa := NewWindowAggregation(key, windowStart, windowEnd)
	keyWindows[windowStart] = wa
	return wa
}

// getWindowStart returns the window start timestamp for a given timestamp.
func (wm *WindowManager) getWindowStart(timestamp int64) int64 {
	windowSizeMs := wm.windowSize.Milliseconds()
	return timestamp - (timestamp % windowSizeMs)
}

// CloseExpiredWindows closes all windows that have ended before (now - gracePeriod)
// and returns their results.
func (wm *WindowManager) CloseExpiredWindows() []*WindowResult {
	wm.mu.Lock()
	defer wm.mu.Unlock()

	now := wm.nowFunc()
	cutoff := now - wm.gracePeriod.Milliseconds()
	var results []*WindowResult

	for key, keyWindows := range wm.windows {
		for windowStart, wa := range keyWindows {
			windowEnd := windowStart + wm.windowSize.Milliseconds()
			if windowEnd <= cutoff && !wa.IsClosed() {
				results = append(results, wa.Close())
			}
		}
		// Clean up fully closed old windows to prevent memory leak
		wm.cleanupClosedWindows(key)
	}

	return results
}

// cleanupClosedWindows removes closed windows that are old enough.
func (wm *WindowManager) cleanupClosedWindows(key WindowKey) {
	keyWindows := wm.windows[key]
	cutoff := wm.nowFunc() - wm.gracePeriod.Milliseconds() - wm.windowSize.Milliseconds()*2
	for windowStart, wa := range keyWindows {
		if wa.IsClosed() {
			windowEnd := windowStart + wm.windowSize.Milliseconds()
			if windowEnd < cutoff {
				delete(keyWindows, windowStart)
			}
		}
	}
	if len(keyWindows) == 0 {
		delete(wm.windows, key)
	}
}

// GetOpenWindowCount returns the number of open (unclosed) windows.
func (wm *WindowManager) GetOpenWindowCount() int {
	wm.mu.RLock()
	defer wm.mu.RUnlock()

	count := 0
	for _, keyWindows := range wm.windows {
		for _, wa := range keyWindows {
			if !wa.IsClosed() {
				count++
			}
		}
	}
	return count
}
