package ingestion

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ptr(f float64) *float64 {
	return &f
}

// TestIngestHandler_Backpressure tests that the handler returns 202 until buffer threshold, then 429
func TestIngestHandler_Backpressure(t *testing.T) {
	// Create a buffer with small capacity for testing
	buf := buffer.NewInMemoryBuffer(10)
	defer buf.Close()

	handler := NewIngestHandler(buf, IngestHandlerConfig{
		BackpressureThreshold: 0.8, // 80% capacity = 8 events
	})
	handler.SetBackpressureLimit(10) // Set the actual capacity

	router := NewRouter(handler)

	// Post events up to threshold (8 events should return 202)
	for i := 0; i < 8; i++ {
		event := events.Event{
			TraceID:   "trace-" + string(rune('0'+i)),
			Service:   "test-service",
			Metric:    "latency_ms",
			Value:     ptr(float64(i * 10)),
			Timestamp: time.Now().UnixMilli(),
		}
		body, _ := json.Marshal(event)

		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		router.ServeHTTP(w, req)

		assert.Equal(t, http.StatusAccepted, w.Code, "Event %d should return 202", i)
	}

	// Next events should return 429 (buffer at/near capacity)
	for i := 8; i < 12; i++ {
		event := events.Event{
			TraceID:   "trace-overflow-" + string(rune('0'+i)),
			Service:   "test-service",
			Metric:    "latency_ms",
			Value:     ptr(float64(i * 10)),
			Timestamp: time.Now().UnixMilli(),
		}
		body, _ := json.Marshal(event)

		req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()

		router.ServeHTTP(w, req)

		assert.Equal(t, http.StatusTooManyRequests, w.Code, "Event %d should return 429", i)
	}

	// Verify all enqueued events are retrievable from buffer
	ctx := context.Background()
	eventsList, err := buf.Dequeue(ctx, 20)
	require.NoError(t, err)
	assert.Equal(t, 8, len(eventsList), "Should have 8 enqueued events")
}

// TestIngestHandler_InvalidPayload tests validation of event schema
func TestIngestHandler_InvalidPayload(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	defer buf.Close()

	handler := NewIngestHandler(buf, IngestHandlerConfig{
		BackpressureThreshold: 0.8,
	})
	handler.SetBackpressureLimit(100) // Set high limit to avoid backpressure
	router := NewRouter(handler)

	testCases := []struct {
		name       string
		body       string
		expectCode int
	}{
		{
			name:       "missing trace_id",
			body:       `{"service":"test","metric":"latency","value":10,"timestamp":1234567890}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "missing service",
			body:       `{"trace_id":"abc","metric":"latency","value":10,"timestamp":1234567890}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "missing metric",
			body:       `{"trace_id":"abc","service":"test","value":10,"timestamp":1234567890}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "missing value",
			body:       `{"trace_id":"abc","service":"test","metric":"latency","timestamp":1234567890}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "missing timestamp",
			body:       `{"trace_id":"abc","service":"test","metric":"latency","value":10}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "invalid JSON",
			body:       `{"trace_id":"abc","service":"test","metric":"latency","value":10,"timestamp":}`,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "empty body",
			body:       ``,
			expectCode: http.StatusBadRequest,
		},
		{
			name:       "value as string instead of number",
			body:       `{"trace_id":"abc","service":"test","metric":"latency","value":"ten","timestamp":1234567890}`,
			expectCode: http.StatusBadRequest,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewBufferString(tc.body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()

			router.ServeHTTP(w, req)

			assert.Equal(t, tc.expectCode, w.Code)
		})
	}
}

// TestIngestHandler_ValidEvent tests successful ingestion
func TestIngestHandler_ValidEvent(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	defer buf.Close()

	handler := NewIngestHandler(buf, IngestHandlerConfig{
		BackpressureThreshold: 0.8,
	})
	handler.SetBackpressureLimit(100) // Set high limit to avoid backpressure
	router := NewRouter(handler)

	event := events.Event{
		TraceID:   "trace-valid-123",
		Service:   "api-gateway",
		Metric:    "request_duration_ms",
		Value:     ptr(125.5),
		Timestamp: time.Now().UnixMilli(),
	}
	body, _ := json.Marshal(event)

	req := httptest.NewRequest(http.MethodPost, "/ingest", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusAccepted, w.Code)

	// Verify event was enqueued
	ctx := context.Background()
	eventsList, err := buf.Dequeue(ctx, 10)
	require.NoError(t, err)
	require.Len(t, eventsList, 1)

	assert.Equal(t, event.TraceID, eventsList[0].TraceID)
	assert.Equal(t, event.Service, eventsList[0].Service)
	assert.Equal(t, event.Metric, eventsList[0].Metric)
	assert.Equal(t, *event.Value, *eventsList[0].Value)
}

// TestIngestHandler_HealthEndpoint tests the health check endpoint
func TestIngestHandler_HealthEndpoint(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	defer buf.Close()

	handler := NewIngestHandler(buf, IngestHandlerConfig{
		BackpressureThreshold: 0.8,
	})
	router := NewRouter(handler)

	req := httptest.NewRequest(http.MethodGet, "/health", nil)
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), "healthy")
}

// TestIngestHandler_MetricsEndpoint tests the Prometheus metrics endpoint
func TestIngestHandler_MetricsEndpoint(t *testing.T) {
	buf := buffer.NewInMemoryBuffer(100)
	defer buf.Close()

	handler := NewIngestHandler(buf, IngestHandlerConfig{
		BackpressureThreshold: 0.8,
	})
	router := NewRouter(handler)

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	w := httptest.NewRecorder()

	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Header().Get("Content-Type"), "text/plain")
}
