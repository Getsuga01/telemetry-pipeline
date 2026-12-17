package events

import (
	"encoding/json"
	"time"
)

// Event represents a telemetry event ingested via the API.
type Event struct {
	// ID is the unique identifier assigned by the buffer upon enqueue.
	ID string `json:"id,omitempty"`

	// TraceID is the distributed tracing identifier.
	TraceID string `json:"trace_id" validate:"required"`

	// Service is the name of the service that generated the event.
	Service string `json:"service" validate:"required"`

	// Metric is the name of the metric being reported.
	Metric string `json:"metric" validate:"required"`

	// Value is the metric value. Using pointer to detect missing field.
	Value *float64 `json:"value" validate:"required"`

	// Timestamp is the event timestamp in milliseconds since epoch.
	Timestamp int64 `json:"timestamp" validate:"required"`
}

// Validate checks if the event has all required fields.
func (e *Event) Validate() error {
	if e.TraceID == "" {
		return ErrMissingTraceID
	}
	if e.Service == "" {
		return ErrMissingService
	}
	if e.Metric == "" {
		return ErrMissingMetric
	}
	if e.Value == nil {
		return ErrMissingValue
	}
	if e.Timestamp <= 0 {
		return ErrInvalidTimestamp
	}
	return nil
}

// UnmarshalJSON implements custom JSON unmarshaling to handle missing value field.
func (e *Event) UnmarshalJSON(data []byte) error {
	// Use a temporary struct to detect missing fields
	type Alias Event
	aux := &struct {
		Value *float64 `json:"value"`
		*Alias
	}{
		Alias: (*Alias)(e),
	}
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	e.Value = aux.Value
	return nil
}

// GetValue returns the float64 value or 0 if nil.
func (e *Event) GetValue() float64 {
	if e.Value == nil {
		return 0
	}
	return *e.Value
}

// Event validation errors.
var (
	ErrMissingTraceID   = NewValidationError("trace_id is required")
	ErrMissingService   = NewValidationError("service is required")
	ErrMissingMetric    = NewValidationError("metric is required")
	ErrMissingValue     = NewValidationError("value is required")
	ErrInvalidTimestamp = NewValidationError("timestamp must be > 0")
	ErrInvalidJSON      = NewValidationError("invalid JSON payload")
	ErrValueNotNumeric  = NewValidationError("value must be a number")
)

// ValidationError represents a validation error.
type ValidationError struct {
	Message string
}

func NewValidationError(msg string) *ValidationError {
	return &ValidationError{Message: msg}
}

func (e *ValidationError) Error() string {
	return e.Message
}

// IsValidationError checks if an error is a validation error.
func IsValidationError(err error) bool {
	_, ok := err.(*ValidationError)
	return ok
}

// Now returns the current time in milliseconds since epoch.
func Now() int64 {
	return time.Now().UnixMilli()
}
