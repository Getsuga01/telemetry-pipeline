package alert

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/anomaly"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"go.opentelemetry.io/otel/trace"

	_ "github.com/jackc/pgx/v5/stdlib"
)

// AlertSinkConfig holds configuration for the alert sink.
type AlertSinkConfig struct {
	// PostgresDSN is the PostgreSQL connection string.
	PostgresDSN string
	// EnableLogging enables log-based alerting (simulates email/webhook).
	EnableLogging bool
	// LogPrefix is the prefix for log entries.
	LogPrefix string
	// BatchSize is the number of alerts to batch before writing to DB.
	BatchSize int
	// BatchTimeout is the max time to wait before flushing a partial batch.
	BatchTimeout time.Duration
	// Metrics is the observability metrics instance.
	Metrics *observability.Metrics
	// Tracer is the observability tracer instance.
	Tracer *observability.Tracer
}

// DefaultAlertSinkConfig returns a default configuration.
func DefaultAlertSinkConfig() AlertSinkConfig {
	return AlertSinkConfig{
		PostgresDSN:   "postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable",
		EnableLogging: true,
		LogPrefix:     "[ALERT]",
		BatchSize:     10,
		BatchTimeout:  5 * time.Second,
	}
}

// AlertSink consumes anomaly alerts and stores them (PostgreSQL + log).
type AlertSink struct {
	config     AlertSinkConfig
	db         *sql.DB
	alertCh    chan *anomaly.AnomalyAlert
	batch      []*anomaly.AnomalyAlert
	batchMu    sync.Mutex
	flushTimer *time.Timer
	stopCh     chan struct{}
	wg         sync.WaitGroup
	started    bool
	mu         sync.Mutex
}

// NewAlertSink creates a new alert sink.
func NewAlertSink(config AlertSinkConfig) (*AlertSink, error) {
	if config.PostgresDSN == "" {
		config.PostgresDSN = "postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable"
	}
	if config.BatchSize <= 0 {
		config.BatchSize = 10
	}
	if config.BatchTimeout <= 0 {
		config.BatchTimeout = 5 * time.Second
	}
	if config.LogPrefix == "" {
		config.LogPrefix = "[ALERT]"
	}

	var db *sql.DB
	var err error
	if config.PostgresDSN != "" {
		db, err = sql.Open("pgx", config.PostgresDSN)
		if err != nil {
			return nil, fmt.Errorf("failed to open database: %w", err)
		}
		// Test connection
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to connect to database: %w", err)
		}
		// Create table if not exists
		if err := createAlertsTable(ctx, db); err != nil {
			db.Close()
			return nil, fmt.Errorf("failed to create alerts table: %w", err)
		}
	}

	return &AlertSink{
		config:  config,
		db:      db,
		alertCh: make(chan *anomaly.AnomalyAlert, 1000),
		batch:   make([]*anomaly.AnomalyAlert, 0, config.BatchSize),
		stopCh:  make(chan struct{}),
	}, nil
}

// createAlertsTable creates the anomalies table if it doesn't exist.
func createAlertsTable(ctx context.Context, db *sql.DB) error {
	query := `
	CREATE TABLE IF NOT EXISTS anomalies (
		id BIGSERIAL PRIMARY KEY,
		service VARCHAR(255) NOT NULL,
		metric VARCHAR(255) NOT NULL,
		timestamp BIGINT NOT NULL,
		value DOUBLE PRECISION NOT NULL,
		z_score DOUBLE PRECISION NOT NULL,
		mean DOUBLE PRECISION NOT NULL,
		std_dev DOUBLE PRECISION NOT NULL,
		method VARCHAR(50) NOT NULL,
		window_start BIGINT NOT NULL,
		window_end BIGINT NOT NULL,
		window_count BIGINT NOT NULL,
		window_sum DOUBLE PRECISION NOT NULL,
		window_min DOUBLE PRECISION NOT NULL,
		window_max DOUBLE PRECISION NOT NULL,
		created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
	);
	CREATE INDEX IF NOT EXISTS idx_anomalies_service_metric ON anomalies(service, metric);
	CREATE INDEX IF NOT EXISTS idx_anomalies_timestamp ON anomalies(timestamp);
	`
	_, err := db.ExecContext(ctx, query)
	return err
}

// SetAlertInput sets the input channel for alerts.
func (s *AlertSink) SetAlertInput(ch chan *anomaly.AnomalyAlert) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.alertCh = ch
}

// Start begins the alert sink processing loop.
func (s *AlertSink) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.started {
		return nil
	}

	s.started = true
	s.flushTimer = time.NewTimer(s.config.BatchTimeout)

	s.wg.Add(1)
	go s.processLoop(ctx)

	return nil
}

// Stop gracefully stops the alert sink, flushing any pending alerts.
func (s *AlertSink) Stop() {
	s.mu.Lock()
	if !s.started {
		s.mu.Unlock()
		return
	}
	s.started = false
	close(s.stopCh)
	if s.flushTimer != nil {
		s.flushTimer.Stop()
	}
	s.mu.Unlock()

	s.wg.Wait()

	// Flush any remaining alerts
	s.flushBatch()
}

// AlertInput returns the alert input channel.
func (s *AlertSink) AlertInput() chan<- *anomaly.AnomalyAlert {
	return s.alertCh
}

// processLoop processes incoming alerts.
func (s *AlertSink) processLoop(ctx context.Context) {
	defer s.wg.Done()

	for {
		select {
		case <-s.stopCh:
			return
		case <-ctx.Done():
			return
		case alert := <-s.alertCh:
			if alert == nil {
				continue
			}
			s.addToBatch(alert)
		case <-s.flushTimer.C:
			s.flushBatch()
			s.flushTimer.Reset(s.config.BatchTimeout)
		}
	}
}

// addToBatch adds an alert to the batch and flushes if batch is full.
func (s *AlertSink) addToBatch(alert *anomaly.AnomalyAlert) {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()

	s.batch = append(s.batch, alert)

	// Log-based alerting (simulates email/webhook)
	if s.config.EnableLogging {
		s.logAlert(alert)
	}

	if len(s.batch) >= s.config.BatchSize {
		s.flushBatchUnsafe()
	}
}

// flushBatch flushes the current batch to PostgreSQL.
func (s *AlertSink) flushBatch() {
	s.batchMu.Lock()
	defer s.batchMu.Unlock()
	s.flushBatchUnsafe()
}

// flushBatchUnsafe flushes the batch (must hold batchMu).
func (s *AlertSink) flushBatchUnsafe() {
	if len(s.batch) == 0 || s.db == nil {
		s.batch = s.batch[:0]
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	batchStartTime := time.Now()
	batchSize := len(s.batch)

	// Start trace span for batch write
	var span trace.Span
	if s.config.Tracer != nil && s.config.Tracer.Enabled {
		ctx, span = s.config.Tracer.StartSpanWithAttributes(ctx, "alert_sink.flush_batch",
			observability.IntAttribute("batch_size", batchSize),
		)
		defer span.End()
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		log.Printf("%s Failed to begin transaction: %v", s.config.LogPrefix, err)
		if s.config.Metrics != nil {
			s.config.Metrics.RecordAlertFailed("tx_begin_failed")
		}
		if s.config.Tracer != nil {
			observability.RecordError(ctx, err)
		}
		return
	}

	stmt, err := tx.PrepareContext(ctx, `
		INSERT INTO anomalies (
			service, metric, timestamp, value, z_score, mean, std_dev, method,
			window_start, window_end, window_count, window_sum, window_min, window_max
		) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
	`)
	if err != nil {
		log.Printf("%s Failed to prepare statement: %v", s.config.LogPrefix, err)
		if s.config.Metrics != nil {
			s.config.Metrics.RecordAlertFailed("stmt_prepare_failed")
		}
		if s.config.Tracer != nil {
			observability.RecordError(ctx, err)
		}
		tx.Rollback()
		return
	}
	defer stmt.Close()

	for _, alert := range s.batch {
		var windowStart, windowEnd, windowCount int64
		var windowSum, windowMin, windowMax float64
		if alert.Window != nil {
			windowStart = alert.Window.WindowStart
			windowEnd = alert.Window.WindowEnd
			windowCount = alert.Window.Count
			windowSum = alert.Window.Sum
			windowMin = alert.Window.Min
			windowMax = alert.Window.Max
		}

		_, err := stmt.ExecContext(ctx,
			alert.Key.Service,
			alert.Key.Metric,
			alert.Timestamp,
			alert.Value,
			alert.ZScore,
			alert.Mean,
			alert.StdDev,
			string(alert.Method),
			windowStart,
			windowEnd,
			windowCount,
			windowSum,
			windowMin,
			windowMax,
		)
		if err != nil {
			log.Printf("%s Failed to insert alert: %v", s.config.LogPrefix, err)
			if s.config.Metrics != nil {
				s.config.Metrics.RecordAlertFailed("insert_failed")
			}
			if s.config.Tracer != nil {
				observability.RecordError(ctx, err)
			}
			tx.Rollback()
			return
		}
	}

	if err := tx.Commit(); err != nil {
		log.Printf("%s Failed to commit transaction: %v", s.config.LogPrefix, err)
		if s.config.Metrics != nil {
			s.config.Metrics.RecordAlertFailed("tx_commit_failed")
		}
		if s.config.Tracer != nil {
			observability.RecordError(ctx, err)
		}
		return
	}

	// Record success metrics
	if s.config.Metrics != nil {
		for _, alert := range s.batch {
			s.config.Metrics.RecordAlertStored(alert.Key.Service, alert.Key.Metric)
		}
		s.config.Metrics.RecordAlertBatchDuration(time.Since(batchStartTime).Seconds())
		s.config.Metrics.RecordAlertBatchSize(float64(batchSize))
	}

	if s.config.Tracer != nil {
		observability.SetAttributes(ctx,
			observability.StringAttribute("status", "success"),
			observability.Float64Attribute("duration_seconds", time.Since(batchStartTime).Seconds()),
		)
	}

	// Clear batch
	s.batch = s.batch[:0]
}

// logAlert logs an alert (simulates email/webhook notification).
func (s *AlertSink) logAlert(alert *anomaly.AnomalyAlert) {
	alertJSON, _ := json.Marshal(alert)
	log.Printf("%s Anomaly detected: %s", s.config.LogPrefix, string(alertJSON))
}

// GetStoredAlerts retrieves stored anomalies from the database (for testing/verification).
func (s *AlertSink) GetStoredAlerts(ctx context.Context, limit int) ([]*StoredAlert, error) {
	if s.db == nil {
		return nil, fmt.Errorf("database not configured")
	}

	query := `
		SELECT id, service, metric, timestamp, value, z_score, mean, std_dev, method,
		       window_start, window_end, window_count, window_sum, window_min, window_max, created_at
		FROM anomalies
		ORDER BY timestamp DESC
		LIMIT $1
	`
	rows, err := s.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var alerts []*StoredAlert
	for rows.Next() {
		var a StoredAlert
		err := rows.Scan(
			&a.ID, &a.Service, &a.Metric, &a.Timestamp, &a.Value,
			&a.ZScore, &a.Mean, &a.StdDev, &a.Method,
			&a.WindowStart, &a.WindowEnd, &a.WindowCount, &a.WindowSum, &a.WindowMin, &a.WindowMax,
			&a.CreatedAt,
		)
		if err != nil {
			return nil, err
		}
		alerts = append(alerts, &a)
	}
	return alerts, rows.Err()
}

// StoredAlert represents an alert stored in the database.
type StoredAlert struct {
	ID          int64
	Service     string
	Metric      string
	Timestamp   int64
	Value       float64
	ZScore      float64
	Mean        float64
	StdDev      float64
	Method      string
	WindowStart int64
	WindowEnd   int64
	WindowCount int64
	WindowSum   float64
	WindowMin   float64
	WindowMax   float64
	CreatedAt   time.Time
}

// AlertInputChannel returns a channel for sending alerts (implements anomaly.AlertReceiver).
type AlertInputChannel chan *anomaly.AnomalyAlert

// Receive implements the anomaly.AlertReceiver interface.
func (c AlertInputChannel) Receive(ctx context.Context, alert *anomaly.AnomalyAlert) error {
	select {
	case c <- alert:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
