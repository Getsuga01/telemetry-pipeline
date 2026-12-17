package main

import (
	"context"
	"log"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/aggregator"
	"github.com/portifolio/telemetry-pipeline/internal/alert"
	"github.com/portifolio/telemetry-pipeline/internal/anomaly"
	"github.com/portifolio/telemetry-pipeline/internal/buffer"
	"github.com/portifolio/telemetry-pipeline/internal/config"
	"github.com/portifolio/telemetry-pipeline/internal/consumer"
	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/portifolio/telemetry-pipeline/internal/ingestion"
	"github.com/portifolio/telemetry-pipeline/internal/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/redis/go-redis/v9"
)

var (
	buildVersion = "dev"
	buildCommit  = "unknown"
	buildDate    = "unknown"
)

// aggregatorAdapter adapts the aggregator to the consumer.AggregatorChannel interface
type aggregatorAdapter struct {
	agg *aggregator.Aggregator
}

func newAggregatorAdapter(agg *aggregator.Aggregator) consumer.AggregatorChannel {
	return &aggregatorAdapter{agg: agg}
}

func (a *aggregatorAdapter) Send(ctx context.Context, event events.Event) error {
	return a.agg.Process(ctx, event)
}

func main() {
	cfg := config.Load()

	// Initialize Prometheus metrics with custom registry
	reg := prometheus.NewRegistry()
	reg.MustRegister(prometheus.NewGoCollector())
	reg.MustRegister(prometheus.NewProcessCollector(prometheus.ProcessCollectorOpts{}))

	// Initialize observability metrics
	metrics := observability.NewMetrics(reg)
	metrics.SetGoInfo(runtime.Version())

	// Initialize OpenTelemetry tracing
	tracer, err := observability.NewTracer(observability.TracerConfig{
		Enabled:      cfg.OTEL.Enabled,
		ServiceName:  cfg.OTEL.ServiceName,
		Endpoint:     cfg.OTEL.Endpoint,
		Insecure:     true,
		SamplingRate: 1.0,
	})
	if err != nil {
		log.Printf("Warning: Failed to initialize OpenTelemetry tracer: %v", err)
		// Continue without tracing
		tracer = &observability.Tracer{Enabled: false}
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := tracer.Shutdown(ctx); err != nil {
			log.Printf("Error shutting down tracer: %v", err)
		}
	}()

	// Initialize Redis client
	redisClient := redis.NewClient(&redis.Options{
		Addr:         cfg.Redis.Addr,
		Password:     cfg.Redis.Password,
		DB:           cfg.Redis.DB,
		PoolSize:     cfg.Redis.PoolSize,
		MinIdleConns: cfg.Redis.MinIdleConns,
	})

	// Test Redis connection
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := redisClient.Ping(ctx).Err(); err != nil {
		log.Fatalf("Failed to connect to Redis: %v", err)
	}
	log.Println("Connected to Redis")

	// Initialize Redis Stream buffer
	streamBuffer, err := buffer.NewRedisStream(buffer.RedisStreamConfig{
		Client:           redisClient,
		StreamKey:        cfg.Redis.StreamKey,
		ConsumerGroup:    cfg.Redis.ConsumerGroup,
		ConsumerName:     "api-" + string(rune(time.Now().UnixNano()%26+'a')),
		MaxCapacity:      10000,
		BlockTimeout:     5 * time.Second,
		ClaimMinIdleTime: 30 * time.Second,
	})
	if err != nil {
		log.Fatalf("Failed to create Redis Stream buffer: %v", err)
	}
	log.Println("Redis Stream buffer initialized")

	// Initialize ingestion handler
	ingestHandler := ingestion.NewIngestHandler(streamBuffer, ingestion.IngestHandlerConfig{
		BackpressureThreshold: 0.8,
	})
	ingestHandler.SetMetrics(metrics)
	ingestHandler.SetTracer(tracer)
	// Set backpressure limit based on buffer capacity
	ingestHandler.SetBackpressureLimit(10000)

	// Initialize alert sink
	alertSink, err := alert.NewAlertSink(alert.AlertSinkConfig{
		PostgresDSN:   cfg.Postgres.DSN,
		EnableLogging: true,
		LogPrefix:     "[ALERT]",
		BatchSize:     10,
		BatchTimeout:  5 * time.Second,
		Metrics:       metrics,
		Tracer:        tracer,
	})
	if err != nil {
		log.Fatalf("Failed to create alert sink: %v", err)
	}
	log.Println("Alert sink initialized")

	// Initialize anomaly detector
	detector := anomaly.NewDetector(anomaly.DetectorConfig{
		Method:        anomaly.ZScoreMethod,
		Threshold:     3.0,
		Alpha:         0.3,
		MinSamples:    10,
		WindowSize:    100,
		AlertCooldown: 5 * time.Second,
		Metrics:       metrics,
		Tracer:        tracer,
	})
	// Detector will output alerts to a channel
	alertCh := make(chan *anomaly.AnomalyAlert, 1000)
	detector.SetAlertOutput(alertCh)
	log.Println("Anomaly detector initialized")

	// Initialize aggregator
	agg := aggregator.NewAggregator(aggregator.AggregatorConfig{
		WindowSize:    1 * time.Second,
		GracePeriod:   500 * time.Millisecond,
		FlushInterval: 100 * time.Millisecond,
		OutputBuffer:  1000,
		Metrics:       metrics,
		Tracer:        tracer,
	})
	// Aggregator outputs window results to a channel
	windowResultsCh := make(chan *aggregator.WindowResult, 1000)
	agg.SetOutput(windowResultsCh)
	log.Println("Aggregator initialized")

	// Start alert sink
	alertCtx, alertCancel := context.WithCancel(context.Background())
	defer alertCancel()
	if err := alertSink.Start(alertCtx); err != nil {
		log.Fatalf("Failed to start alert sink: %v", err)
	}

	// Start anomaly detector
	detectorCtx, detectorCancel := context.WithCancel(context.Background())
	defer detectorCancel()
	if err := detector.Start(detectorCtx); err != nil {
		log.Fatalf("Failed to start anomaly detector: %v", err)
	}

	// Start aggregator
	aggCtx, aggCancel := context.WithCancel(context.Background())
	defer aggCancel()
	if err := agg.Start(aggCtx); err != nil {
		log.Fatalf("Failed to start aggregator: %v", err)
	}

	// Start consumer that feeds aggregator
	consumerConfig := consumer.ConsumerConfig{
		Buffer:            streamBuffer,
		AggregatorChan:    newAggregatorAdapter(agg),
		WorkerCount:       4,
		BatchSize:         100,
		BatchTimeout:      100 * time.Millisecond,
		ProcessingTimeout: 30 * time.Second,
		MaxRetries:        3,
		ClaimMinIdleTime:  30 * time.Second,
	}
	consumerInstance, err := consumer.NewConsumer(consumerConfig)
	if err != nil {
		log.Fatalf("Failed to create consumer: %v", err)
	}

	// Pass metrics and tracer to the worker pool after creation
	if consumerInstance.WorkerPool() != nil {
		consumerInstance.WorkerPool().SetMetrics(metrics)
		consumerInstance.WorkerPool().SetTracer(tracer)
	}

	consumerCtx, consumerCancel := context.WithCancel(context.Background())
	defer consumerCancel()
	if err := consumerInstance.Start(consumerCtx); err != nil {
		log.Fatalf("Failed to start consumer: %v", err)
	}
	log.Println("Consumer started")

	// Start a goroutine to pump aggregator output to detector
	go func() {
		for {
			select {
			case <-detectorCtx.Done():
				return
			case wr := <-windowResultsCh:
				if wr == nil {
					continue
				}
				if err := detector.Process(detectorCtx, wr); err != nil {
					log.Printf("Error processing window in detector: %v", err)
				}
			}
		}
	}()

	// Start a goroutine to pump detector alerts to alert sink
	go func() {
		for {
			select {
			case <-alertCtx.Done():
				return
			case alert := <-alertCh:
				if alert == nil {
					continue
				}
				select {
				case alertSink.AlertInput() <- alert:
				case <-alertCtx.Done():
					return
				}
			}
		}
	}()

	// Router with tracing middleware
	mux := ingestion.NewRouterWithObservability(ingestHandler, tracer, reg)

	server := &http.Server{
		Addr:         ":" + cfg.Server.Port,
		Handler:      mux,
		ReadTimeout:  cfg.Server.ReadTimeout,
		WriteTimeout: cfg.Server.WriteTimeout,
		IdleTimeout:  cfg.Server.IdleTimeout,
	}

	// Start server
	go func() {
		log.Printf("Starting telemetry-pipeline server on port %s (version: %s, commit: %s)", cfg.Server.Port, buildVersion, buildCommit)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("Server failed to start: %v", err)
		}
	}()

	// Wait for interrupt signal to gracefully shutdown
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit
	log.Println("Shutting down server...")

	// Cancel all contexts
	consumerCancel()
	aggCancel()
	detectorCancel()
	alertCancel()

	// Stop components gracefully
	consumerInstance.Stop()
	agg.Stop()
	detector.Stop()
	alertSink.Stop()

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := server.Shutdown(ctx); err != nil {
		log.Fatalf("Server forced to shutdown: %v", err)
	}

	log.Println("Server exited")
}
