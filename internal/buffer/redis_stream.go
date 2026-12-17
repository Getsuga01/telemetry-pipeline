package buffer

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"sync"
	"time"

	"github.com/portifolio/telemetry-pipeline/internal/events"
	"github.com/redis/go-redis/v9"
)

var (
	// ErrConsumerGroupExists is returned when consumer group already exists.
	ErrConsumerGroupExists = errors.New("consumer group already exists")
)

// RedisStreamConfig holds configuration for Redis Stream buffer.
type RedisStreamConfig struct {
	// Client is the Redis client.
	Client *redis.Client
	// StreamKey is the Redis Stream key name.
	StreamKey string
	// ConsumerGroup is the consumer group name.
	ConsumerGroup string
	// ConsumerName is the unique consumer name.
	ConsumerName string
	// MaxCapacity is the maximum number of pending entries before backpressure.
	MaxCapacity int64
	// BlockTimeout is how long to block on XREADGROUP.
	BlockTimeout time.Duration
	// ClaimMinIdleTime is minimum idle time before claiming pending messages.
	ClaimMinIdleTime time.Duration
}

// RedisStream implements Buffer using Redis Streams.
type RedisStream struct {
	client           *redis.Client
	streamKey        string
	consumerGroup    string
	consumerName     string
	maxCapacity      int64
	blockTimeout     time.Duration
	claimMinIdleTime time.Duration
	closed           bool
	mu               sync.RWMutex
}

// NewRedisStream creates a new Redis Stream buffer.
func NewRedisStream(config RedisStreamConfig) (*RedisStream, error) {
	if config.Client == nil {
		return nil, errors.New("redis client is required")
	}
	if config.StreamKey == "" {
		config.StreamKey = "telemetry:events"
	}
	if config.ConsumerGroup == "" {
		config.ConsumerGroup = "telemetry-workers"
	}
	if config.ConsumerName == "" {
		config.ConsumerName = "consumer-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	}
	if config.MaxCapacity <= 0 {
		config.MaxCapacity = 10000
	}
	if config.BlockTimeout <= 0 {
		config.BlockTimeout = 5 * time.Second
	}
	if config.ClaimMinIdleTime <= 0 {
		config.ClaimMinIdleTime = 30 * time.Second
	}

	rs := &RedisStream{
		client:           config.Client,
		streamKey:        config.StreamKey,
		consumerGroup:    config.ConsumerGroup,
		consumerName:     config.ConsumerName,
		maxCapacity:      config.MaxCapacity,
		blockTimeout:     config.BlockTimeout,
		claimMinIdleTime: config.ClaimMinIdleTime,
	}

	// Create consumer group if it doesn't exist
	err := rs.createConsumerGroup(context.Background())
	if err != nil && err != ErrConsumerGroupExists {
		return nil, err
	}

	return rs, nil
}

func (rs *RedisStream) createConsumerGroup(ctx context.Context) error {
	// Try to create consumer group starting from the beginning (0)
	err := rs.client.XGroupCreateMkStream(ctx, rs.streamKey, rs.consumerGroup, "0").Err()
	if err != nil {
		// Check if group already exists
		if redisErr := err.Error(); contains(redisErr, "BUSYGROUP") {
			return ErrConsumerGroupExists
		}
		return err
	}
	return nil
}

// Enqueue adds an event to the Redis Stream using XADD.
func (rs *RedisStream) Enqueue(ctx context.Context, event events.Event) error {
	rs.mu.RLock()
	if rs.closed {
		rs.mu.RUnlock()
		return ErrBufferClosed
	}
	rs.mu.RUnlock()

	// Check capacity before enqueueing
	pending, err := rs.getPendingCount(ctx)
	if err != nil {
		return err
	}
	if pending >= rs.maxCapacity {
		return ErrBufferFull
	}

	// Serialize event
	eventData, err := json.Marshal(event)
	if err != nil {
		return err
	}

	// XADD with auto-generated ID (*)
	args := &redis.XAddArgs{
		Stream: rs.streamKey,
		Values: map[string]interface{}{
			"data": string(eventData),
		},
	}

	_, err = rs.client.XAdd(ctx, args).Result()
	return err
}

// Dequeue retrieves events from the stream using XREADGROUP.
func (rs *RedisStream) Dequeue(ctx context.Context, count int) ([]events.Event, error) {
	rs.mu.RLock()
	if rs.closed {
		rs.mu.RUnlock()
		return nil, ErrBufferClosed
	}
	rs.mu.RUnlock()

	if count <= 0 {
		count = 100
	}

	// First, try to claim any stale pending messages (crash recovery)
	claimed, err := rs.claimStaleMessages(ctx, count)
	if err != nil {
		return nil, err
	}
	if len(claimed) > 0 {
		return claimed, nil
	}

	// Read new messages from stream
	streams, err := rs.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    rs.consumerGroup,
		Consumer: rs.consumerName,
		Streams:  []string{rs.streamKey, ">"},
		Count:    int64(count),
		Block:    rs.blockTimeout,
	}).Result()

	if err != nil {
		if err == redis.Nil {
			return []events.Event{}, nil // No messages available
		}
		return nil, err
	}

	var eventsList []events.Event
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			event, err := parseEvent(msg.Values)
			if err != nil {
				// Log error but continue with other messages
				continue
			}
			event.ID = msg.ID
			eventsList = append(eventsList, event)
		}
	}

	return eventsList, nil
}

// claimStaleMessages uses XAUTOCLAIM to recover unacknowledged messages from crashed consumers.
func (rs *RedisStream) claimStaleMessages(ctx context.Context, count int) ([]events.Event, error) {
	messages, _, err := rs.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   rs.streamKey,
		Group:    rs.consumerGroup,
		Consumer: rs.consumerName,
		MinIdle:  rs.claimMinIdleTime,
		Start:    "0",
		Count:    int64(count),
	}).Result()

	if err != nil {
		if err == redis.Nil {
			return []events.Event{}, nil
		}
		return nil, err
	}

	var eventsList []events.Event
	for _, msg := range messages {
		event, err := parseEvent(msg.Values)
		if err != nil {
			continue
		}
		event.ID = msg.ID
		eventsList = append(eventsList, event)
	}

	return eventsList, nil
}

// ClaimStale retrieves events that have been delivered but not acknowledged
// for at least minIdleTime (for crash recovery). Implements Buffer interface.
func (rs *RedisStream) ClaimStale(ctx context.Context, count int, minIdleTime time.Duration) ([]events.Event, error) {
	// Override the min idle time for this call
	originalMinIdle := rs.claimMinIdleTime
	rs.claimMinIdleTime = minIdleTime
	defer func() { rs.claimMinIdleTime = originalMinIdle }()

	return rs.claimStaleMessages(ctx, count)
}

// Ack acknowledges processed events using XACK.
func (rs *RedisStream) Ack(ctx context.Context, ids []string) error {
	rs.mu.RLock()
	if rs.closed {
		rs.mu.RUnlock()
		return ErrBufferClosed
	}
	rs.mu.RUnlock()

	if len(ids) == 0 {
		return nil
	}

	return rs.client.XAck(ctx, rs.streamKey, rs.consumerGroup, ids...).Err()
}

// Pending returns the number of unacknowledged (pending) entries.
func (rs *RedisStream) Pending() int64 {
	ctx := context.Background()
	count, err := rs.getPendingCount(ctx)
	if err != nil {
		return 0
	}
	return count
}

func (rs *RedisStream) getPendingCount(ctx context.Context) (int64, error) {
	info, err := rs.client.XInfoStream(ctx, rs.streamKey).Result()
	if err != nil {
		if err == redis.Nil {
			return 0, nil
		}
		return 0, err
	}
	return info.Length, nil
}

// Close gracefully shuts down the Redis Stream buffer.
func (rs *RedisStream) Close() error {
	rs.mu.Lock()
	defer rs.mu.Unlock()

	if rs.closed {
		return ErrBufferClosed
	}

	rs.closed = true
	return nil
}

// parseEvent parses event data from Redis Stream message values.
func parseEvent(values map[string]interface{}) (events.Event, error) {
	var event events.Event

	data, ok := values["data"].(string)
	if !ok {
		return event, errors.New("missing data field")
	}

	err := json.Unmarshal([]byte(data), &event)
	return event, err
}

// contains checks if a string contains a substring.
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > 0 && findSubstring(s, substr))
}

func findSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
