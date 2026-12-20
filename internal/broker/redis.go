package broker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"github.com/HOTSONHONET/cauda/internal/protocol"

	"github.com/redis/go-redis/v9"
)

const (
	StreamName = "tasks:default"
	GroupName  = "task-workers"
)

// RedisBroker manages communication with Redis
type RedisBroker struct {
	client *redis.Client
}

// Delivery contains the task and its Redis message ID.
type Delivery struct {
	StreamID string
	Task     protocol.Task
	Attempt  int64
}

// NewRedisBroker creates a Redis client.
func NewRedisBroker(addr, password string) *RedisBroker {
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: password,
		DB:       0,
	})

	return &RedisBroker{
		client: client,
	}
}

// Close releases the Redis connection pool.
func (b *RedisBroker) Close() error {
	return b.client.Close()
}

// CreateGroup creates a consumer group.
//
// Using "0" allows workers to receive messages
// published before the group was created.
func (b *RedisBroker) CreateGroup(ctx context.Context) error {
	err := b.client.XGroupCreateMkStream(
		ctx,
		StreamName,
		GroupName,
		"0",
	).Err()

	// The group may already exist when another worker starts
	if err != nil && strings.HasPrefix(err.Error(), "BUSYGROUP") {
		return nil
	}

	return err
}

// Publish serializes the task and adds it to the stream.
func (b *RedisBroker) Publish(
	ctx context.Context,
	task protocol.Task,
) (string, error) {
	payload, err := json.Marshal(task)
	if err != nil {
		return "", err
	}

	return b.client.XAdd(ctx, &redis.XAddArgs{
		Stream: StreamName,
		Values: map[string]any{
			"payload": string(payload),
		},
	}).Result()
}

// Receive blocks until a new message becomes available
// or the two-second blocking period expires.
func (b *RedisBroker) Receive(
	ctx context.Context,
	consumerName string,
) (*Delivery, error) {
	streams, err := b.client.XReadGroup(
		ctx,
		&redis.XReadGroupArgs{
			Group:    GroupName,
			Consumer: consumerName,

			// ">" means receive messages that have
			// not yet been delivered to this group.
			Streams: []string{StreamName, ">"},
			Count:   1,
			Block:   2 * time.Second,
		},
	).Result()

	// No task arrived during the blocking period.
	if errors.Is(err, redis.Nil) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	if len(streams) == 0 || len(streams[0].Messages) == 0 {
		return nil, nil
	}

	message := streams[0].Messages[0]
	// Retrieve the serialized task from the Redis message.
	payload, ok := message.Values["payload"].(string)
	if !ok {
		return nil, fmt.Errorf("invalid task payload")
	}

	var task protocol.Task

	if err := json.Unmarshal([]byte(payload), &task); err != nil {
		return nil, err
	}

	return &Delivery{
		StreamID: message.ID,
		Task:     task,
		Attempt:  1,
	}, nil
}

// Ack acknowledges the message after successful execution.
func (b *RedisBroker) Ack(
	ctx context.Context,
	streamID string,
) error {

	return b.client.XAck(
		ctx,
		StreamName,
		GroupName,
		streamID,
	).Err()
}

// PublishBatch sends multiple XADD commands using a Redis pipeline.
func (b *RedisBroker) PublishBatch(
	ctx context.Context,
	tasks []protocol.Task,
) error {

	if len(tasks) == 0 {
		return nil
	}

	payloads := make([]string, len(tasks))

	for i, task := range tasks {
		payload, err := json.Marshal(task)
		if err != nil {
			return err
		}

		payloads[i] = string(payload)
	}

	// Queue multiple Redis commands into a pipeline
	_, err := b.client.Pipelined(ctx, func(pipe redis.Pipeliner) error {

		for _, payload := range payloads {
			pipe.XAdd(ctx, &redis.XAddArgs{
				Stream: StreamName,
				Values: map[string]any{
					"payload": payload,
				},
			})
		}

		return nil
	})

	return err
}

// RecieveBatch retrieves multiple messages from Redis
func (b *RedisBroker) RecieveBatch(
	ctx context.Context,
	consumerName string,
	batchSize int,
) ([]Delivery, error) {

	streams, err := b.client.XReadGroup(
		ctx,
		&redis.XReadGroupArgs{
			Group:    GroupName,
			Consumer: consumerName,
			Streams:  []string{StreamName, ">"},
			Count:    int64(batchSize),
			Block:    2 * time.Second,
		},
	).Result()

	if errors.Is(err, redis.Nil) {
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	deliveries := make([]Delivery, 0, batchSize)

	// Each stream contains multiple messages.
	for _, stream := range streams {

		for _, message := range stream.Messages {

			payload, ok := message.Values["payload"].(string)

			if !ok {
				log.Printf("Invalid payload: %s", message.ID)
				continue
			}

			var task protocol.Task
			if err := json.Unmarshal([]byte(payload), &task); err != nil {
				log.Printf("Invalid task %s: %v", message.ID, err)
				continue
			}

			deliveries = append(deliveries, Delivery{
				StreamID: message.ID,
				Task:     task,
				Attempt:  1,
			})
		}
	}

	return deliveries, nil
}

// AckBatch acknowledges multiple successfully executed messages.
func (b *RedisBroker) AckBatch(
	ctx context.Context,
	streamIDs []string,
) (int64, error) {

	if len(streamIDs) == 0 {
		return 0, nil
	}

	// First acknowledge the completed tasks.
	count, err := b.client.XAck(
		ctx,
		StreamName,
		GroupName,
		streamIDs...,
	).Result()

	if err != nil {
		return 0, err
	}

	// Don't delete the batch if acknowledgements don't match
	if count != int64(len(streamIDs)) {
		return count, fmt.Errorf(
			"expected %d acknowledgements, received %d",
			len(streamIDs),
			count,
		)
	}

	// Remove successfully acknowledged tasks from the stream
	err = b.client.XDel(
		ctx,
		StreamName,
		streamIDs...,
	).Err()

	return count, err
}
