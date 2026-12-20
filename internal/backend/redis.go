package backend

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// Result is the serialized outcome of a task.
type Result struct {
	TaskID string          `json:"task_id"`
	Status string          `json:"status"`
	Value  json.RawMessage `json:"value,omitempty"`
	Error  string          `json:"error,omityempty"`
}

type RedisBackend struct {
	client *redis.Client
}

func NewRedisBackend(addr, password string) *RedisBackend {
	return &RedisBackend{
		client: redis.NewClient(&redis.Options{
			Addr:     addr,
			Password: password,
		}),
	}
}

func (b *RedisBackend) Close() error {
	return b.client.Close()
}

// NewResult converts a function's output into a result envelope
func NewResult(id string, value any, taskErr error) Result {
	result := Result{
		TaskID: id,
		Status: "success",
	}

	if taskErr != nil {
		result.Status = "failed"
		result.Error = taskErr.Error()
		return result
	}

	payload, err := json.Marshal(value)
	if err != nil {
		result.Status = "failed"
		result.Error = err.Error()

		return result
	}

	result.Value = payload
	return result
}

// SaveBatch stores multiple task results using Redis pipelining
func (b *RedisBackend) SaveBatch(
	ctx context.Context,
	results []Result,
) error {
	payloads := make([][]byte, len(results))

	for i, result := range results {
		payload, err := json.Marshal(result)
		if err != nil {
			return err
		}

		payloads[i] = payload
	}

	_, err := b.client.Pipelined(
		ctx,
		func(pipe redis.Pipeliner) error {
			for i, result := range results {
				pipe.Set(
					ctx,
					"cauda:result:"+result.TaskID,
					payloads[i],
					10*time.Minute,
				)
			}

			return nil
		},
	)

	return err
}

// Load retrieves a stored result using its task ID.
func (b *RedisBackend) Load(
	ctx context.Context,
	taskID string,
) (Result, bool, error) {
	payload, err := b.client.Get(
		ctx,
		"cauda:result:"+taskID,
	).Bytes()

	// Result has not been stored or has expired
	if errors.Is(err, redis.Nil) {
		return Result{}, false, nil
	}

	if err != nil {
		return Result{}, false, nil
	}

	var result Result

	if err := json.Unmarshal(payload, &result); err != nil {
		return Result{}, false, err
	}

	return result, true, nil
}
