package cauda

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/HOTSONHONET/cauda/internal/backend"
)

// AsyncResult represents a submitted task.
//
// R is the expected return type of the task.
type AsyncResult[R any] struct {
	ID      string
	backend *backend.RedisBackend
}

// Get waits for the task to finish and returns its typed result
func (r *AsyncResult[R]) Get(ctx context.Context) (R, error) {

	var value R

	// Check Redis every 50 milliseconds
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		record, found, err := r.backend.Load(ctx, r.ID)

		if err != nil {
			return value, err
		}

		if found {

			// The task finished with an execution error.
			if record.Status == "failed" {
				return value, fmt.Errorf(
					"task %s failed: %s",
					r.ID,
					record.Error,
				)
			}

			// Deserialize into the original return type R.
			if err := json.Unmarshal(
				record.Value,
				&value,
			); err != nil {
				return value, err
			}

			return value, nil
		}

		// Wait before checking Redis again.
		select {
		case <-ctx.Done():
			return value, ctx.Err()

		case <-ticker.C:
			continue
		}
	}
}
