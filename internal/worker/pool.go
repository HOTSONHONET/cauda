package worker

import (
	"cauda/internal/backend"
	"cauda/internal/broker"
	"cauda/internal/registry"
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)

// Outcome contains the execution status of a task.
type Outcome struct {
	StreamID string
	TaskID   string
	Value    any
	Err      error
}

// Run starts a fixed number of worker goroutines
// and continuously consumes batches from Redis.
func Run(
	ctx context.Context,
	b *broker.RedisBroker,
	reg *registry.Registry,
	store *backend.RedisBackend,
	consumerName string,
	concurrency int,
	batchSize int,
) error {

	if concurrency <= 0 || batchSize <= 0 {
		return fmt.Errorf("invalid worker configuration")
	}

	// Tasks waiting for execution
	jobs := make(chan broker.Delivery, batchSize)

	// Execution results waiting for collection
	outcomes := make(chan Outcome, batchSize)

	var wg sync.WaitGroup

	// Create a persistent goroutine pool.
	for range concurrency {

		wg.Add(1)

		go func() {
			defer wg.Done()

			// Wait for tasks until the channel is closed
			for delivery := range jobs {

				// Execute the registered function.
				value, err := reg.Execute(
					ctx,
					delivery.Task.Name,
					delivery.Task.Args,
				)

				// Report execution status to the main goroutine
				outcomes <- Outcome{
					StreamID: delivery.StreamID,
					TaskID:   delivery.Task.ID,
					Value:    value,
					Err:      err,
				}
			}
		}()
	}

	// Shutdown the goroutine pool when Run returns
	defer func() {
		close(jobs)
		wg.Wait()
		close(outcomes)
	}()

	log.Printf(
		"Worker started: %s, concurrency=%d, batch=%d",
		consumerName,
		concurrency,
		batchSize,
	)

	var completed int64

	// Main consumer loop
	for ctx.Err() == nil {

		// Step 1: Fetch a batch of tasks
		deliveries, err := b.RecieveBatch(
			ctx,
			consumerName,
			batchSize,
		)

		if err != nil {
			if ctx.Err() != nil {
				break
			}

			return fmt.Errorf("recieve batch: %w", err)
		}

		if len(deliveries) == 0 {
			continue
		}

		// Step 2: Dispatch tasks to the goroutine pool
		for _, delivery := range deliveries {
			jobs <- delivery
		}

		// Step 3: Collect execution outcomes
		finishedIDs := make([]string, 0, len(deliveries))
		records := make([]backend.Result, 0, len(deliveries))

		for range len(deliveries) {

			outcome := <-outcomes

			record := backend.NewResult(
				outcome.TaskID,
				outcome.Value,
				outcome.Err,
			)

			records = append(records, record)
			finishedIDs = append(finishedIDs, outcome.StreamID)
		}

		// Step 4: Acknowledge successfully executed tasks.
		// Use a separate bounded context so cancellation
		// does not prevent acknowledgement of finished work.
		ackCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		// Store results BEFORE acknowledging tasks.
		if err := store.SaveBatch(ackCtx, records); err != nil {
			cancel()
			return fmt.Errorf("save results: %w", err)
		}

		// Only acknowledge tasks after saving the results.
		acknowledged, err := b.AckBatch(
			ackCtx,
			finishedIDs,
		)

		cancel()

		if err != nil {
			return fmt.Errorf("acknowledge batch: %w", err)
		}

		// Report aggregate progress instead of individual tasks.
		previous := completed
		completed += acknowledged

		if completed/1000 > previous/1000 {
			log.Printf("Tasks acknowledged: %d", completed)
		}
	}

	log.Printf("Worker stopped. Total acknowledged: %d", completed)

	return nil
}
