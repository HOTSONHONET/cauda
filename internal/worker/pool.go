package worker

import (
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
	Err      error
}

// Run starts a fixed number of worker goroutines
// and continuously consumes batches from Redis.
func Run(
	ctx context.Context,
	b *broker.RedisBroker,
	reg *registry.Registry,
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
	for _ = range concurrency {

		wg.Add(1)

		go func() {
			defer wg.Done()

			// Wait for tasks until the channel is closed
			for delivery := range jobs {

				// Execute the registered function.
				_, err := reg.Execute(
					ctx,
					delivery.Task.Name,
					delivery.Task.Args,
				)

				// Report execution status to the main goroutine
				outcomes <- Outcome{
					StreamID: delivery.StreamID,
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
		successfulIDs := make([]string, 0, len(deliveries))

		for _ = range len(deliveries) {

			outcome := <-outcomes
			if outcome.Err != nil {
				log.Printf(
					"Task %s failed: %v",
					outcome.StreamID,
					outcome.Err,
				)

				// Failed tasks remain pending in Redis.
				continue
			}

			successfulIDs = append(
				successfulIDs,
				outcome.StreamID,
			)
		}

		// Step 4: Acknowledge successfully executed tasks.
		// Use a separate bounded context so cancellation
		// does not prevent acknowledgement of finished work.
		ackCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		acknowledged, err := b.AckBatch(
			ackCtx,
			successfulIDs,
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
