package worker

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/HOTSONHONET/cauda/internal/backend"
	"github.com/HOTSONHONET/cauda/internal/broker"
	"github.com/HOTSONHONET/cauda/internal/registry"
)

const (
	MaxAttempts       int64 = 3
	VisibilityTimeout       = 5 * time.Second
	HeartbeatInterval       = 1 * time.Second
)

// Outcome contains the execution status of a task.
type Outcome struct {
	Delivery broker.Delivery
	Result   backend.Result
}

// execute safely invokes a registered task.
func execute(
	ctx context.Context,
	reg *registry.Registry,
	delivery broker.Delivery,
) (value any, err error) {

	// Prevent one panicking task from crashing the entire worker
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("task panicked: %v", p)
		}
	}()

	// A crashed worker also consume a delivery attempt
	if delivery.Attempt > MaxAttempts {
		return nil, fmt.Errorf("maximum attempts exhausted")
	}

	return reg.Execute(
		ctx,
		delivery.Task.Name,
		delivery.Task.Args,
	)
}

// startHeartbeat keeps all tasks in a batch leased while
// they are waiting for execution or actively running.
func startHeartBeat(
	b *broker.RedisBroker,
	consumerName string,
	deliveries []broker.Delivery,
) func() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		defer close(done)

		ticker := time.NewTicker(HeartbeatInterval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return

			case <-ticker.C:
				renewCtx, stop := context.WithTimeout(
					ctx,
					HeartbeatInterval,
				)

				err := b.RefreshLeases(
					renewCtx,
					consumerName,
					deliveries,
				)

				stop()

				if err != nil && ctx.Err() == nil {
					log.Printf("Lease renewal failed: %v", err)
				}
			}
		}
	}()

	return func() {
		cancel()
		<-done
	}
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
	for range concurrency {

		wg.Add(1)

		go func() {
			defer wg.Done()

			// Wait for tasks until the channel is closed
			for delivery := range jobs {

				// Execute the task with panic protection
				// and maximum attempt validation.
				value, err := execute(
					ctx,
					reg,
					delivery,
				)

				// Report execution status to the main goroutine
				outcomes <- Outcome{
					Delivery: delivery,
					Result: backend.NewResult(
						delivery.Task.ID,
						value,
						err,
					),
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

	var completed int64

	// Cursor for scanning pending messages
	cursor := "0-0"

	var nextRecovery time.Time

	log.Printf(
		"Worker started: %s",
		consumerName,
	)

	// Main consumer loop
	for ctx.Err() == nil {

		var deliveries []broker.Delivery
		var err error

		// Step 1: Periodically attempt to recover stale tasks.
		if time.Now().After(nextRecovery) {

			deliveries, cursor, err = b.ClaimStale(
				ctx,
				consumerName,
				cursor,
				batchSize,
				VisibilityTimeout,
			)

			if err != nil {
				if ctx.Err() != nil {
					break
				}

				return fmt.Errorf("recover tasks: %w", err)
			}

			nextRecovery = time.Now().Add(HeartbeatInterval)
			if len(deliveries) > 0 {
				log.Printf("Recovered %d tasks", len(deliveries))
			}

		}
		// Step 2: Read new tasks if no stale tasks were recovered
		if len(deliveries) == 0 {

			deliveries, err = b.RecieveBatch(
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
		}

		if len(deliveries) == 0 {
			continue
		}

		// Step 3: Keep the batch leased while it is active
		stopHeartbeat := startHeartBeat(
			b,
			consumerName,
			deliveries,
		)

		// Step 4: Dispatch tasks.
		for _, delivery := range deliveries {
			jobs <- delivery
		}

		// Step 5: Collect results and decide whether to retry.
		completions := make(
			[]broker.Completion, 0, len(deliveries),
		)

		for range len(deliveries) {

			outcome := <-outcomes

			shouldRetry := outcome.Result.Status == "failed" &&
				outcome.Delivery.Attempt < MaxAttempts

			if shouldRetry {
				log.Printf(
					"Task %s failed on attempt %d; retrying: %s",
					outcome.Delivery.Task.ID,
					outcome.Delivery.Attempt,
					outcome.Result.Error,
				)
			}

			completions = append(completions, broker.Completion{
				Delivery: outcome.Delivery,
				Result:   outcome.Result,
				Retry:    shouldRetry,
			})
		}

		// Stop renewing before resetting the idle time
		// of failed tasks that must be retried.
		stopHeartbeat()

		// Step 6: Finalize completed and failed tasks
		finalizeCtx, cancel := context.WithTimeout(
			context.Background(),
			5*time.Second,
		)

		acknowledged, err := b.FinalizeBatch(
			finalizeCtx,
			consumerName,
			completions,
		)

		cancel()

		if err != nil {
			return fmt.Errorf("finalize batch:  %w", err)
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
