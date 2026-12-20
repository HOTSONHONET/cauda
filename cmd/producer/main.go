package main

import (
	"context"
	"log"
	"time"

	"github.com/HOTSONHONET/cauda/examples/tasks"
	"github.com/HOTSONHONET/cauda/pkg/cauda"
)

func main() {
	ctx := context.Background()
	app := cauda.New("localhost:6379", "")
	defer app.Close()

	t, err := tasks.RegisterAll(app)
	if err != nil {
		log.Fatal(err)
	}

	// Submit an addition task.
	r1, err := t.Add.Delay(ctx, tasks.AddArgs{
		X: 10,
		Y: 20,
	})
	if err != nil {
		log.Fatal(err)
	}

	// Submit a text processing task.
	r2, err := t.Uppercase.Delay(ctx, "hello cauda")
	if err != nil {
		log.Fatal(err)
	}

	// Submit an aggregation task.
	r3, err := t.Sum.Delay(ctx, []float64{
		1.5, 2.5, 3.5, 4.5,
	})
	if err != nil {
		log.Fatal(err)
	}

	log.Println(r1.ID, r2.ID, r3.ID)

	// Waiting for results
	resultCtx, cancel := context.WithTimeout(
		ctx,
		10*time.Second,
	)
	defer cancel()

	v1, err := r1.Get(resultCtx)
	if err != nil {
		log.Fatal(err)
	}
	v2, err := r2.Get(resultCtx)
	if err != nil {
		log.Fatal(err)
	}
	v3, err := r3.Get(resultCtx)
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Addition result: %v (%T)", v1, v1)
	log.Printf("Uppercase result: %v (%T)", v2, v2)
	log.Printf("Sum result: %v (%T)", v3, v3)

	// Smoke test
	const N = 100_000
	const BatchSize = 100

	start := time.Now()

	for offset := 0; offset < N; offset += BatchSize {

		end := min(offset+BatchSize, N)
		// Prepare arguments, not task envelopes.
		batch := make([]tasks.AddArgs, 0, end-offset)

		// Prepare a batch of tasks.
		for i := offset; i < end; i++ {
			batch = append(batch, tasks.AddArgs{
				X: i,
				Y: i + 10,
			})
		}

		// Submit all tasks in this batch.
		_, err := t.Add.DelayBatch(ctx, batch)

		if err != nil {
			log.Fatal(err)
		}
	}

	elapsed := time.Since(start)

	log.Printf("Tasks submitted: %d", N)
	log.Printf("Total time: %v", elapsed)
	log.Printf("Throughput: %.2f tasks/sec",
		float64(N)/elapsed.Seconds())

	// Reliability test
	tests := []string{
		"flaky",
		"fail",
	}
	for idx, testName := range tests {
		log.Printf("%d. Reliability test [%s]\n", idx+1, testName)
		result, err := t.Reliability.Delay(ctx, testName)
		if err != nil {
			log.Fatal(err)
		}

		resultCtx, cancel = context.WithTimeout(
			ctx,
			60*time.Second,
		)
		defer cancel()

		value, err := result.Get(resultCtx)
		if err != nil {
			log.Fatal(err)
		}

		log.Println("Final result:", value)
	}
}
