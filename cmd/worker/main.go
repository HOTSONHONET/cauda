package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/HOTSONHONET/cauda/examples/tasks"
	"github.com/HOTSONHONET/cauda/pkg/cauda"
)

func main() {

	concurrency := flag.Int("concurrency", 8, "Worker count")
	batchSize := flag.Int("batch-size", 100, "Batch size")

	flag.Parse()

	ctx, stop := signal.NotifyContext(
		context.Background(),
		os.Interrupt,
		syscall.SIGTERM,
	)
	defer stop()

	app := cauda.New("localhost:6379", "")
	defer app.Close()

	// Register all functions supported by this worker.
	if _, err := tasks.RegisterAll(app); err != nil {
		log.Fatal(err)
	}

	// Start Cauda's distributed execution engine.
	if err := app.Run(
		ctx,
		*concurrency,
		*batchSize,
	); err != nil {
		log.Fatal(err)
	}
}
