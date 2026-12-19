package cauda

import (
	"context"
	"fmt"
	"os"

	"cauda/internal/broker"
	"cauda/internal/registry"
	"cauda/internal/worker"
)

// App is the main entry point into Cauda.
type App struct {
	broker   *broker.RedisBroker
	registry *registry.Registry
}

// New initializes a Cauda application.
func New(addr, password string) *App {
	return &App{
		broker:   broker.NewRedisBroker(addr, password),
		registry: registry.New(),
	}
}

// Close releases the underlying Redis connections.
func (a *App) Close() error {
	return a.broker.Close()
}

// Run starts the distributed worker and goroutine pool.
func (a *App) Run(
	ctx context.Context,
	concurrency int,
	batchSize int,
) error {

	if err := a.broker.CreateGroup(ctx); err != nil {
		return err
	}

	hostname, err := os.Hostname()
	if err != nil {
		return err
	}

	consumerName := fmt.Sprintf(
		"%s-%d",
		hostname,
		os.Getpid(),
	)

	return worker.Run(
		ctx,
		a.broker,
		a.registry,
		consumerName,
		concurrency,
		batchSize,
	)
}
