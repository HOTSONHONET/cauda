package cauda

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"

	"github.com/HOTSONHONET/cauda/internal/backend"
	"github.com/HOTSONHONET/cauda/internal/broker"
	"github.com/HOTSONHONET/cauda/internal/registry"
	"github.com/HOTSONHONET/cauda/internal/worker"
)

// App is the main entry point into Cauda.
type App struct {
	broker   *broker.RedisBroker
	registry *registry.Registry
	backend  *backend.RedisBackend
}

// New initializes a Cauda application.
func New(addr, password string) *App {
	return &App{
		broker:   broker.NewRedisBroker(addr, password),
		registry: registry.New(),
		backend:  backend.NewRedisBackend(addr, password),
	}
}

// Close releases the underlying Redis connections.
func (a *App) Close() error {
	return errors.Join(
		a.broker.Close(),
		a.backend.Close(),
	)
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
		"%s-%d-%s",
		hostname,
		os.Getpid(),
		rand.Text(),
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
