package cauda

import (
	"context"
	"fmt"

	"github.com/HOTSONHONET/cauda/internal/protocol"
	"github.com/HOTSONHONET/cauda/internal/registry"
)

// A represents the function's argument type.
// R represents the function's return type.
type Task[A, R any] struct {
	app  *App
	name string
}

// Register registers an ordinary Go function and returns
// a distributed task handle.
func Register[A, R any](
	app *App,
	name string,
	fn func(context.Context, A) (R, error),
) (*Task[A, R], error) {

	if name == "" || fn == nil {
		return nil, fmt.Errorf("invalid task registration")
	}

	// Register the function with the existing task registry.
	if err := registry.Register(
		app.registry,
		name,
		fn,
	); err != nil {
		return nil, err
	}

	return &Task[A, R]{
		app:  app,
		name: name,
	}, nil
}

// Delay submits the task for asynchronous execution.
func (t *Task[A, R]) Delay(
	ctx context.Context,
	args A,
) (*AsyncResult[R], error) {

	// Internally construct the task envelope.
	task, err := protocol.NewTask(t.name, args)
	if err != nil {
		return nil, err
	}

	// Internally publish the task to Redis.
	if _, err := t.app.broker.Publish(ctx, task); err != nil {
		return nil, err
	}

	// Return a handle to the submitted task.
	return &AsyncResult[R]{
		ID:      task.ID,
		backend: t.app.backend,
	}, nil
}

func (t *Task[A, R]) DelayBatch(
	ctx context.Context,
	args []A,
) ([]*AsyncResult[R], error) {

	tasks := make([]protocol.Task, 0, len(args))
	results := make([]*AsyncResult[R], 0, len(args))

	for _, arg := range args {

		task, err := protocol.NewTask(t.name, arg)
		if err != nil {
			return nil, err
		}

		tasks = append(tasks, task)

		results = append(results, &AsyncResult[R]{
			ID:      task.ID,
			backend: t.app.backend,
		})
	}

	err := t.app.broker.PublishBatch(ctx, tasks)

	return results, err
}
