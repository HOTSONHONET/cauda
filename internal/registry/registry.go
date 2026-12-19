package registry

import (
	"context"
	"encoding/json"
	"fmt"
)

// Handler is the common interface for every registered task.
// Arguments are received as JSON and results can be of any type.
type Handler func(
	ctx context.Context,
	args json.RawMessage,
) (any, error)

// Registry maps task names to executable functions.
type Registry struct {
	handlers map[string]Handler
}

func New() *Registry {
	return &Registry{
		handlers: make(map[string]Handler),
	}
}

// Register uses Go generics to convert a strongly typed
// function into a common Handler function.
func Register[A, R any](
	registry *Registry,
	name string,
	fn func(context.Context, A) (R, error),
) error {
	// Prevent duplicate task registration.
	if _, exists := registry.handlers[name]; exists {
		return fmt.Errorf("task already registered: %s", name)
	}

	registry.handlers[name] = func(ctx context.Context, raw json.RawMessage) (any, error) {
		// Convert JSON into the argument type expected
		// by the original function.
		var args A

		if err := json.Unmarshal(raw, &args); err != nil {
			return nil, err
		}

		// Execute the original function
		return fn(ctx, args)
	}
	return nil
}

// Execute finds a registered function and invokes it.
func (r *Registry) Execute(
	ctx context.Context,
	name string,
	args json.RawMessage,
) (any, error) {
	handler, exists := r.handlers[name]
	if !exists {
		return nil, fmt.Errorf("unknown task: %s", name)
	}

	return handler(ctx, args)
}
