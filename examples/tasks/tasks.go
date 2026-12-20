package tasks

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/HOTSONHONET/cauda/pkg/cauda"
)

type AddArgs struct {
	X int `json:"x"`
	Y int `json:"y"`
}

// Ordinary mathematical function.
func Add(ctx context.Context, args AddArgs) (int, error) {
	return args.X + args.Y, nil
}

// Ordinary text processing function.
func Uppercase(ctx context.Context, input string) (string, error) {
	return strings.ToUpper(input), nil
}

// Ordinary aggregation function.
func Sum(ctx context.Context, numbers []float64) (float64, error) {

	var total float64

	for _, number := range numbers {
		total += number
	}

	return total, nil
}

// Collection of registered task handles.
type Tasks struct {
	Add         *cauda.Task[AddArgs, int]
	Uppercase   *cauda.Task[string, string]
	Sum         *cauda.Task[[]float64, float64]
	Reliability *cauda.Task[string, string]
}

var flakyAttempts atomic.Int32

func ReliabilityTest(
	ctx context.Context,
	mode string,
) (string, error) {

	switch mode {
	case "slow":
		log.Println("Starting 12-second task")

		timer := time.NewTimer(12 * time.Second)
		defer timer.Stop()

		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-timer.C:
			return "Slow task completed", nil
		}

	case "flaky":

		attempt := flakyAttempts.Add(1)

		if attempt <= 2 {
			return "", fmt.Errorf(
				"temporary failure %d",
				attempt,
			)
		}

		return "Task succeeded after retries", nil

	case "fail":
		return "", fmt.Errorf("permanent failure")

	default:
		return "", fmt.Errorf("unknown test mode")
	}
}

// Both producer and worker can use the same task definitions.
func RegisterAll(app *cauda.App) (*Tasks, error) {

	add, err := cauda.Register(app, "math.add", Add)
	if err != nil {
		return nil, err
	}

	uppercase, err := cauda.Register(app, "text.uppercase", Uppercase)
	if err != nil {
		return nil, err
	}

	sum, err := cauda.Register(app, "math.sum", Sum)
	if err != nil {
		return nil, err
	}

	reliability, err := cauda.Register(
		app,
		"test.reliability",
		ReliabilityTest,
	)

	if err != nil {
		return nil, err
	}

	return &Tasks{
		Add:         add,
		Uppercase:   uppercase,
		Sum:         sum,
		Reliability: reliability,
	}, nil
}
