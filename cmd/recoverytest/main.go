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

	result, err := t.Reliability.Delay(ctx, "slow")
	if err != nil {
		log.Fatal(err)
	}

	log.Printf("Submitted slow task: %s", result.ID)

	resultCtx, cancel := context.WithTimeout(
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
