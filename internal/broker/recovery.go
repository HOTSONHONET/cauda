package broker

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/HOTSONHONET/cauda/internal/protocol"

	"github.com/redis/go-redis/v9"
)

// ClaimStale recovers messages abandoned by other workers,
// including failed tasks that are waiting to be retried.
func (b *RedisBroker) ClaimStale(
	ctx context.Context,
	consumerName string,
	cursor string,
	batchSize int,
	minIdle time.Duration,
) ([]Delivery, string, error) {
	messages, nextCursor, err := b.client.XAutoClaim(
		ctx,
		&redis.XAutoClaimArgs{
			Stream:   StreamName,
			Group:    GroupName,
			Consumer: consumerName,
			MinIdle:  minIdle,
			Start:    cursor,
			Count:    int64(batchSize),
		},
	).Result()

	if err != nil {
		return nil, cursor, err
	}

	deliveries := make([]Delivery, 0, len(messages))
	for _, message := range messages {
		payload, ok := message.Values["payload"].(string)

		if !ok {
			log.Printf("Invalid recovered payload: %s", message.ID)
			continue
		}

		var task protocol.Task

		if err := json.Unmarshal([]byte(payload), &task); err != nil {
			log.Printf("Invalid recovered task: %v", err)
			continue
		}

		// Retrieve the number of previous delivery attempts
		pending, err := b.client.XPendingExt(
			ctx,
			&redis.XPendingExtArgs{
				Stream: StreamName,
				Group:  GroupName,
				Start:  message.ID,
				End:    message.ID,
				Count:  1,
			},
		).Result()

		if err != nil {
			return nil, nextCursor, err
		}

		// Ensure the message still belongs to this consumer
		if len(pending) == 0 || pending[0].Consumer != consumerName {
			continue
		}

		deliveries = append(deliveries, Delivery{
			StreamID: message.ID,
			Task:     task,
			Attempt:  pending[0].RetryCount,
		})
	}

	return deliveries, nextCursor, nil
}

const refreshLeaseScript = `
local group = ARGV[1]
local consumer = ARGV[2]

for i = 3, #ARGV, 2 do
    local id = ARGV[i]
    local attempt = tonumber(ARGV[i + 1])

    local pending = redis.call(
        "XPENDING", KEYS[1], group, id, id, 1
    )

    -- Only renew a lease that still belongs to this execution.
    if #pending == 1
       and pending[1][2] == consumer
       and pending[1][4] == attempt then

        redis.call(
            "XCLAIM",
            KEYS[1],
            group,
            consumer,
            0,
            id,
            "JUSTID"
        )
    end
end

return 1
`

// RefreshLeases resets the idle time of messages that
// are still owned by this worker.
func (b *RedisBroker) RefreshLeases(
	ctx context.Context,
	consumerName string,
	deliveries []Delivery,
) error {
	args := []any{GroupName, consumerName}

	for _, delivery := range deliveries {
		args = append(
			args,
			delivery.StreamID,
			delivery.Attempt,
		)
	}

	return b.client.Eval(
		ctx,
		refreshLeaseScript,
		[]string{StreamName},
		args...,
	).Err()
}
