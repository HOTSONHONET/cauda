package broker

import (
	"context"
	"encoding/json"

	"github.com/HOTSONHONET/cauda/internal/backend"
)

type Completion struct {
	Delivery Delivery
	Result   backend.Result
	Retry    bool
}

const finalizeScript = `
local group = ARGV[1]
local consumer = ARGV[2]
local ttl = ARGV[3]
local completed = 0

for i = 2, #KEYS do
    local offset = 4 + (i - 2) * 4

    local id = ARGV[offset]
    local attempt = tonumber(ARGV[offset + 1])
    local retry = ARGV[offset + 2]
    local payload = ARGV[offset + 3]

    local pending = redis.call(
        "XPENDING", KEYS[1], group, id, id, 1
    )

    -- Verify this worker still owns this particular attempt.
    if #pending == 1
       and pending[1][2] == consumer
       and pending[1][4] == attempt then

        if retry == "1" then

            -- Leave the message pending and reset its idle time.
            -- It becomes eligible for recovery again later.
            redis.call(
                "XCLAIM",
                KEYS[1],
                group,
                consumer,
                0,
                id,
                "JUSTID"
            )

        else

            -- Store the terminal result first.
            redis.call(
                "SET",
                KEYS[i],
                payload,
                "PX",
                ttl
            )

            redis.call("XACK", KEYS[1], group, id)
            redis.call("XDEL", KEYS[1], id)

            completed = completed + 1
        end
    end
end

return completed
`

// FinalizeBatch either schedules another attempt or
// stores the final result, acknowledges and deletes the task.
func (b *RedisBroker) FinalizeBatch(
	ctx context.Context,
	consumerName string,
	completions []Completion,
) (int64, error) {

	if len(completions) == 0 {
		return 0, nil
	}

	keys := []string{StreamName}

	args := []any{
		GroupName,
		consumerName,
		backend.ResultTTL.Milliseconds(),
	}

	for _, completion := range completions {
		payload, err := json.Marshal(completion.Result)
		if err != nil {
			return 0, err
		}

		retry := "0"
		if completion.Retry {
			retry = "1"
		}

		keys = append(keys, backend.ResultKey(completion.Delivery.Task.ID))
		args = append(args, completion.Delivery.StreamID, completion.Delivery.Attempt, retry, string(payload))
	}

	return b.client.Eval(
		ctx,
		finalizeScript,
		keys,
		args...,
	).Int64()
}
