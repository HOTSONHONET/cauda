package protocol

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"
)

// Task represents a language-independent message
// that can be transmitted through the broker.
type Task struct {
	ID        string          `json:"id"`
	Name      string          `json:"name"`
	Args      json.RawMessage `json:"args"`
	CreatedAt time.Time       `json:"created_at"`
}

func NewTask(name string, args any) (Task, error) {
	// Generate a random 128-bit task identifier.
	var id [16]byte

	if _, err := rand.Read(id[:]); err != nil {
		return Task{}, err
	}
	// Serialize the function arguments.
	payload, err := json.Marshal(args)
	if err != nil {
		return Task{}, err
	}

	return Task{
		ID:        hex.EncodeToString(id[:]),
		Name:      name,
		Args:      payload,
		CreatedAt: time.Now().UTC(),
	}, nil

}
