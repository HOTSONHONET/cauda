package cauda

// AsyncResult represents a submitted task.
//
// R is the expected return type of the task.
type AsyncResult[R any] struct {
	ID string
}
