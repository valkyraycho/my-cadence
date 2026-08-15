package history

import (
	"context"
	"errors"
)

// ErrExecutionNotFound is returned when no execution with the given ID exists.
var ErrExecutionNotFound = errors.New("history: execution not found")

// ErrWorkflowAlreadyCompleted is returned when a decision task is processed for
// an execution that is already completed — it must not append anything.
var ErrWorkflowAlreadyCompleted = errors.New("history: workflow already completed")

type Engine struct {
	store    Store
	registry map[string]WorkflowFunc
}

func NewEngine(store Store) *Engine {
	return &Engine{
		store:    store,
		registry: make(map[string]WorkflowFunc),
	}
}

func (e *Engine) RegisterWorkflow(workflowName string, fn WorkflowFunc) error {
	return nil
}

func (e *Engine) StartWorkflow(ctx context.Context, workflowID, workflowName string, input []byte) (int64, error) {
	return 0, nil
}

// Replay runs the workflow function against the persisted history and returns
// the result WITHOUT appending anything. It is a pure read — calling it must
// never mutate the history. This is the determinism/durability check.
func (e *Engine) Replay(ctx context.Context, workflowID string) ([]byte, error) {
	return nil, nil
}

// ProcessDecisionTask replays the history, then appends the completion event.
// If the execution is already completed it returns ErrWorkflowAlreadyCompleted.
func (e *Engine) ProcessDecisionTask(ctx context.Context, workflowID string) error {
	return nil
}
