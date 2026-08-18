// Package worker owns user workflow code. It is deliberately separate from the
// history service: the history service stores committed events, while the
// worker holds the registry of WorkflowFuncs, replays a workflow's history over
// HTTP, executes the function in its own process, and submits the result.
//
// The worker never talks to SQL or the store directly. Its only dependency on
// the history service is the wire API exposed by history.HTTPClient. This is
// the boundary that lets user code run outside the durability-critical path.
package worker

import (
	"context"
	"errors"
	"fmt"

	"github.com/valkyraycho/my-cadence/history"
)

// Worker owns workflow functions and orchestrates their execution against a
// remote history service.
type Worker struct {
	client   *history.HTTPClient
	registry map[string]history.WorkflowFunc
}

// NewWorker builds a Worker that talks to a history service through client.
func NewWorker(client *history.HTTPClient) *Worker {
	return &Worker{
		client:   client,
		registry: make(map[string]history.WorkflowFunc),
	}
}

// RegisterWorkflow binds a workflow type name to its function on this worker.
// The worker (not the history service) is the owner of workflow code.
func (w *Worker) RegisterWorkflow(workflowType string, fn history.WorkflowFunc) error {
	if fn == nil {
		return errors.New("worker: nil workflow function")
	}
	if _, exists := w.registry[workflowType]; exists {
		return fmt.Errorf("worker: workflow %q already registered", workflowType)
	}
	w.registry[workflowType] = fn
	return nil
}

// Process drives one workflow execution end to end:
//
//  1. fetch the workflow's history from the history service
//  2. find and decode the Started event
//  3. look up the workflow type in this worker's own registry
//  4. run the function with the recorded input
//  5. submit the result back to the history service
//
// It returns an error without appending anything if the history is missing, the
// workflow type is unregistered, or the function itself fails.
func (w *Worker) Process(ctx context.Context, workflowID string) error {
	events, err := w.client.GetHistory(ctx, workflowID)
	if err != nil {
		return err
	}

	if len(events) == 0 {
		return errors.New("worker: empty history for workflow")
	}

	started, err := history.ParseStarted(events[0])
	if err != nil {
		return fmt.Errorf("worker: parse started event: %w", err)
	}

	fn, ok := w.registry[started.WorkflowType]
	if !ok {
		return fmt.Errorf("worker: workflow type %q is not registered", started.WorkflowType)
	}

	result, err := fn(ctx, started.Input)
	if err != nil {
		return fmt.Errorf("worker: workflow %s failed: %w", workflowID, err)
	}

	if err := w.client.CompleteWorkflow(ctx, workflowID, result); err != nil {
		return err
	}
	return nil
}
