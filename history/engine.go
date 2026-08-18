package history

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// ErrExecutionNotFound is returned when no execution with the given ID exists.
var ErrExecutionNotFound = errors.New("history: execution not found")

// ErrWorkflowAlreadyExists is returned when an execution with the given ID exists.
var ErrWorkflowAlreadyExists = errors.New("workflow already exists")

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

func (e *Engine) RegisterWorkflow(workflowType string, fn WorkflowFunc) error {
	if fn == nil {
		return errors.New("nil workflow function")
	}
	if _, exists := e.registry[workflowType]; exists {
		return fmt.Errorf("duplicate workflow type: %s", workflowType)
	}
	e.registry[workflowType] = fn
	return nil
}

func (e *Engine) StartWorkflow(ctx context.Context, workflowID, workflowType string, input []byte) (int64, error) {
	attrs := WorkflowExecutionStartedAttributes{
		WorkflowType: workflowType,
		Input:        input,
	}
	event, err := MakeEvent(EventTypeWorkflowExecutionStarted, attrs)
	if err != nil {
		return 0, fmt.Errorf("make workflow execution started event: %w", err)
	}
	event.ID = 1
	event.Timestamp = time.Now().UTC()
	if err := e.store.CreateHistory(ctx, workflowID, event); err != nil {
		return 0, fmt.Errorf("create history for workflow execution started: %w", err)
	}
	return event.ID, nil
}

func (e *Engine) GetHistory(ctx context.Context, workflowID string) ([]Event, error) {
	events, err := e.store.ReadHistory(ctx, workflowID)
	if err != nil {
		return nil, fmt.Errorf("read history of workflow %s: %w", workflowID, err)
	}
	return events, nil
}

// Replay runs the workflow function against the persisted history and returns
// the result WITHOUT appending anything. It is a pure read — calling it must
// never mutate the history. This is the determinism/durability check.
func (e *Engine) Replay(ctx context.Context, workflowID string) ([]byte, error) {
	events, err := e.store.ReadHistory(ctx, workflowID)
	if err != nil {
		return nil, fmt.Errorf("read history of workflow %s: %w", workflowID, err)
	}
	return e.replayEvents(ctx, events)
}

func (e *Engine) replayEvents(ctx context.Context, events []Event) ([]byte, error) {
	if len(events) == 0 {
		return nil, errors.New("history: cannot replay empty history")
	}

	startedEvent := events[0]
	attrs, err := ParseStarted(startedEvent)
	if err != nil {
		return nil, fmt.Errorf("parse started event: %w", err)
	}
	workflowFunc, exists := e.registry[attrs.WorkflowType]
	if !exists {
		return nil, fmt.Errorf("workflow type %s does not exist", attrs.WorkflowType)
	}
	result, err := workflowFunc(ctx, attrs.Input)
	if err != nil {
		return nil, fmt.Errorf("invoke workflow function %s: %w", attrs.WorkflowType, err)
	}

	return result, nil
}

// CompleteWorkflow records a result produced by an external worker. Unlike
// ProcessDecisionTask, it does not require the workflow function to be
// registered in this process — it appends the provided result directly. A
// separate worker owns user workflow code and submits its output over the
// wire.
//
// It returns ErrExecutionNotFound if the workflow does not exist and
// ErrWorkflowAlreadyCompleted if the workflow is already terminal.
func (e *Engine) CompleteWorkflow(ctx context.Context, workflowID string, result []byte) error {
	events, err := e.store.ReadHistory(ctx, workflowID)
	if err != nil {
		return err
	}

	latestEvent := events[len(events)-1]
	if latestEvent.Type == EventTypeWorkflowExecutionCompleted {
		return ErrWorkflowAlreadyCompleted
	}

	completedAttr := WorkflowExecutionCompletedAttributes{Result: result}
	completedEvent, err := MakeEvent(EventTypeWorkflowExecutionCompleted, completedAttr)
	if err != nil {
		return fmt.Errorf("make event for workflow execution completed: %w", err)
	}
	completedEvent.ID = latestEvent.ID + 1
	completedEvent.Timestamp = time.Now().UTC()

	if err := e.store.AppendEvents(ctx, workflowID, []Event{completedEvent}); err != nil {
		return fmt.Errorf("append workflow execution completed event: %w", err)
	}
	return nil
}

// ProcessDecisionTask replays the history, then appends the completion event.
// If the execution is already completed it returns ErrWorkflowAlreadyCompleted.
func (e *Engine) ProcessDecisionTask(ctx context.Context, workflowID string) error {
	events, err := e.store.ReadHistory(ctx, workflowID)
	if err != nil {
		return fmt.Errorf("read history of workflow %s: %w", workflowID, err)
	}

	latestEvent := events[len(events)-1]
	if latestEvent.Type == EventTypeWorkflowExecutionCompleted {
		return ErrWorkflowAlreadyCompleted
	}

	replayResult, err := e.replayEvents(ctx, events)
	if err != nil {
		return fmt.Errorf("replay workflow %s: %w", workflowID, err)
	}

	completedAttr := WorkflowExecutionCompletedAttributes{
		Result: replayResult,
	}
	completedEvent, err := MakeEvent(EventTypeWorkflowExecutionCompleted, completedAttr)
	if err != nil {
		return fmt.Errorf("make event for workflow execution completed: %w", err)
	}

	completedEvent.ID = latestEvent.ID + 1
	completedEvent.Timestamp = time.Now().UTC()

	if err := e.store.AppendEvents(ctx, workflowID, []Event{completedEvent}); err != nil {
		return fmt.Errorf("append workflow execution completed event: %w", err)
	}

	return nil
}
