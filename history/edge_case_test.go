package history_test

import (
	"context"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

// emptyHistoryStore represents a broken or incomplete Store implementation.
// A healthy Store should return ErrExecutionNotFound rather than an empty,
// nil-error history, but the Engine should still fail safely if it receives one.
type emptyHistoryStore struct{}

var _ history.Store = emptyHistoryStore{}

func (emptyHistoryStore) CreateHistory(context.Context, string, history.Event) error {
	return nil
}

func (emptyHistoryStore) AppendEvents(context.Context, string, []history.Event) error {
	return nil
}

func (emptyHistoryStore) ReadHistory(context.Context, string) ([]history.Event, error) {
	return []history.Event{}, nil
}

func TestReplayEmptyHistoryReturnsErrorInsteadOfPanicking(t *testing.T) {
	e := history.NewEngine(emptyHistoryStore{})

	defer func() {
		if recovered := recover(); recovered != nil {
			t.Fatalf("Replay panicked for empty history: %v", recovered)
		}
	}()

	if _, err := e.Replay(context.Background(), "wf"); err == nil {
		t.Fatal("Replay: want empty-history error, got nil")
	}
}

func TestParseStartedRejectsWrongEventType(t *testing.T) {
	event, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionCompleted,
		history.WorkflowExecutionStartedAttributes{
			WorkflowType: "echo",
			Input:        []byte("input"),
		},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}

	if _, err := history.ParseStarted(event); err == nil {
		t.Fatal("ParseStarted: want wrong-event-type error, got nil")
	}
}
