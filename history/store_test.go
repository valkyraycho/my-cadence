package history_test

import (
	"context"
	"testing"
	"time"

	"github.com/valkyraycho/my-cadence/history"
)

func TestCreateHistoryStoresTheInitialEvent(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	when := time.Date(2026, time.August, 15, 12, 0, 0, 0, time.UTC)
	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "greet", Input: []byte("world")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	started.Timestamp = when

	if err := store.CreateHistory(ctx, "wf-1", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	got, err := store.ReadHistory(ctx, "wf-1")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("history length = %d, want 1", len(got))
	}
	if got[0].ID != 1 || got[0].Type != history.EventTypeWorkflowExecutionStarted {
		t.Errorf("stored event = %+v, want ID=1 and Started type", got[0])
	}
	if !got[0].Timestamp.Equal(when) {
		t.Errorf("timestamp = %v, want %v", got[0].Timestamp, when)
	}
}

func TestAppendEventsPreservesIDOrder(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "wf"},
	)

	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	if err := store.CreateHistory(ctx, "wf-1", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	completed, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionCompleted,
		history.WorkflowExecutionCompletedAttributes{Result: []byte("done")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	completed.ID = 2
	if err := store.AppendEvents(ctx, "wf-1", []history.Event{completed}); err != nil {
		t.Fatalf("AppendEvents: %v", err)
	}

	got, err := store.ReadHistory(ctx, "wf-1")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("history length = %d, want 2", len(got))
	}
	if got[0].ID != 1 || got[1].ID != 2 {
		t.Errorf("event IDs = [%d, %d], want [1, 2]", got[0].ID, got[1].ID)
	}
}
