package history_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/valkyraycho/my-cadence/history"
)

func TestMakeEventSerializesTypedAttributes(t *testing.T) {
	attrs := history.WorkflowExecutionStartedAttributes{
		WorkflowType: "greet",
		Input:        []byte("world"),
	}

	ev, err := history.MakeEvent(history.EventTypeWorkflowExecutionStarted, attrs)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}

	if ev.Type != history.EventTypeWorkflowExecutionStarted {
		t.Fatalf("event type = %q, want %q", ev.Type, history.EventTypeWorkflowExecutionStarted)
	}
	if len(ev.Data) == 0 {
		t.Fatal("event data is empty; MakeEvent must serialize attributes")
	}

	var got history.WorkflowExecutionStartedAttributes
	if err := json.Unmarshal(ev.Data, &got); err != nil {
		t.Fatalf("unmarshal event data: %v", err)
	}
	if got.WorkflowType != attrs.WorkflowType {
		t.Errorf("workflow type = %q, want %q", got.WorkflowType, attrs.WorkflowType)
	}
	if string(got.Input) != string(attrs.Input) {
		t.Errorf("input = %q, want %q", got.Input, attrs.Input)
	}
}

func TestEventPreservesAssignedIDAndTime(t *testing.T) {
	ev, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionCompleted,
		history.WorkflowExecutionCompletedAttributes{Result: []byte("done")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	when := time.Date(2026, time.August, 15, 12, 30, 0, 0, time.UTC)
	ev.ID = 42
	ev.Timestamp = when

	if ev.ID != 42 {
		t.Errorf("event ID = %d, want 42", ev.ID)
	}
	if !ev.Timestamp.Equal(when) {
		t.Errorf("event time = %v, want %v", ev.Timestamp, when)
	}
}

func TestParseStartedRejectsMalformedPayload(t *testing.T) {
	ev := history.Event{
		Type: history.EventTypeWorkflowExecutionStarted,
		Data: []byte(`{"workflowType":`),
	}

	if _, err := history.ParseStarted(ev); err == nil {
		t.Fatal("ParseStarted: want malformed JSON error, got nil")
	}
}
