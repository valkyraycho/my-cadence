package history

import (
	"encoding/json"
	"fmt"
	"time"
)

type EventType string

const (
	EventTypeWorkflowExecutionStarted   EventType = "WorkflowExecutionStarted"
	EventTypeWorkflowExecutionCompleted EventType = "WorkflowExecutionCompleted"
)

// Event is one immutable record in a workflow execution's history
type Event struct {
	ID        int64           `json:"id"`
	Timestamp time.Time       `json:"timestamp"`
	Type      EventType       `json:"type"`
	Data      json.RawMessage `json:"data"`
}

// WorkflowExecutionStartedAttributes is the payload of a Started event.
// WorkflowType records which function the execution runs — Replay needs it to
// look the function up in the registry, so it must live in the durable history.
type WorkflowExecutionStartedAttributes struct {
	WorkflowType string `json:"workflowType"`
	Input        []byte `json:"input"`
}

// WorkflowExecutionCompletedAttributes is the payload of a Completed event.
type WorkflowExecutionCompletedAttributes struct {
	Result []byte `json:"result"`
}

func MakeEvent(eventType EventType, attrs any) (Event, error) {
	data, err := json.Marshal(attrs)
	if err != nil {
		return Event{}, fmt.Errorf("make event marshal: %w", err)
	}
	return Event{
		Type: eventType,
		Data: json.RawMessage(data),
	}, nil
}

func ParseStarted(event Event) (WorkflowExecutionStartedAttributes, error) {
	var attrs WorkflowExecutionStartedAttributes
	if event.Type != EventTypeWorkflowExecutionStarted {
		return attrs, fmt.Errorf("parse started attributes: event type %q is not %q", event.Type, EventTypeWorkflowExecutionStarted)
	}
	if err := json.Unmarshal(event.Data, &attrs); err != nil {
		return attrs, fmt.Errorf("parse started attributes: %w", err)
	}
	return attrs, nil
}
