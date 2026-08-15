package history

import (
	"encoding/json"
	"time"
)

type EventType string

const (
	EventTypeWorkflowExecutionStarted   EventType = "WorkflowExecutionStarted"
	EventTypeWorkflowExecutionCompleted EventType = "WorkflowExecutionCompleted"
)

type Event struct {
	ID        int64           `json:"id"`
	Timestamp time.Time       `json:"timestamp"`
	Type      EventType       `json:"type"`
	Data      json.RawMessage `json:"data"`
}
