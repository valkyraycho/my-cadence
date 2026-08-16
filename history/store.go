package history

import "context"

// Store persists event histories. Implementations back it with a real durable store.
type Store interface {
	// CreateHistory records the first (start) event for an execution atomically.
	CreateHistory(ctx context.Context, workflowID string, event Event) error
	// AppendEvents atomically appends a batch of events to an execution's history.
	AppendEvents(ctx context.Context, workflowID string, events []Event) error
	// ReadHistory returns the execution's events in ID order.
	ReadHistory(ctx context.Context, workflowID string) ([]Event, error)
}
