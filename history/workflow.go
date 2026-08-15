package history

import "context"

// WorkflowFunc is user workflow code: deterministic input → output.
type WorkflowFunc func(ctx context.Context, input []byte) ([]byte, error)
