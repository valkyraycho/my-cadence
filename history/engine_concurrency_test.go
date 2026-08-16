package history_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

func TestProcessDecisionTaskDoesNotAppendDuplicateCompletion(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)

	var calls int
	var callsMu sync.Mutex
	if err := e.RegisterWorkflow("echo", func(context.Context, []byte) ([]byte, error) {
		callsMu.Lock()
		defer callsMu.Unlock()
		calls++
		return []byte("done"), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}
	if _, err := e.StartWorkflow(ctx, "wf", "echo", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	if err := e.ProcessDecisionTask(ctx, "wf"); err != nil {
		t.Fatalf("first ProcessDecisionTask: %v", err)
	}
	if err := e.ProcessDecisionTask(ctx, "wf"); !errors.Is(err, history.ErrWorkflowAlreadyCompleted) {
		t.Fatalf("second ProcessDecisionTask = %v, want ErrWorkflowAlreadyCompleted", err)
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("history length = %d, want 2", len(got))
	}
	callsMu.Lock()
	defer callsMu.Unlock()
	if calls != 1 {
		t.Errorf("workflow calls = %d, want 1", calls)
	}
}
