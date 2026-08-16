package history_test

import (
	"context"
	"errors"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

func TestRegisterWorkflowRejectsNilFunction(t *testing.T) {
	e := history.NewEngine(newInMemoryStore())

	err := e.RegisterWorkflow("nil-workflow", nil)
	if err == nil {
		t.Fatal("RegisterWorkflow: want nil-function error, got nil")
	}
}

func TestRegisterWorkflowRejectsDuplicateName(t *testing.T) {
	e := history.NewEngine(newInMemoryStore())
	fn := func(context.Context, []byte) ([]byte, error) {
		return nil, nil
	}

	if err := e.RegisterWorkflow("duplicate", fn); err != nil {
		t.Fatalf("first RegisterWorkflow: %v", err)
	}
	if err := e.RegisterWorkflow("duplicate", fn); err == nil {
		t.Fatal("second RegisterWorkflow: want duplicate-name error, got nil")
	}
}

func TestWorkflowFunctionErrorIsReturnedAndNotPersisted(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)
	wantErr := errors.New("workflow failed")
	if err := e.RegisterWorkflow("fails", func(context.Context, []byte) ([]byte, error) {
		return nil, wantErr
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if _, err := e.StartWorkflow(ctx, "wf", "fails", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if err := e.ProcessDecisionTask(ctx, "wf"); !errors.Is(err, wantErr) {
		t.Fatalf("ProcessDecisionTask = %v, want %v", err, wantErr)
	}

	evs, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(evs) != 1 {
		t.Fatalf("history length = %d, want 1 after failed workflow", len(evs))
	}
}
