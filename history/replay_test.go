package history_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

func TestReplayIsDeterministicAndDoesNotAppend(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)
	if err := e.RegisterWorkflow("echo", func(ctx context.Context, input []byte) ([]byte, error) {
		return append([]byte("result:"), input...), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}
	if _, err := e.StartWorkflow(ctx, "wf", "echo", []byte("payload")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	first, err := e.Replay(ctx, "wf")
	if err != nil {
		t.Fatalf("Replay #1: %v", err)
	}
	second, err := e.Replay(ctx, "wf")
	if err != nil {
		t.Fatalf("Replay #2: %v", err)
	}
	if !bytes.Equal(first, second) {
		t.Errorf("replay results differ: first=%q second=%q", first, second)
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("history length = %d, want 1; Replay must not append", len(got))
	}
}

func TestReplayMissingExecutionReturnsSentinel(t *testing.T) {
	e := history.NewEngine(newInMemoryStore())

	_, err := e.Replay(context.Background(), "missing")
	if err == nil {
		t.Fatal("Replay: want missing-execution error, got nil")
	}
}
