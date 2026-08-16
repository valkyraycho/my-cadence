package history_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/valkyraycho/my-cadence/history"

	_ "github.com/mattn/go-sqlite3"
)

func TestStartWorkflowAppendsStartedEvent(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)

	workflowID := "wf-1"
	workflowType := "greet"
	workflowInput := []byte("world")
	called := false

	if err := e.RegisterWorkflow(workflowType, func(ctx context.Context, input []byte) ([]byte, error) {
		called = true
		return []byte("hello " + string(input)), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	firstID, err := e.StartWorkflow(ctx, workflowID, workflowType, workflowInput)
	if err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if firstID != 1 {
		t.Errorf("first event ID = %d, want 1", firstID)
	}
	if called {
		t.Fatal("StartWorkflow ran the workflow; it should only record the Started event")
	}

	got, err := store.ReadHistory(ctx, workflowID)
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("history length = %d, want 1 (only Started)", len(got))
	}

	ev := got[0]
	if ev.ID != 1 {
		t.Errorf("event ID = %d, want 1", ev.ID)
	}
	if ev.Type != history.EventTypeWorkflowExecutionStarted {
		t.Errorf("event type = %q, want %q", ev.Type, history.EventTypeWorkflowExecutionStarted)
	}

	var attrs history.WorkflowExecutionStartedAttributes
	if err := json.Unmarshal(ev.Data, &attrs); err != nil {
		t.Fatalf("decode Started payload: %v", err)
	}
	if attrs.WorkflowType != workflowType || !bytes.Equal(attrs.Input, workflowInput) {
		t.Errorf("payload mismatch: type=%q input=%q", attrs.WorkflowType, attrs.Input)
	}
}

func TestProcessDecisionTaskAppendsCompleted(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)

	workflowType := "uppercase"
	if err := e.RegisterWorkflow(workflowType, func(ctx context.Context, input []byte) ([]byte, error) {
		return bytes.ToUpper(input), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if _, err := e.StartWorkflow(ctx, "wf-2", workflowType, []byte("hi")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if err := e.ProcessDecisionTask(ctx, "wf-2"); err != nil {
		t.Fatalf("ProcessDecisionTask: %v", err)
	}

	got, err := store.ReadHistory(ctx, "wf-2")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("history length = %d, want 2", len(got))
	}

	if got[0].ID != 1 || got[1].ID != 2 {
		t.Errorf("event IDs = [%d, %d], want [1, 2]", got[0].ID, got[1].ID)
	}
	if got[1].Type != history.EventTypeWorkflowExecutionCompleted {
		t.Errorf("event type = %q, want %q", got[1].Type, history.EventTypeWorkflowExecutionCompleted)
	}

	var attrs history.WorkflowExecutionCompletedAttributes
	if err := json.Unmarshal(got[1].Data, &attrs); err != nil {
		t.Fatalf("decode Completed payload: %v", err)
	}
	if string(attrs.Result) != "HI" {
		t.Errorf("result = %q, want %q", attrs.Result, "HI")
	}
}

func TestReplayAfterRestartProducesSameResult(t *testing.T) {
	ctx := context.Background()
	fn := func(ctx context.Context, input []byte) ([]byte, error) {
		return []byte("result:" + string(input)), nil
	}
	dbPath := filepath.Join(t.TempDir(), "workflow.db")

	// First process: open and migrate the database, then write durable history.
	db1, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	if err := history.Migrate(db1); err != nil {
		t.Fatalf("history.Migrate: %v", err)
	}
	s1 := history.NewSQLiteStore(db1)
	e1 := history.NewEngine(s1)
	if err := e1.RegisterWorkflow("compute", fn); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}
	if _, err := e1.StartWorkflow(ctx, "wf", "compute", []byte("input")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if err := e1.ProcessDecisionTask(ctx, "wf"); err != nil {
		t.Fatalf("ProcessDecisionTask: %v", err)
	}
	if err := s1.Close(); err != nil {
		t.Fatalf("close first store: %v", err)
	}

	// Restart: use a new database handle and a new engine over the same file.
	db2, err := sql.Open("sqlite3", dbPath)
	if err != nil {
		t.Fatalf("sql.Open after restart: %v", err)
	}
	defer db2.Close()
	if err := history.Migrate(db2); err != nil {
		t.Fatalf("history.Migrate after restart: %v", err)
	}
	s2 := history.NewSQLiteStore(db2)
	e2 := history.NewEngine(s2)
	if err := e2.RegisterWorkflow("compute", fn); err != nil {
		t.Fatalf("RegisterWorkflow after restart: %v", err)
	}

	got, err := e2.Replay(ctx, "wf")
	if err != nil {
		t.Fatalf("Replay after restart: %v", err)
	}
	if string(got) != "result:input" {
		t.Errorf("replayed result = %q, want %q", got, "result:input")
	}

	if err := e2.ProcessDecisionTask(ctx, "wf"); !errors.Is(err, history.ErrWorkflowAlreadyCompleted) {
		t.Fatalf("ProcessDecisionTask = %v, want ErrWorkflowAlreadyCompleted", err)
	}
	gotHistory, err := s2.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory after restart: %v", err)
	}
	if len(gotHistory) != 2 {
		t.Fatalf("history length = %d, want 2 (no double-append)", len(gotHistory))
	}
}

func TestUnknownWorkflowTypeErrorsWithoutAppending(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	e := history.NewEngine(store)

	// Validation happens when the decision task runs, not when the start event is
	// recorded. The type is durable history, so a worker can register it later.
	if _, err := e.StartWorkflow(ctx, "wf", "does-not-exist", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	err := e.ProcessDecisionTask(ctx, "wf")
	if err == nil {
		t.Fatal("ProcessDecisionTask: want unknown workflow type error, got nil")
	}
	if !strings.Contains(err.Error(), "does-not-exist") {
		t.Errorf("error %q does not name the missing workflow type", err)
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("history length = %d, want 1 after failed decision", len(got))
	}
}

func TestProcessDecisionTaskMissingExecutionReturnsSentinel(t *testing.T) {
	e := history.NewEngine(newInMemoryStore())

	err := e.ProcessDecisionTask(context.Background(), "missing")
	if !errors.Is(err, history.ErrExecutionNotFound) {
		t.Fatalf("ProcessDecisionTask = %v, want ErrExecutionNotFound", err)
	}
}
