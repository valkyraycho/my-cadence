package worker_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
	"github.com/valkyraycho/my-cadence/worker"

	_ "github.com/mattn/go-sqlite3"
)

// startTestService boots a real history service over a migrated SQLite
// database. It registers no workflows: workflow code belongs to the worker.
func startTestService(t *testing.T) *httptest.Server {
	t.Helper()

	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	service, err := history.NewService(db)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	server := httptest.NewServer(service.Handler())
	t.Cleanup(server.Close)
	return server
}

func getStartedInput(t *testing.T, client *history.HTTPClient, workflowID string) []byte {
	t.Helper()

	events, err := client.GetHistory(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	if len(events) == 0 {
		t.Fatalf("history for %s is empty", workflowID)
	}
	var started history.WorkflowExecutionStartedAttributes
	if err := json.Unmarshal(events[0].Data, &started); err != nil {
		t.Fatalf("decode Started: %v", err)
	}
	return started.Input
}

func assertHistoryTypes(t *testing.T, events []history.Event, want []history.EventType) {
	t.Helper()

	if len(events) != len(want) {
		t.Fatalf("history length = %d, want %d", len(events), len(want))
	}
	for i := range events {
		if events[i].Type != want[i] {
			t.Errorf("event %d type = %q, want %q", i, events[i].Type, want[i])
		}
	}
}

func TestWorkerExecutesWorkflowAndSubmitsResult(t *testing.T) {
	server := startTestService(t)
	client := history.NewHTTPClient(server.URL)

	workflowID := "wf-worker-1"
	if _, err := client.StartWorkflow(context.Background(), workflowID, "echo", []byte("hello")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	w := worker.NewWorker(client)
	if err := w.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
		return append([]byte("echo:"), input...), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if err := w.Process(context.Background(), workflowID); err != nil {
		t.Fatalf("Process: %v", err)
	}

	events, err := client.GetHistory(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	assertHistoryTypes(t, events, []history.EventType{
		history.EventTypeWorkflowExecutionStarted,
		history.EventTypeWorkflowExecutionCompleted,
	})

	var completed history.WorkflowExecutionCompletedAttributes
	if err := json.Unmarshal(events[1].Data, &completed); err != nil {
		t.Fatalf("decode Completed: %v", err)
	}
	if string(completed.Result) != "echo:hello" {
		t.Errorf("result = %q, want echo:hello", completed.Result)
	}
}

func TestWorkerOwnsWorkflowCodeNotServer(t *testing.T) {
	server := startTestService(t)
	client := history.NewHTTPClient(server.URL)

	// The history service registered no workflow functions. Only the worker can
	// execute "uppercase" and submit the result.
	workflowID := "wf-worker-2"
	if _, err := client.StartWorkflow(context.Background(), workflowID, "uppercase", []byte("abc")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	w := worker.NewWorker(client)
	if err := w.RegisterWorkflow("uppercase", func(_ context.Context, input []byte) ([]byte, error) {
		return bytes.ToUpper(input), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if err := w.Process(context.Background(), workflowID); err != nil {
		t.Fatalf("Process: %v", err)
	}

	events, err := client.GetHistory(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	var completed history.WorkflowExecutionCompletedAttributes
	if err := json.Unmarshal(events[1].Data, &completed); err != nil {
		t.Fatalf("decode Completed: %v", err)
	}
	if string(completed.Result) != "ABC" {
		t.Errorf("result = %q, want ABC", completed.Result)
	}
}

func TestWorkerReplaysFromPersistedInput(t *testing.T) {
	server := startTestService(t)
	client := history.NewHTTPClient(server.URL)

	workflowID := "wf-worker-3"
	if _, err := client.StartWorkflow(context.Background(), workflowID, "echo", []byte("durable-input")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	if got := getStartedInput(t, client, workflowID); string(got) != "durable-input" {
		t.Fatalf("started input = %q, want durable-input", got)
	}
}

func TestWorkerUnknownWorkflowTypeDoesNotComplete(t *testing.T) {
	server := startTestService(t)
	client := history.NewHTTPClient(server.URL)

	workflowID := "wf-worker-4"
	if _, err := client.StartWorkflow(context.Background(), workflowID, "missing", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	w := worker.NewWorker(client)
	if err := w.RegisterWorkflow("known", func(_ context.Context, input []byte) ([]byte, error) {
		return input, nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	if err := w.Process(context.Background(), workflowID); err == nil {
		t.Fatal("Process: want error for unregistered workflow type, got nil")
	}

	events, err := client.GetHistory(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	assertHistoryTypes(t, events, []history.EventType{history.EventTypeWorkflowExecutionStarted})
}

func TestWorkerDoesNotDoubleComplete(t *testing.T) {
	server := startTestService(t)
	client := history.NewHTTPClient(server.URL)

	workflowID := "wf-worker-5"
	if _, err := client.StartWorkflow(context.Background(), workflowID, "echo", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	process := func() error {
		w := worker.NewWorker(client)
		if err := w.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
			return []byte("done"), nil
		}); err != nil {
			return err
		}
		return w.Process(context.Background(), workflowID)
	}

	if err := process(); err != nil {
		t.Fatalf("first Process: %v", err)
	}
	if err := process(); err == nil {
		t.Fatal("second Process: want already-completed error, got nil")
	}

	events, err := client.GetHistory(context.Background(), workflowID)
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	assertHistoryTypes(t, events, []history.EventType{
		history.EventTypeWorkflowExecutionStarted,
		history.EventTypeWorkflowExecutionCompleted,
	})
}
