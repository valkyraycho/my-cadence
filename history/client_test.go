package history_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

func TestHTTPClientStartsWorkflow(t *testing.T) {
	engine, store, server := newHistoryHTTPServer(t)
	client := history.NewHTTPClient(server.URL)

	eventID, err := client.StartWorkflow(context.Background(), "wf-client-start", "client-workflow", []byte("input"))
	if err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if eventID != 1 {
		t.Errorf("event ID = %d, want 1", eventID)
	}

	if _, err := store.ReadHistory(context.Background(), "wf-client-start"); err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	_ = engine
}

func TestHTTPClientCompletesWorkflowWithResult(t *testing.T) {
	engine, store, server := newHistoryHTTPServer(t)
	client := history.NewHTTPClient(server.URL)

	if _, err := client.StartWorkflow(context.Background(), "wf-client-complete", "client-workflow", nil); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}
	if err := client.CompleteWorkflow(context.Background(), "wf-client-complete", []byte("result")); err != nil {
		t.Fatalf("CompleteWorkflow: %v", err)
	}

	events, err := store.ReadHistory(context.Background(), "wf-client-complete")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("history length = %d, want 2", len(events))
	}
	_ = engine
}

func TestHTTPClientReturnsRemoteErrors(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	client := history.NewHTTPClient(server.URL)

	err := client.CompleteWorkflow(context.Background(), "missing", []byte("result"))
	if err == nil {
		t.Fatal("CompleteWorkflow: want remote not-found error, got nil")
	}
}

func TestHTTPClientUsesProvidedHTTPClient(t *testing.T) {
	engine := history.NewEngine(newInMemoryStore())
	server := httptest.NewServer(history.NewHTTPHandler(engine))
	defer server.Close()

	customClient := &http.Client{}
	client := history.NewHTTPClientWithClient(server.URL, customClient)
	if client == nil {
		t.Fatal("NewHTTPClientWithClient returned nil")
	}
}

func TestHTTPClientGetHistoryReturnsEvents(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	client := history.NewHTTPClient(server.URL)

	if _, err := client.StartWorkflow(context.Background(), "wf-client-history", "client-workflow", []byte("input")); err != nil {
		t.Fatalf("StartWorkflow: %v", err)
	}

	events, err := client.GetHistory(context.Background(), "wf-client-history")
	if err != nil {
		t.Fatalf("GetHistory: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("history length = %d, want 1", len(events))
	}
	if events[0].Type != history.EventTypeWorkflowExecutionStarted {
		t.Errorf("event type = %q, want Started", events[0].Type)
	}
}

func TestHTTPClientGetHistoryReturnsRemoteError(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	client := history.NewHTTPClient(server.URL)

	_, err := client.GetHistory(context.Background(), "missing")
	if err == nil {
		t.Fatal("GetHistory: want remote not-found error, got nil")
	}
}
