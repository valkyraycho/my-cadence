package history_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

// These tests define the first M2 transport contract. The HTTP handler is the
// history service boundary; the underlying Engine remains the M1 core.
//
// Request and response payloads are deliberately represented by local test
// structs. The implementation may choose its own internal DTO names, but it
// must honor this wire format.
type startWorkflowRequest struct {
	WorkflowID   string `json:"workflow_id"`
	WorkflowType string `json:"workflow_type"`
	Input        []byte `json:"input"`
}

type startWorkflowResponse struct {
	EventID int64 `json:"event_id"`
}

type historyResponse struct {
	Events []history.Event `json:"events"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func newHistoryHTTPServer(t *testing.T) (*history.Engine, *memoryStore, *httptest.Server) {
	t.Helper()

	store := newInMemoryStore()
	engine := history.NewEngine(store)
	server := httptest.NewServer(history.NewHTTPHandler(engine))
	t.Cleanup(server.Close)
	return engine, store, server
}

func postJSON(t *testing.T, client *http.Client, url string, request any) *http.Response {
	t.Helper()

	body, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	response, err := client.Post(url, "application/json", bytes.NewReader(body))
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	return response
}

func decodeJSON[T any](t *testing.T, response *http.Response, destination *T) {
	t.Helper()
	defer response.Body.Close()
	if err := json.NewDecoder(response.Body).Decode(destination); err != nil {
		t.Fatalf("decode response JSON: %v", err)
	}
}

func TestHTTPStartWorkflowRecordsStartedEvent(t *testing.T) {
	engine, store, server := newHistoryHTTPServer(t)
	if err := engine.RegisterWorkflow("greet", func(context.Context, []byte) ([]byte, error) {
		return []byte("unused in start request"), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	response := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-http-start",
		WorkflowType: "greet",
		Input:        []byte("world"),
	})
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(response.Body)
		response.Body.Close()
		t.Fatalf("status = %d, want %d; body = %s", response.StatusCode, http.StatusCreated, body)
	}

	var result startWorkflowResponse
	decodeJSON(t, response, &result)
	if result.EventID != 1 {
		t.Errorf("event ID = %d, want 1", result.EventID)
	}

	events, err := store.ReadHistory(context.Background(), "wf-http-start")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("history length = %d, want 1", len(events))
	}
	if events[0].Type != history.EventTypeWorkflowExecutionStarted {
		t.Errorf("event type = %q, want Started", events[0].Type)
	}
}

func TestHTTPProcessDecisionTaskAppendsCompletedEvent(t *testing.T) {
	engine, store, server := newHistoryHTTPServer(t)
	if err := engine.RegisterWorkflow("uppercase", func(_ context.Context, input []byte) ([]byte, error) {
		return bytes.ToUpper(input), nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	startResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-http-process",
		WorkflowType: "uppercase",
		Input:        []byte("hello"),
	})
	if startResponse.StatusCode != http.StatusCreated {
		t.Fatalf("start status = %d, want %d", startResponse.StatusCode, http.StatusCreated)
	}
	startResponse.Body.Close()

	decisionResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows/wf-http-process/decision", struct{}{})
	if decisionResponse.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(decisionResponse.Body)
		decisionResponse.Body.Close()
		t.Fatalf("decision status = %d, want %d; body = %s", decisionResponse.StatusCode, http.StatusNoContent, body)
	}
	decisionResponse.Body.Close()

	events, err := store.ReadHistory(context.Background(), "wf-http-process")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("history length = %d, want 2", len(events))
	}
	if events[1].Type != history.EventTypeWorkflowExecutionCompleted {
		t.Errorf("event type = %q, want Completed", events[1].Type)
	}
	var attrs history.WorkflowExecutionCompletedAttributes
	if err := json.Unmarshal(events[1].Data, &attrs); err != nil {
		t.Fatalf("decode completion payload: %v", err)
	}
	if string(attrs.Result) != "HELLO" {
		t.Errorf("result = %q, want HELLO", attrs.Result)
	}
}

func TestHTTPGetHistoryReturnsEventsInOrder(t *testing.T) {
	engine, _, server := newHistoryHTTPServer(t)
	if err := engine.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
		return input, nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	startResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-http-history",
		WorkflowType: "echo",
		Input:        []byte("payload"),
	})
	if startResponse.StatusCode != http.StatusCreated {
		t.Fatalf("start status = %d, want %d", startResponse.StatusCode, http.StatusCreated)
	}
	startResponse.Body.Close()

	decisionResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows/wf-http-history/decision", struct{}{})
	if decisionResponse.StatusCode != http.StatusNoContent {
		t.Fatalf("decision status = %d, want %d", decisionResponse.StatusCode, http.StatusNoContent)
	}
	decisionResponse.Body.Close()

	response, err := server.Client().Get(server.URL + "/v1/workflows/wf-http-history/history")
	if err != nil {
		t.Fatalf("GET history: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("history status = %d, want %d", response.StatusCode, http.StatusOK)
	}

	var result historyResponse
	decodeJSON(t, response, &result)
	if len(result.Events) != 2 {
		t.Fatalf("history length = %d, want 2", len(result.Events))
	}
	if result.Events[0].ID != 1 || result.Events[1].ID != 2 {
		t.Errorf("event IDs = [%d, %d], want [1, 2]", result.Events[0].ID, result.Events[1].ID)
	}
}

func TestHTTPMalformedJSONReturnsBadRequest(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	response, err := server.Client().Post(
		server.URL+"/v1/workflows",
		"application/json",
		strings.NewReader(`{"workflow_id":`),
	)
	if err != nil {
		t.Fatalf("POST malformed JSON: %v", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusBadRequest {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusBadRequest)
	}
	var result errorResponse
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if result.Error == "" {
		t.Fatal("error response has empty error message")
	}
}

func TestHTTPMissingWorkflowReturnsNotFound(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	response := postJSON(t, server.Client(), server.URL+"/v1/workflows/missing/decision", struct{}{})
	defer response.Body.Close()

	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusNotFound)
	}
	var result errorResponse
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if result.Error == "" {
		t.Fatal("error response has empty error message")
	}
}

func TestHTTPUnsupportedMethodReturnsMethodNotAllowed(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)
	response, err := server.Client().Get(server.URL + "/v1/workflows")
	if err != nil {
		t.Fatalf("GET workflows: %v", err)
	}
	defer response.Body.Close()

	if response.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusMethodNotAllowed)
	}
}
