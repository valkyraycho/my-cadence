package history_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

type completeWorkflowRequest struct {
	Result []byte `json:"result"`
}

func TestHTTPCompleteWorkflowAppendsWorkerResult(t *testing.T) {
	_, store, server := newHistoryHTTPServer(t)

	// The history service does not register the workflow. A separate worker will
	// execute it and submit only the result over HTTP.
	startResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-http-complete",
		WorkflowType: "worker-owned",
		Input:        []byte("input"),
	})
	if startResponse.StatusCode != http.StatusCreated {
		t.Fatalf("start status = %d, want %d", startResponse.StatusCode, http.StatusCreated)
	}
	startResponse.Body.Close()

	completeResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows/wf-http-complete/completion", completeWorkflowRequest{
		Result: []byte("worker-result"),
	})
	if completeResponse.StatusCode != http.StatusNoContent {
		t.Fatalf("completion status = %d, want %d", completeResponse.StatusCode, http.StatusNoContent)
	}
	completeResponse.Body.Close()

	events, err := store.ReadHistory(context.Background(), "wf-http-complete")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("history length = %d, want 2", len(events))
	}

	var attrs history.WorkflowExecutionCompletedAttributes
	if err := json.Unmarshal(events[1].Data, &attrs); err != nil {
		t.Fatalf("decode completion payload: %v", err)
	}
	if string(attrs.Result) != "worker-result" {
		t.Errorf("result = %q, want worker-result", attrs.Result)
	}
}

func TestHTTPCompleteWorkflowRejectsSecondCompletion(t *testing.T) {
	_, _, server := newHistoryHTTPServer(t)

	startResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-http-complete-once",
		WorkflowType: "worker-owned",
	})
	if startResponse.StatusCode != http.StatusCreated {
		t.Fatalf("start status = %d, want %d", startResponse.StatusCode, http.StatusCreated)
	}
	startResponse.Body.Close()

	request := completeWorkflowRequest{Result: []byte("first")}
	firstResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows/wf-http-complete-once/completion", request)
	if firstResponse.StatusCode != http.StatusNoContent {
		t.Fatalf("first completion status = %d, want %d", firstResponse.StatusCode, http.StatusNoContent)
	}
	firstResponse.Body.Close()

	secondResponse := postJSON(t, server.Client(), server.URL+"/v1/workflows/wf-http-complete-once/completion", request)
	defer secondResponse.Body.Close()
	if secondResponse.StatusCode != http.StatusConflict {
		t.Fatalf("second completion status = %d, want %d", secondResponse.StatusCode, http.StatusConflict)
	}
}
