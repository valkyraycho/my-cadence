package history_test

import (
	"encoding/json"
	"testing"

	"github.com/valkyraycho/my-cadence/history"
)

func TestCompleteWorkflowCommandRoundTripsResult(t *testing.T) {
	want := history.CompleteWorkflowExecutionCommand{Result: []byte("done")}
	data, err := json.Marshal(want)
	if err != nil {
		t.Fatalf("Marshal command attributes: %v", err)
	}

	var got history.CompleteWorkflowExecutionCommand
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("Unmarshal command attributes: %v", err)
	}
	if string(got.Result) != string(want.Result) {
		t.Errorf("result = %q, want %q", got.Result, want.Result)
	}
}

func TestCommandCarriesTypeAndPayload(t *testing.T) {
	payload := history.CompleteWorkflowExecutionCommand{Result: []byte("done")}
	data, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("Marshal payload: %v", err)
	}
	cmd := history.Command{
		Type: history.CommandTypeCompleteWorkflowExecution,
		Data: data,
	}

	if cmd.Type != history.CommandTypeCompleteWorkflowExecution {
		t.Errorf("command type = %q, want %q", cmd.Type, history.CommandTypeCompleteWorkflowExecution)
	}
	var got history.CompleteWorkflowExecutionCommand
	if err := json.Unmarshal(cmd.Data, &got); err != nil {
		t.Fatalf("Unmarshal command payload: %v", err)
	}
	if string(got.Result) != "done" {
		t.Errorf("command result = %q, want %q", got.Result, "done")
	}
}
