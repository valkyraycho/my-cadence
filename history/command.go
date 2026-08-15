package history

import "encoding/json"

type CommandType string

const (
	CommandTypeCompleteWorkflowExecution CommandType = "CompleteWorkflowExecution"
)

type Command struct {
	Type CommandType
	Data json.RawMessage
}

type CompleteWorkflowExecutionCommand struct {
	Result []byte `json:"result"`
}
