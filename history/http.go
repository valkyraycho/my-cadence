package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

type workflowHandler struct {
	engine *Engine
}

func NewHTTPHandler(engine *Engine) http.Handler {
	mux := http.NewServeMux()
	h := workflowHandler{
		engine,
	}

	mux.HandleFunc("POST /v1/workflows", h.handleStartWorkflow)
	mux.HandleFunc("POST /v1/workflows/{workflowID}/decision", h.handleProcessDecision)
	mux.HandleFunc("POST /v1/workflows/{workflowID}/completion", h.handleCompleteWorkflow)
	mux.HandleFunc("GET /v1/workflows/{workflowID}/history", h.handleGetHistory)

	return mux
}

// errorResponse defines the structured JSON format for errors
type errorResponse struct {
	Error string `json:"error"`
}

func jsonError(w http.ResponseWriter, message string, statusCode int) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)

	resp := errorResponse{Error: message}
	_ = json.NewEncoder(w).Encode(resp)
}

type startWorkflowRequest struct {
	WorkflowID   string `json:"workflow_id"`
	WorkflowType string `json:"workflow_type"`
	Input        []byte `json:"input"`
}

type startWorkflowResponse struct {
	EventID int64 `json:"event_id"`
}

func (h *workflowHandler) handleStartWorkflow(w http.ResponseWriter, r *http.Request) {
	var req startWorkflowRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "Invalid Request Body", http.StatusBadRequest)
		return
	}

	if req.WorkflowID == "" || req.WorkflowType == "" {
		jsonError(w, "Invalid Request Body", http.StatusBadRequest)
		return
	}

	eventID, err := h.engine.StartWorkflow(r.Context(), req.WorkflowID, req.WorkflowType, req.Input)
	if err != nil {
		switch {
		case errors.Is(err, ErrWorkflowAlreadyExists):
			jsonError(w, err.Error(), http.StatusConflict)
		default:
			jsonError(w, fmt.Sprintf("Internal Server Error: %v", err), http.StatusInternalServerError)
		}
		return
	}
	resp := startWorkflowResponse{
		EventID: eventID,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)

	_ = json.NewEncoder(w).Encode(resp)
}

func (h *workflowHandler) handleProcessDecision(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	if err := h.engine.ProcessDecisionTask(r.Context(), workflowID); err != nil {
		switch {
		case errors.Is(err, ErrExecutionNotFound):
			jsonError(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrWorkflowAlreadyCompleted):
			jsonError(w, err.Error(), http.StatusConflict)
		default:
			jsonError(w, fmt.Sprintf("Internal Server Error: %v", err), http.StatusInternalServerError)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type completeWorkflowRequest struct {
	Result []byte `json:"result"`
}

func (h *workflowHandler) handleCompleteWorkflow(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")

	var req completeWorkflowRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		jsonError(w, "Invalid Request Body", http.StatusBadRequest)
		return
	}

	if err := h.engine.CompleteWorkflow(r.Context(), workflowID, req.Result); err != nil {
		switch {
		case errors.Is(err, ErrExecutionNotFound):
			jsonError(w, err.Error(), http.StatusNotFound)
		case errors.Is(err, ErrWorkflowAlreadyCompleted):
			jsonError(w, err.Error(), http.StatusConflict)
		default:
			jsonError(w, fmt.Sprintf("Internal Server Error: %v", err), http.StatusInternalServerError)
		}
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type getHistoryResponse struct {
	Events []Event `json:"events"`
}

func (h *workflowHandler) handleGetHistory(w http.ResponseWriter, r *http.Request) {
	workflowID := r.PathValue("workflowID")
	events, err := h.engine.GetHistory(r.Context(), workflowID)
	if err != nil {
		switch {
		case errors.Is(err, ErrExecutionNotFound):
			jsonError(w, err.Error(), http.StatusNotFound)
		default:
			jsonError(w, fmt.Sprintf("Internal Server Error: %v", err), http.StatusInternalServerError)
		}
		return
	}

	resp := getHistoryResponse{
		Events: events,
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	_ = json.NewEncoder(w).Encode(resp)
}
