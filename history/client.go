package history

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// HTTPClient is a thin client for the history service's public HTTP API. It is
// intended for the worker and future frontend processes, which talk to history
// over the wire rather than calling the Engine directly.
type HTTPClient struct {
	baseURL string
	client  *http.Client
}

// NewHTTPClient builds an HTTPClient for the given history service base URL
// (e.g. "http://localhost:8080") using a default HTTP client.
func NewHTTPClient(baseURL string) *HTTPClient {
	return NewHTTPClientWithClient(baseURL, &http.Client{})
}

// NewHTTPClientWithClient builds an HTTPClient over a caller-provided HTTP
// client, which is useful for injecting timeouts or test transports.
func NewHTTPClientWithClient(baseURL string, client *http.Client) *HTTPClient {
	baseURL = strings.TrimRight(baseURL, "/")
	return &HTTPClient{baseURL: baseURL, client: client}
}

// StartWorkflow records a workflow execution start with the history service,
// returning the started event's sequence ID.
func (c *HTTPClient) StartWorkflow(ctx context.Context, workflowID, workflowType string, input []byte) (int64, error) {
	req := startWorkflowRequest{
		WorkflowID:   workflowID,
		WorkflowType: workflowType,
		Input:        input,
	}

	var resp startWorkflowResponse
	if err := c.doJSON(ctx, http.MethodPost, "/v1/workflows", req, &resp); err != nil {
		return 0, err
	}
	return resp.EventID, nil
}

// CompleteWorkflow submits a workflow result produced by an external worker.
// It returns an error if the workflow is missing or already completed.
func (c *HTTPClient) CompleteWorkflow(ctx context.Context, workflowID string, result []byte) error {
	req := completeWorkflowRequest{Result: result}
	path := "/v1/workflows/" + url.PathEscape(workflowID) + "/completion"
	return c.doJSON(ctx, http.MethodPost, path, req, nil)
}

// GetHistory fetches the full event history for a workflow execution over HTTP.
// It is the read-side half the worker needs to replay a workflow locally.
func (c *HTTPClient) GetHistory(ctx context.Context, workflowID string) ([]Event, error) {
	path := "/v1/workflows/" + url.PathEscape(workflowID) + "/history"

	var resp getHistoryResponse
	if err := c.doJSON(ctx, http.MethodGet, path, nil, &resp); err != nil {
		return nil, err
	}
	return resp.Events, nil
}

// doJSON marshals req as JSON, POSTs it to path, and decodes a JSON response
// into resp (which may be nil). Any non-2xx status is returned as an error.
func (c *HTTPClient) doJSON(ctx context.Context, method, path string, req, resp any) error {
	var body io.Reader
	if req != nil {
		data, err := json.Marshal(req)
		if err != nil {
			return fmt.Errorf("marshal request: %w", err)
		}
		body = bytes.NewReader(data)
	}

	httpReq, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, body)
	if err != nil {
		return fmt.Errorf("build %s request: %w", method, err)
	}
	if body != nil {
		httpReq.Header.Set("Content-Type", "application/json")
	}

	httpResp, err := c.client.Do(httpReq)
	if err != nil {
		return fmt.Errorf("perform %s request: %w", method, err)
	}
	defer httpResp.Body.Close()

	if httpResp.StatusCode < 200 || httpResp.StatusCode >= 300 {
		msg, _ := io.ReadAll(httpResp.Body)
		return fmt.Errorf("history service returned %s: %s", httpResp.Status, strings.TrimSpace(string(msg)))
	}

	if resp == nil {
		return nil
	}
	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}
