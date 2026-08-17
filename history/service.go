package history

import (
	"database/sql"
	"errors"
	"fmt"
	"net/http"
)

type Service struct {
	engine  *Engine
	handler http.Handler
}

func NewService(db *sql.DB) (*Service, error) {
	if db == nil {
		return nil, errors.New("history: nil database")
	}
	if err := Migrate(db); err != nil {
		return nil, fmt.Errorf("migrate history database: %w", err)
	}

	store := NewSQLiteStore(db)
	engine := NewEngine(store)

	return &Service{
		engine:  engine,
		handler: NewHTTPHandler(engine),
	}, nil
}

// RegisterWorkflow makes a workflow available to executions handled by this
// service. Registration happens during process startup, before requests are
// served.
func (s *Service) RegisterWorkflow(workflowType string, fn WorkflowFunc) error {
	if s == nil || s.engine == nil {
		return errors.New("history: service is not initialized")
	}
	return s.engine.RegisterWorkflow(workflowType, fn)
}

func (s *Service) Handler() http.Handler {
	if s == nil {
		return nil
	}
	return s.handler
}
