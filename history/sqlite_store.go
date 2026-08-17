package history

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/mattn/go-sqlite3"
)

var _ Store = (*SQLiteStore)(nil)

type SQLiteStore struct {
	db *sql.DB
}

func NewSQLiteStore(db *sql.DB) *SQLiteStore {
	return &SQLiteStore{
		db: db,
	}
}

func (s *SQLiteStore) Close() error {
	return s.db.Close()
}

func (s *SQLiteStore) CreateHistory(ctx context.Context, workflowID string, event Event) error {
	query := `INSERT INTO history (workflow_id, event_id, timestamp, type, data) VALUES (?, ?, ?, ?, ?)`
	_, err := s.db.ExecContext(
		ctx,
		query,
		workflowID,
		event.ID,
		event.Timestamp.UTC().Format(time.RFC3339Nano),
		string(event.Type),
		[]byte(event.Data),
	)
	if err != nil {
		var sqliteErr sqlite3.Error
		switch {
		case errors.As(err, &sqliteErr) && errors.Is(sqliteErr.Code, sqlite3.ErrConstraint):
			return ErrWorkflowAlreadyExists
		default:
			return fmt.Errorf("insert history event: %w", err)
		}
	}
	return nil
}

func (s *SQLiteStore) AppendEvents(ctx context.Context, workflowID string, events []Event) error {
	if len(events) == 0 {
		return nil
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin transaction for appending history events: %w", err)
	}
	defer tx.Rollback()

	query := `INSERT INTO history (workflow_id, event_id, timestamp, type, data) VALUES (?, ?, ?, ?, ?)`

	stmt, err := tx.PrepareContext(ctx, query)
	if err != nil {
		return fmt.Errorf("prepare transaction statement %s for appending history events: %w", query, err)
	}
	defer stmt.Close()

	for _, e := range events {
		_, err := stmt.ExecContext(
			ctx,
			workflowID,
			e.ID,
			e.Timestamp.UTC().Format(time.RFC3339Nano),
			string(e.Type),
			[]byte(e.Data),
		)
		if err != nil {
			return fmt.Errorf("execute statement for appending history event %+v: %w", e, err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit transaction for appending history events: %w", err)
	}

	return nil
}

func (s *SQLiteStore) ReadHistory(ctx context.Context, workflowID string) ([]Event, error) {
	query := `SELECT event_id, timestamp, type, data FROM history WHERE workflow_id = ? ORDER BY event_id`
	var events []Event

	rows, err := s.db.QueryContext(ctx, query, workflowID)
	if err != nil {
		return nil, fmt.Errorf("read history of workflow %s: %w", workflowID, err)
	}
	defer rows.Close()

	for rows.Next() {
		var e Event
		var timestamp string
		if err := rows.Scan(&e.ID, &timestamp, &e.Type, &e.Data); err != nil {
			return nil, fmt.Errorf("scan event %d of workflow %s: %w", e.ID, workflowID, err)
		}
		e.Timestamp, err = time.Parse(time.RFC3339Nano, timestamp)
		if err != nil {
			return nil, fmt.Errorf("parse event timestamp: %w", err)
		}
		events = append(events, e)
	}

	if err := rows.Err(); err != nil {
		return events, err
	}

	if len(events) == 0 {
		return nil, ErrExecutionNotFound
	}

	return events, nil
}
