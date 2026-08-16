package history

import (
	"context"
	"database/sql"

	_ "github.com/mattn/go-sqlite3"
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
	return nil
}

func (s *SQLiteStore) AppendEvents(ctx context.Context, workflowID string, events []Event) error {
	return nil
}

func (s *SQLiteStore) ReadHistory(ctx context.Context, workflowID string) ([]Event, error) {
	return nil, nil
}
