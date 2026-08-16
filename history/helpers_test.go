package history_test

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"sync"

	"testing"

	_ "github.com/mattn/go-sqlite3"

	"github.com/valkyraycho/my-cadence/history"
)

// memoryStore is an in-memory Store for engine and workflow tests. It is not a
// durability test; the SQLite tests cover persistence separately.
type memoryStore struct {
	mu     sync.Mutex
	events map[string][]history.Event
}

var _ history.Store = (*memoryStore)(nil)

func newInMemoryStore() *memoryStore {
	return &memoryStore{events: make(map[string][]history.Event)}
}

func newSQLiteStore(t *testing.T) *history.SQLiteStore {
	t.Helper()
	return newSQLiteStoreAt(t, filepath.Join(t.TempDir(), "workflow.db"))
}

func newSQLiteStoreAt(t *testing.T, dsn string) *history.SQLiteStore {
	t.Helper()

	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := db.Close(); err != nil {
			t.Errorf("close database: %v", err)
		}
	})

	if err := history.Migrate(db); err != nil {
		t.Fatalf("history.Migrate: %v", err)
	}
	return history.NewSQLiteStore(db)
}

func (m *memoryStore) CreateHistory(_ context.Context, workflowID string, event history.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.events[workflowID]; ok {
		return fmt.Errorf("history for %q already exists", workflowID)
	}
	m.events[workflowID] = []history.Event{event}
	return nil
}

func (m *memoryStore) AppendEvents(_ context.Context, workflowID string, events []history.Event) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.events[workflowID] = append(m.events[workflowID], events...)
	return nil
}

func (m *memoryStore) ReadHistory(_ context.Context, workflowID string) ([]history.Event, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	evs, ok := m.events[workflowID]
	if !ok {
		return nil, history.ErrExecutionNotFound
	}
	// Return a copy so callers cannot mutate the store through a returned slice.
	return append([]history.Event(nil), evs...), nil
}

func TestMemoryStoreReturnsCopies(t *testing.T) {
	ctx := context.Background()
	store := newInMemoryStore()
	started := history.Event{ID: 1, Type: history.EventTypeWorkflowExecutionStarted}
	if err := store.CreateHistory(ctx, "wf", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	got[0].Type = "corrupted"

	again, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory again: %v", err)
	}
	if again[0].Type != history.EventTypeWorkflowExecutionStarted {
		t.Fatalf("store was mutated through returned slice: type = %q", again[0].Type)
	}
}
