package history_test

import (
	"context"
	"database/sql"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	"github.com/valkyraycho/my-cadence/history"

	_ "github.com/mattn/go-sqlite3"
)

func TestHTTPHandlerWorksWithMigratedSQLiteStore(t *testing.T) {
	db, err := sql.Open("sqlite3", filepath.Join(t.TempDir(), "history.db"))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	defer db.Close()

	if err := history.Migrate(db); err != nil {
		t.Fatalf("history.Migrate: %v", err)
	}

	store := history.NewSQLiteStore(db)
	engine := history.NewEngine(store)
	if err := engine.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
		return input, nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	server := httptest.NewServer(history.NewHTTPHandler(engine))
	defer server.Close()

	// The rest of the HTTP contract is covered by the in-memory store tests.
	// This test specifically proves the service can boot over a migrated DB.
	response, err := http.Get(server.URL + "/v1/workflows/missing/history")
	if err != nil {
		t.Fatalf("GET history: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusNotFound)
	}
}
