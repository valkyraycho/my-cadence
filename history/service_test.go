package history_test

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/valkyraycho/my-cadence/history"

	_ "github.com/mattn/go-sqlite3"
)

func openRawSQLiteDB(t *testing.T, dsn string) *sql.DB {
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
	return db
}

func TestNewServiceMigratesDatabaseBeforeServing(t *testing.T) {
	db := openRawSQLiteDB(t, filepath.Join(t.TempDir(), "history.db"))

	service, err := history.NewService(db)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}
	if service == nil {
		t.Fatal("NewService returned nil service")
	}

	if err := service.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
		return input, nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	server := httptest.NewServer(service.Handler())
	defer server.Close()

	response := postJSON(t, server.Client(), server.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-service-start",
		WorkflowType: "echo",
		Input:        []byte("hello"),
	})
	defer response.Body.Close()
	if response.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("status = %d, want %d; body = %s", response.StatusCode, http.StatusCreated, body)
	}
}

func TestNewServiceLeavesCallerOwnedDatabaseOpen(t *testing.T) {
	db := openRawSQLiteDB(t, filepath.Join(t.TempDir(), "history.db"))

	if _, err := history.NewService(db); err != nil {
		t.Fatalf("NewService: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("database was closed by NewService: %v", err)
	}
}

func TestNewServiceIsIdempotentAcrossRestart(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "history.db")

	db1 := openRawSQLiteDB(t, dbPath)
	service1, err := history.NewService(db1)
	if err != nil {
		t.Fatalf("NewService #1: %v", err)
	}
	if err := service1.RegisterWorkflow("echo", func(_ context.Context, input []byte) ([]byte, error) {
		return input, nil
	}); err != nil {
		t.Fatalf("RegisterWorkflow: %v", err)
	}

	server1 := httptest.NewServer(service1.Handler())
	startResponse := postJSON(t, server1.Client(), server1.URL+"/v1/workflows", startWorkflowRequest{
		WorkflowID:   "wf-service-restart",
		WorkflowType: "echo",
		Input:        []byte("durable"),
	})
	if startResponse.StatusCode != http.StatusCreated {
		t.Fatalf("start status = %d, want %d", startResponse.StatusCode, http.StatusCreated)
	}
	startResponse.Body.Close()
	server1.Close()
	if err := db1.Close(); err != nil {
		t.Fatalf("close first database: %v", err)
	}

	db2 := openRawSQLiteDB(t, dbPath)
	service2, err := history.NewService(db2)
	if err != nil {
		t.Fatalf("NewService #2: %v", err)
	}
	server2 := httptest.NewServer(service2.Handler())
	defer server2.Close()

	response, err := server2.Client().Get(server2.URL + "/v1/workflows/wf-service-restart/history")
	if err != nil {
		t.Fatalf("GET history after restart: %v", err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusOK)
	}

	var result historyResponse
	decodeJSON(t, response, &result)
	if len(result.Events) != 1 {
		t.Fatalf("history length after restart = %d, want 1", len(result.Events))
	}
	if result.Events[0].ID != 1 {
		t.Errorf("event ID after restart = %d, want 1", result.Events[0].ID)
	}

}

func TestNewServiceReturnsMigrationError(t *testing.T) {
	db := openRawSQLiteDB(t, filepath.Join(t.TempDir(), "history.db"))

	// An incompatible pre-existing table makes migration fail. The service must
	// refuse to start rather than serving against an unknown schema.
	if _, err := db.Exec(`CREATE TABLE history (legacy_column TEXT NOT NULL)`); err != nil {
		t.Fatalf("create incompatible table: %v", err)
	}

	service, err := history.NewService(db)
	if err == nil {
		t.Fatal("NewService: want migration error, got nil")
	}
	if service != nil {
		t.Fatal("NewService returned a service after migration failed")
	}
}

func TestServiceCanServeOverTCPAndShutdown(t *testing.T) {
	db := openRawSQLiteDB(t, filepath.Join(t.TempDir(), "history.db"))
	service, err := history.NewService(db)
	if err != nil {
		t.Fatalf("NewService: %v", err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	server := &http.Server{Handler: service.Handler()}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()

	response, err := http.Get("http://" + listener.Addr().String() + "/v1/workflows/missing/history")
	if err != nil {
		t.Fatalf("GET over TCP: %v", err)
	}
	response.Body.Close()
	if response.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want %d", response.StatusCode, http.StatusNotFound)
	}

	if err := server.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-serveErr; !errors.Is(err, http.ErrServerClosed) {
		t.Fatalf("Serve error = %v, want http.ErrServerClosed", err)
	}
}
