package history_test

import (
	"bytes"
	"context"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/valkyraycho/my-cadence/history"
)

func TestSQLiteStorePersistsAcrossStoreInstances(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "workflow.db")
	store1 := newSQLiteStoreAt(t, dbPath)

	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "wf", Input: []byte("input")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	started.Timestamp = time.Date(2026, time.August, 16, 12, 0, 0, 123456789, time.UTC)
	if err := store1.CreateHistory(ctx, "wf-1", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}
	if err := store1.Close(); err != nil {
		t.Fatalf("close first store: %v", err)
	}

	store2 := newSQLiteStoreAt(t, dbPath)
	got, err := store2.ReadHistory(ctx, "wf-1")
	if err != nil {
		t.Fatalf("ReadHistory after restart: %v", err)
	}
	if len(got) != 1 || got[0].ID != 1 {
		t.Fatalf("persisted history = %+v, want one event with ID 1", got)
	}
	if !got[0].Timestamp.Equal(started.Timestamp) {
		t.Errorf("timestamp = %v, want %v", got[0].Timestamp, started.Timestamp)
	}
	if !bytes.Equal(got[0].Data, started.Data) {
		t.Errorf("data = %s, want %s", got[0].Data, started.Data)
	}
}

func TestSQLiteStoreReturnsMissingExecutionSentinel(t *testing.T) {
	store := newSQLiteStore(t)

	_, err := store.ReadHistory(context.Background(), "missing")
	if !errors.Is(err, history.ErrExecutionNotFound) {
		t.Fatalf("ReadHistory = %v, want ErrExecutionNotFound", err)
	}
}

func TestSQLiteStoreRejectsDuplicateEventID(t *testing.T) {
	ctx := context.Background()
	store := newSQLiteStore(t)

	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "wf"},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	if err := store.CreateHistory(ctx, "wf", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	err = store.CreateHistory(ctx, "wf", started)
	if err == nil {
		t.Fatal("duplicate CreateHistory: want error, got nil")
	}
}

func TestSQLiteStoreAppendBatchIsAtomic(t *testing.T) {
	ctx := context.Background()
	store := newSQLiteStore(t)

	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "wf"},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	if err := store.CreateHistory(ctx, "wf", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	// The first event in this batch has a duplicate ID. A transactional append
	// must reject the entire batch, including the otherwise-valid second event.
	duplicate, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionCompleted,
		history.WorkflowExecutionCompletedAttributes{Result: []byte("bad")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	duplicate.ID = 1
	valid, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionCompleted,
		history.WorkflowExecutionCompletedAttributes{Result: []byte("should-not-land")},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	valid.ID = 2

	if err := store.AppendEvents(ctx, "wf", []history.Event{duplicate, valid}); err == nil {
		t.Fatal("AppendEvents: want duplicate-ID error, got nil")
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("history length = %d, want 1; failed batch partially committed", len(got))
	}
}

func TestSQLiteStoreConcurrentAppends(t *testing.T) {
	ctx := context.Background()
	store := newSQLiteStore(t)

	started, err := history.MakeEvent(
		history.EventTypeWorkflowExecutionStarted,
		history.WorkflowExecutionStartedAttributes{WorkflowType: "wf"},
	)
	if err != nil {
		t.Fatalf("MakeEvent: %v", err)
	}
	started.ID = 1
	if err := store.CreateHistory(ctx, "wf", started); err != nil {
		t.Fatalf("CreateHistory: %v", err)
	}

	const workers = 4
	const appendsPerWorker = 10
	var nextID int64 = 2
	var mu sync.Mutex
	var wg sync.WaitGroup
	errCh := make(chan error, workers*appendsPerWorker)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < appendsPerWorker; j++ {
				mu.Lock()
				id := nextID
				nextID++
				mu.Unlock()

				ev, err := history.MakeEvent(
					history.EventTypeWorkflowExecutionCompleted,
					history.WorkflowExecutionCompletedAttributes{Result: []byte("ok")},
				)
				if err != nil {
					errCh <- err
					return
				}
				ev.ID = id
				if err := store.AppendEvents(ctx, "wf", []history.Event{ev}); err != nil {
					errCh <- err
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent AppendEvents: %v", err)
	}

	got, err := store.ReadHistory(ctx, "wf")
	if err != nil {
		t.Fatalf("ReadHistory: %v", err)
	}
	wantLen := 1 + workers*appendsPerWorker
	if len(got) != wantLen {
		t.Fatalf("history length = %d, want %d", len(got), wantLen)
	}
	for i, ev := range got {
		wantID := int64(i + 1)
		if ev.ID != wantID {
			t.Errorf("event[%d].ID = %d, want %d", i, ev.ID, wantID)
		}
	}
}
