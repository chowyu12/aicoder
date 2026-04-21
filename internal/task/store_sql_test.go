package task

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// newSQLiteDB opens a fresh SQLite database in a per-test temp directory.
// Using a file-backed DB (rather than :memory:) keeps multiple *sql.Conn
// looking at the same data, which is what we need for the concurrent CAS
// test. WAL mode + a generous busy_timeout avoid spurious "database is
// locked" errors under write contention.
func newSQLiteDB(t *testing.T) *sql.DB {
	t.Helper()
	dir := t.TempDir()
	dsn := "file:" + filepath.Join(dir, "tasks.db")
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	for _, pragma := range []string{
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=NORMAL",
		"PRAGMA busy_timeout=10000",
		"PRAGMA foreign_keys=ON",
	} {
		if _, err := db.Exec(pragma); err != nil {
			t.Fatalf("pragma %q: %v", pragma, err)
		}
	}
	if err := EnsureSchema(t.Context(), db, SchemaSQLite); err != nil {
		t.Fatalf("ensure schema: %v", err)
	}
	return db
}

func newSQLStore(t *testing.T) *SQLStore {
	db := newSQLiteDB(t)
	s := NewSQLStore(db)
	// Freeze time so CreatedAt/UpdatedAt assertions stay deterministic;
	// the concurrent test overrides this with real time.Now for ordering.
	s.Now = func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }
	return s
}

// --- basic contract ---------------------------------------------------------

func TestSQLStore_CreateAndGet(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()

	seed := &Task{
		ID: "t1", Repo: "r", BaseRef: "main", Kind: "base_crud",
		Title: "hello", Prompt: "p",
		Metadata: map[string]string{"ones_id": "CE-42"},
	}
	got, err := s.Create(ctx, seed)
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	if got.State != StateCreated || got.StateVersion != 1 {
		t.Fatalf("got state=%s version=%d", got.State, got.StateVersion)
	}

	readback, err := s.Get(ctx, "t1")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if readback.Title != "hello" || readback.Kind != "base_crud" {
		t.Fatalf("round trip lost fields: %+v", readback)
	}
	if readback.Metadata["ones_id"] != "CE-42" {
		t.Fatalf("metadata lost: %+v", readback.Metadata)
	}
}

func TestSQLStore_CreateDuplicate(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	if _, err := s.Create(ctx, &Task{ID: "t1", Prompt: "p"}); err != nil {
		t.Fatal(err)
	}
	_, err := s.Create(ctx, &Task{ID: "t1", Prompt: "p"})
	if !errors.Is(err, ErrDuplicateTask) {
		t.Fatalf("expected ErrDuplicateTask, got %v", err)
	}
}

func TestSQLStore_GetNotFound(t *testing.T) {
	s := newSQLStore(t)
	_, err := s.Get(t.Context(), "nope")
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("want ErrTaskNotFound, got %v", err)
	}
}

// --- Transition ------------------------------------------------------------

func TestSQLStore_TransitionOKAndEventsAppended(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1", Prompt: "p"})

	next, ev, err := s.Transition(ctx, "t1", seed.StateVersion,
		StateQueued, EvtEnqueue, "user:alice", []byte(`{"reason":"go"}`), nil)
	if err != nil {
		t.Fatalf("transition: %v", err)
	}
	if next.StateVersion != 2 || next.State != StateQueued {
		t.Fatalf("state=%s version=%d", next.State, next.StateVersion)
	}
	if ev.ID == 0 {
		t.Fatalf("event ID not assigned by DB")
	}
	if string(ev.Payload) != `{"reason":"go"}` {
		t.Fatalf("payload: %s", ev.Payload)
	}

	events, err := s.ListEvents(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0].Event != EvtEnqueue {
		t.Fatalf("events: %+v", events)
	}
}

func TestSQLStore_TransitionVersionMismatch(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1", Prompt: "p"})
	_, _, err := s.Transition(ctx, "t1", seed.StateVersion+10,
		StateQueued, EvtEnqueue, "u", nil, nil)
	if !errors.Is(err, ErrStateVersionMismatch) {
		t.Fatalf("want ErrStateVersionMismatch, got %v", err)
	}
}

func TestSQLStore_TransitionMutatorPersistsPayload(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1", Prompt: "p"})

	v1, _, err := s.Transition(ctx, "t1", seed.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	v2, _, err := s.Transition(ctx, "t1", v1.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	v3, _, err := s.Transition(ctx, "t1", v2.StateVersion, StatePlanReady, EvtPlanOK, "w", nil, func(tt *Task) {
		tt.PlanJSON = []byte(`{"summary":"hi"}`)
		tt.PlanSessionID = "sess-1"
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(v3.PlanJSON) != `{"summary":"hi"}` || v3.PlanSessionID != "sess-1" {
		t.Fatalf("plan not persisted: %+v", v3)
	}

	// Cross-check by re-reading from the DB — we want the UPDATE to have
	// committed the JSON, not just mutated the in-memory clone.
	readback, _ := s.Get(ctx, "t1")
	if string(readback.PlanJSON) != `{"summary":"hi"}` {
		t.Fatalf("planJSON not persisted to DB: %s", readback.PlanJSON)
	}
	if readback.PlanSessionID != "sess-1" {
		t.Fatalf("session id not persisted: %s", readback.PlanSessionID)
	}
}

func TestSQLStore_TransitionTaskNotFound(t *testing.T) {
	s := newSQLStore(t)
	_, _, err := s.Transition(t.Context(), "ghost", 1, StateQueued, EvtEnqueue, "u", nil, nil)
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("want ErrTaskNotFound, got %v", err)
	}
}

// --- Heartbeat --------------------------------------------------------------

func TestSQLStore_Heartbeat(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	_, _ = s.Create(ctx, &Task{ID: "t1", Prompt: "p"})

	now := time.Unix(1_700_000_100, 0).UTC()
	if err := s.Heartbeat(ctx, "t1", now); err != nil {
		t.Fatalf("heartbeat: %v", err)
	}

	tk, _ := s.Get(ctx, "t1")
	if tk.HeartbeatAt == nil || !tk.HeartbeatAt.Equal(now) {
		t.Fatalf("heartbeat not persisted: %+v", tk.HeartbeatAt)
	}

	if err := s.Heartbeat(ctx, "missing", now); !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("missing task should be ErrTaskNotFound, got %v", err)
	}
}

// --- ListByState ------------------------------------------------------------

func TestSQLStore_ListByStateFiltersAndOrders(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()

	// Three tasks with distinct CreatedAt so the ORDER BY is meaningful.
	s.Now = func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }
	a, _ := s.Create(ctx, &Task{ID: "t-a", Prompt: "p"})
	s.Now = func() time.Time { return time.Unix(1_700_000_001, 0).UTC() }
	b, _ := s.Create(ctx, &Task{ID: "t-b", Prompt: "p"})
	s.Now = func() time.Time { return time.Unix(1_700_000_002, 0).UTC() }
	c, _ := s.Create(ctx, &Task{ID: "t-c", Prompt: "p"})

	_, _, _ = s.Transition(ctx, "t-a", a.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	bv, _, _ := s.Transition(ctx, "t-b", b.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	_, _, _ = s.Transition(ctx, "t-b", bv.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)
	_, _, _ = s.Transition(ctx, "t-c", c.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)

	queued, err := s.ListByState(ctx, []TaskState{StateQueued}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 2 {
		t.Fatalf("queued len = %d, want 2", len(queued))
	}
	// Ordered by CreatedAt ASC: t-a comes before t-c.
	if queued[0].ID != "t-a" || queued[1].ID != "t-c" {
		t.Fatalf("order wrong: %+v", []string{queued[0].ID, queued[1].ID})
	}

	// Multi-state.
	anyStates, _ := s.ListByState(ctx, []TaskState{StateQueued, StatePlanning}, 0)
	if len(anyStates) != 3 {
		t.Fatalf("multi-state len = %d", len(anyStates))
	}

	// Limit.
	limited, _ := s.ListByState(ctx, []TaskState{StateQueued, StatePlanning}, 1)
	if len(limited) != 1 {
		t.Fatalf("limit ignored: %d", len(limited))
	}
}

// --- ListEvents -------------------------------------------------------------

func TestSQLStore_ListEventsOrdering(t *testing.T) {
	s := newSQLStore(t)
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1", Prompt: "p"})

	v1, _, _ := s.Transition(ctx, "t1", seed.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	_, _, _ = s.Transition(ctx, "t1", v1.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)

	evts, err := s.ListEvents(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(evts) != 2 {
		t.Fatalf("events len = %d", len(evts))
	}
	if evts[0].Event != EvtEnqueue || evts[1].Event != EvtWorkerPick {
		t.Fatalf("order wrong: %+v", evts)
	}
	if evts[0].ID >= evts[1].ID {
		t.Fatalf("event IDs not monotonic: %d, %d", evts[0].ID, evts[1].ID)
	}
}

func TestSQLStore_ListEventsMissingTask(t *testing.T) {
	s := newSQLStore(t)
	_, err := s.ListEvents(t.Context(), "nope")
	if !errors.Is(err, ErrTaskNotFound) {
		t.Fatalf("want ErrTaskNotFound, got %v", err)
	}
}

// --- persistence across store instances ------------------------------------

// TestSQLStore_PersistAcrossReopen makes sure nothing is actually in memory:
// tear the store down, open a fresh SQLStore on the same file, and the task
// plus its event log must come back byte-identical.
func TestSQLStore_PersistAcrossReopen(t *testing.T) {
	dir := t.TempDir()
	dsn := "file:" + filepath.Join(dir, "tasks.db")

	open := func() *sql.DB {
		db, err := sql.Open("sqlite", dsn)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = db.Exec("PRAGMA journal_mode=WAL")
		_, _ = db.Exec("PRAGMA busy_timeout=5000")
		return db
	}

	// first process
	db1 := open()
	if err := EnsureSchema(t.Context(), db1, SchemaSQLite); err != nil {
		t.Fatal(err)
	}
	s1 := NewSQLStore(db1)
	seed, err := s1.Create(t.Context(), &Task{ID: "t1", Prompt: "p", Title: "persist"})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s1.Transition(t.Context(), "t1", seed.StateVersion,
		StateQueued, EvtEnqueue, "u", []byte(`{"note":"first"}`), nil); err != nil {
		t.Fatal(err)
	}
	if err := db1.Close(); err != nil {
		t.Fatal(err)
	}

	// second process: re-open, same DSN, no schema refresh
	db2 := open()
	defer db2.Close()
	s2 := NewSQLStore(db2)

	got, err := s2.Get(t.Context(), "t1")
	if err != nil {
		t.Fatalf("reopen get: %v", err)
	}
	if got.State != StateQueued || got.Title != "persist" || got.StateVersion != 2 {
		t.Fatalf("bad read after reopen: %+v", got)
	}
	evts, err := s2.ListEvents(t.Context(), "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(evts) != 1 || string(evts[0].Payload) != `{"note":"first"}` {
		t.Fatalf("events not persisted: %+v", evts)
	}
}

// --- concurrent CAS race ----------------------------------------------------

// TestSQLStore_ConcurrentTransitionsExactlyOneWins spawns N goroutines that
// all try to transition the same task with the same expected version. Under
// SQLite, writers serialize, but the CAS still must produce exactly one
// winner. We tolerate SQLITE_BUSY as an "effective loss" because a few
// tests deep under contention may stall past busy_timeout.
func TestSQLStore_ConcurrentTransitionsExactlyOneWins(t *testing.T) {
	s := newSQLStore(t)
	// Use real time so sqlite doesn't see "zero rows updated because all
	// UpdatedAt are identical" — UpdatedAt isn't in the CAS predicate, this
	// is just for deterministic audit logs. We keep Now real to mirror prod.
	s.Now = func() time.Time { return time.Now().UTC() }

	ctx := t.Context()
	seed, err := s.Create(ctx, &Task{ID: "race-1", Prompt: "p"})
	if err != nil {
		t.Fatal(err)
	}

	const N = 20
	var wg sync.WaitGroup
	var wins, losses, busy atomic.Int64
	for range N {
		wg.Go(func() {
			_, _, err := s.Transition(ctx, "race-1", seed.StateVersion,
				StateQueued, EvtEnqueue, "u", nil, nil)
			switch {
			case err == nil:
				wins.Add(1)
			case errors.Is(err, ErrStateVersionMismatch):
				losses.Add(1)
			case isBusyLocked(err):
				busy.Add(1)
			default:
				t.Errorf("unexpected err: %v", err)
			}
		})
	}
	wg.Wait()

	if got := wins.Load(); got != 1 {
		t.Fatalf("exactly one winner expected, got %d (losses=%d busy=%d)",
			got, losses.Load(), busy.Load())
	}
	if losses.Load()+busy.Load() != N-1 {
		t.Fatalf("losses+busy=%d, want %d", losses.Load()+busy.Load(), N-1)
	}
	t.Logf("wins=1 losses=%d busy=%d", losses.Load(), busy.Load())
}

func isBusyLocked(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "database is locked") ||
		strings.Contains(msg, "SQLITE_BUSY") ||
		strings.Contains(msg, "(5)") // legacy sqlite error code
}

// --- EnsureSchema is idempotent --------------------------------------------

// Re-running EnsureSchema on an already-initialized DB must be a no-op.
// This lets services call it at boot without special "first run" logic.
func TestSQLStore_EnsureSchemaIdempotent(t *testing.T) {
	db := newSQLiteDB(t)
	// First call happened in newSQLiteDB; doing it again should succeed.
	if err := EnsureSchema(context.Background(), db, SchemaSQLite); err != nil {
		t.Fatalf("repeat EnsureSchema: %v", err)
	}
}
