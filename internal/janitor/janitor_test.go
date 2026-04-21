package janitor

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

// testSetup wires an in-memory store, a service, and a janitor that all
// share the same fake clock. That way the test body can step time
// precisely without sleeping.
type testSetup struct {
	store   *task.MemStore
	svc     *task.Service
	sweeper *Sweeper
	now     *fakeClock
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}
func (c *fakeClock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

func newTestSetup(t *testing.T) *testSetup {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0).UTC()}

	store := task.NewMemStore()
	store.Now = clock.Now

	svc := task.NewService(store,
		task.WithNow(clock.Now),
	)

	silent := slog.New(slog.NewTextHandler(io.Discard, nil))
	sweeper := NewSweeper(svc, store,
		WithTimeout(30*time.Second),
		WithInterval(10*time.Second),
		WithNow(clock.Now),
		WithActor("test:janitor"),
		WithLogger(silent),
	)
	return &testSetup{store: store, svc: svc, sweeper: sweeper, now: clock}
}

// driveToState walks a freshly-submitted task up to the desired state
// using real Service calls. That keeps the test on public API and makes
// failures easy to diagnose because the state machine is exercised end to
// end. For "planning" / "applying" we leave HeartbeatAt unset so tests can
// drive it explicitly.
func driveToState(t *testing.T, ts *testSetup, id, prompt string, target task.TaskState) *task.Task {
	t.Helper()
	tk, err := ts.svc.Submit(t.Context(), task.SubmitInput{
		Repo: "r", BaseRef: "main", Kind: "base_crud",
		Title: id, Prompt: prompt, Actor: "user:alice",
	})
	if err != nil {
		t.Fatal(err)
	}
	// svc.Submit chose its own ID; override downstream via Service methods.
	// Submit puts the task in "queued".
	switch target {
	case task.StateQueued:
		return tk
	case task.StatePlanning:
		got, err := ts.svc.WorkerPick(t.Context(), tk.ID, "worker:test")
		if err != nil {
			t.Fatal(err)
		}
		return got
	case task.StateApplying:
		got, err := ts.svc.WorkerPick(t.Context(), tk.ID, "worker:test")
		if err != nil {
			t.Fatal(err)
		}
		got, err = ts.svc.PlanOK(t.Context(), got.ID, "worker:test", []byte(`{}`), "sess")
		if err != nil {
			t.Fatal(err)
		}
		got, err = ts.svc.Approve(t.Context(), got.ID, "user:bob", "")
		if err != nil {
			t.Fatal(err)
		}
		got, err = ts.svc.WorkerPick(t.Context(), got.ID, "worker:test")
		if err != nil {
			t.Fatal(err)
		}
		return got
	default:
		t.Fatalf("driveToState: unsupported target %s", target)
		return nil
	}
}

func TestSweep_PlanningHeartbeatExpired(t *testing.T) {
	ts := newTestSetup(t)
	ctx := t.Context()

	// Task parks in "planning" with no heartbeat yet; we age the clock
	// past the timeout so the grace period (based on UpdatedAt) expires.
	tk := driveToState(t, ts, "p1", "p", task.StatePlanning)

	ts.now.Advance(45 * time.Second) // timeout is 30s; 45s is past cutoff

	n, err := ts.sweeper.Sweep(ctx)
	if err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if n != 1 {
		t.Fatalf("sweep count = %d, want 1", n)
	}

	got, err := ts.store.Get(ctx, tk.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != task.StateFailed {
		t.Fatalf("state = %s, want failed", got.State)
	}
	if !strings.Contains(got.FailReason, "heartbeat timeout") {
		t.Fatalf("fail reason = %q, want to mention heartbeat timeout", got.FailReason)
	}
	if !strings.Contains(got.FailReason, "state=planning") {
		t.Fatalf("fail reason should record originating state: %q", got.FailReason)
	}
}

func TestSweep_ApplyingHeartbeatExpired(t *testing.T) {
	ts := newTestSetup(t)
	ctx := t.Context()

	tk := driveToState(t, ts, "a1", "p", task.StateApplying)
	ts.now.Advance(45 * time.Second)

	n, err := ts.sweeper.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("swept %d, want 1", n)
	}

	got, _ := ts.store.Get(ctx, tk.ID)
	if got.State != task.StateFailed {
		t.Fatalf("state = %s", got.State)
	}
	if !strings.Contains(got.FailReason, "state=applying") {
		t.Fatalf("fail reason = %q", got.FailReason)
	}
}

func TestSweep_FreshHeartbeatNotSwept(t *testing.T) {
	ts := newTestSetup(t)
	ctx := t.Context()

	tk := driveToState(t, ts, "p2", "p", task.StatePlanning)

	// Age the clock, but heartbeat just now.
	ts.now.Advance(25 * time.Second)
	if err := ts.store.Heartbeat(ctx, tk.ID, ts.now.Now()); err != nil {
		t.Fatal(err)
	}

	// Age a bit more — total 50s since creation but only 25s since HB.
	ts.now.Advance(25 * time.Second)

	n, err := ts.sweeper.Sweep(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("expected no sweeps, got %d", n)
	}

	got, _ := ts.store.Get(ctx, tk.ID)
	if got.State != task.StatePlanning {
		t.Fatalf("state changed: %s", got.State)
	}
}

func TestSweep_GracePeriodBeforeFirstHeartbeat(t *testing.T) {
	// A task that JUST entered planning should not be failed even if it
	// has no heartbeat yet — the grace period is `timeout` from
	// UpdatedAt.
	ts := newTestSetup(t)
	ctx := t.Context()

	tk := driveToState(t, ts, "p3", "p", task.StatePlanning)

	// Within the grace window.
	ts.now.Advance(10 * time.Second)
	n, _ := ts.sweeper.Sweep(ctx)
	if n != 0 {
		t.Fatalf("grace window should prevent sweep, got n=%d", n)
	}

	got, _ := ts.store.Get(ctx, tk.ID)
	if got.State != task.StatePlanning {
		t.Fatalf("state = %s", got.State)
	}
}

func TestSweep_IgnoresNonPlanningStates(t *testing.T) {
	ts := newTestSetup(t)
	ctx := t.Context()

	tk := driveToState(t, ts, "q1", "p", task.StateQueued)
	ts.now.Advance(10 * time.Minute) // whatever — queued is not in scope

	n, _ := ts.sweeper.Sweep(ctx)
	if n != 0 {
		t.Fatalf("janitor must not touch queued tasks, got n=%d", n)
	}

	got, _ := ts.store.Get(ctx, tk.ID)
	if got.State != task.StateQueued {
		t.Fatalf("state changed: %s", got.State)
	}
}

func TestSweep_ConcurrentWithWorkerFinish(t *testing.T) {
	// Janitor and a "fast worker" race. Whichever wins the CAS wins the
	// state transition; the other sees ErrIllegalTransition / mismatch
	// and we report zero swept. What MUST hold: the task ends in exactly
	// one deterministic state, not corrupted somewhere between the two.
	ts := newTestSetup(t)
	ctx := t.Context()

	tk := driveToState(t, ts, "r1", "p", task.StatePlanning)

	// Past the cutoff, both parties will try to move the task.
	ts.now.Advance(45 * time.Second)

	var wg sync.WaitGroup
	var sweptCount atomic.Int64
	var workerErr atomic.Pointer[error]

	wg.Go(func() {
		n, _ := ts.sweeper.Sweep(ctx)
		sweptCount.Store(int64(n))
	})
	wg.Go(func() {
		_, err := ts.svc.PlanOK(ctx, tk.ID, "worker:fast", []byte(`{}`), "sess")
		workerErr.Store(&err)
	})
	wg.Wait()

	got, _ := ts.store.Get(ctx, tk.ID)
	switch got.State {
	case task.StateFailed:
		// janitor won
		if sweptCount.Load() != 1 {
			t.Fatalf("janitor won but sweptCount=%d", sweptCount.Load())
		}
		if p := workerErr.Load(); p != nil && *p == nil {
			t.Fatalf("worker should have seen a conflict; got nil")
		}
	case task.StatePlanReady:
		// worker won
		if p := workerErr.Load(); p == nil || *p != nil {
			t.Fatalf("worker expected to succeed; err=%v", p)
		}
	default:
		t.Fatalf("unexpected end state: %s", got.State)
	}
}

func TestSweep_EmptyStore(t *testing.T) {
	ts := newTestSetup(t)
	n, err := ts.sweeper.Sweep(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("empty store should sweep 0, got %d", n)
	}
}

func TestRun_StopsOnContextCancel(t *testing.T) {
	ts := newTestSetup(t)
	// Use a tiny interval so Run wakes often.
	ts.sweeper.interval = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- ts.sweeper.Run(ctx) }()

	// Let Run perform at least one sweep.
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

func TestRun_LogsSweepsAndContinuesOnError(t *testing.T) {
	// If ListByState returns an error, Run should log and keep iterating.
	// We simulate it by wrapping MemStore in a store that fails N times.
	ts := newTestSetup(t)

	buggy := &flakyStore{Store: ts.store, failUntil: atomic.Int32{}}
	buggy.failUntil.Store(2)

	ts.sweeper = NewSweeper(ts.svc, buggy,
		WithTimeout(30*time.Second),
		WithInterval(5*time.Millisecond),
		WithNow(ts.now.Now),
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	)

	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	errCh := make(chan error, 1)
	go func() { errCh <- ts.sweeper.Run(ctx) }()

	time.Sleep(60 * time.Millisecond) // give it time to see multiple ticks
	cancel()
	<-errCh

	if buggy.calls.Load() < 2 {
		t.Fatalf("expected multiple attempts despite errors, got %d", buggy.calls.Load())
	}
}

// flakyStore lets us inject transient list errors.
type flakyStore struct {
	task.Store
	failUntil atomic.Int32
	calls     atomic.Int32
}

func (f *flakyStore) ListByState(ctx context.Context, states []task.TaskState, limit int) ([]*task.Task, error) {
	n := f.calls.Add(1)
	if n <= f.failUntil.Load() {
		return nil, errors.New("simulated list failure")
	}
	return f.Store.ListByState(ctx, states, limit)
}
