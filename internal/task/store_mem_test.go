package task

import (
	"errors"
	"sync"
	"testing"
	"time"
)

func newTestStore() *MemStore {
	s := NewMemStore()
	s.Now = func() time.Time { return time.Unix(1_700_000_000, 0).UTC() }
	return s
}

func TestMemStore_CreateAndGet(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()

	seed := &Task{ID: "t1", Repo: "r", BaseRef: "main", Title: "hello", Prompt: "p"}
	got, err := s.Create(ctx, seed)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StateCreated {
		t.Fatalf("state: %s", got.State)
	}
	if got.StateVersion != 1 {
		t.Fatalf("version: %d", got.StateVersion)
	}
	if got.CreatedAt.IsZero() {
		t.Fatalf("created at not set")
	}

	readback, err := s.Get(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if readback.Title != "hello" {
		t.Fatalf("title lost: %q", readback.Title)
	}
}

func TestMemStore_CreateDuplicate(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	_, _ = s.Create(ctx, &Task{ID: "t1"})
	_, err := s.Create(ctx, &Task{ID: "t1"})
	if !errors.Is(err, ErrDuplicateTask) {
		t.Fatalf("expected duplicate, got %v", err)
	}
}

func TestMemStore_TransitionOK(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1"})

	next, evt, err := s.Transition(ctx, "t1", seed.StateVersion, StateQueued, EvtEnqueue, "user:alice", []byte(`{"reason":"go"}`), nil)
	if err != nil {
		t.Fatal(err)
	}
	if next.State != StateQueued {
		t.Fatalf("state: %s", next.State)
	}
	if next.StateVersion != 2 {
		t.Fatalf("version should bump to 2, got %d", next.StateVersion)
	}
	if evt.From != StateCreated || evt.To != StateQueued {
		t.Fatalf("event: %+v", evt)
	}
	if string(evt.Payload) != `{"reason":"go"}` {
		t.Fatalf("payload: %s", evt.Payload)
	}
}

func TestMemStore_TransitionVersionMismatch(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1"})
	_, _, err := s.Transition(ctx, "t1", seed.StateVersion+1, StateQueued, EvtEnqueue, "u", nil, nil)
	if !errors.Is(err, ErrStateVersionMismatch) {
		t.Fatalf("expected mismatch, got %v", err)
	}
}

func TestMemStore_TransitionMutator(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1"})
	next, _, err := s.Transition(ctx, "t1", seed.StateVersion, StatePlanReady, EvtPlanOK, "system", nil, func(tt *Task) {
		tt.PlanJSON = []byte(`{"summary":"hi"}`)
		tt.PlanSessionID = "sess-1"
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(next.PlanJSON) != `{"summary":"hi"}` {
		t.Fatalf("plan not persisted")
	}
	if next.PlanSessionID != "sess-1" {
		t.Fatalf("session id not persisted")
	}
}

func TestMemStore_ListByState(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	// insert t1 queued, t2 planning, t3 done
	tk1, _ := s.Create(ctx, &Task{ID: "t1"})
	s.Now = func() time.Time { return time.Unix(1_700_000_001, 0).UTC() }
	tk2, _ := s.Create(ctx, &Task{ID: "t2"})
	s.Now = func() time.Time { return time.Unix(1_700_000_002, 0).UTC() }
	tk3, _ := s.Create(ctx, &Task{ID: "t3"})

	_, _, _ = s.Transition(ctx, "t1", tk1.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	t2v, _, _ := s.Transition(ctx, "t2", tk2.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	_, _, _ = s.Transition(ctx, "t2", t2v.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)
	t3v, _, _ := s.Transition(ctx, "t3", tk3.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	t3p, _, _ := s.Transition(ctx, "t3", t3v.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)
	t3pr, _, _ := s.Transition(ctx, "t3", t3p.StateVersion, StatePlanReady, EvtPlanOK, "w", nil, nil)
	t3a, _, _ := s.Transition(ctx, "t3", t3pr.StateVersion, StateApproved, EvtApprove, "r", nil, nil)
	t3ap, _, _ := s.Transition(ctx, "t3", t3a.StateVersion, StateApplying, EvtWorkerPick, "w", nil, nil)
	t3st, _, _ := s.Transition(ctx, "t3", t3ap.StateVersion, StateSelfTesting, EvtApplyOK, "w", nil, nil)
	t3mr, _, _ := s.Transition(ctx, "t3", t3st.StateVersion, StateMRCreating, EvtTestPass, "w", nil, nil)
	_, _, _ = s.Transition(ctx, "t3", t3mr.StateVersion, StateDone, EvtMROK, "w", nil, nil)

	queued, err := s.ListByState(ctx, []TaskState{StateQueued}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(queued) != 1 || queued[0].ID != "t1" {
		t.Fatalf("queued: %+v", queued)
	}
}

func TestMemStore_ListEvents(t *testing.T) {
	s := newTestStore()
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1"})
	next, _, _ := s.Transition(ctx, "t1", seed.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
	_, _, _ = s.Transition(ctx, "t1", next.StateVersion, StatePlanning, EvtWorkerPick, "w", nil, nil)

	events, err := s.ListEvents(ctx, "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 {
		t.Fatalf("events: %d", len(events))
	}
	if events[0].Event != EvtEnqueue || events[1].Event != EvtWorkerPick {
		t.Fatalf("order: %+v", events)
	}
}

func TestMemStore_ConcurrentTransitionsOneWins(t *testing.T) {
	s := NewMemStore()
	ctx := t.Context()
	seed, _ := s.Create(ctx, &Task{ID: "t1"})

	const N = 50
	var wg sync.WaitGroup
	var wins, losses int64
	var mu sync.Mutex
	for range N {
		wg.Go(func() {
			_, _, err := s.Transition(ctx, "t1", seed.StateVersion, StateQueued, EvtEnqueue, "u", nil, nil)
			mu.Lock()
			defer mu.Unlock()
			if err == nil {
				wins++
			} else if errors.Is(err, ErrStateVersionMismatch) {
				losses++
			} else {
				t.Errorf("unexpected err: %v", err)
			}
		})
	}
	wg.Wait()
	if wins != 1 {
		t.Fatalf("exactly one transition should win, got wins=%d", wins)
	}
	if losses != N-1 {
		t.Fatalf("losses=%d want %d", losses, N-1)
	}
}
