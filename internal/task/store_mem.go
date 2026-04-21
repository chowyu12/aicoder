package task

import (
	"context"
	"slices"
	"sync"
	"time"
)

// MemStore is an in-memory Store implementation. It exists for:
//   - unit / integration tests (so no DB is required to run them);
//   - local "zero-dep" demos;
//   - serving as a reference against which a SQL implementation can be
//     cross-checked.
//
// Concurrency model: one mutex guards all state. That is intentional —
// the invariants we need (CAS on StateVersion, append to event log, secondary
// index by state) all compose naturally under a single critical section,
// and the orchestrator's traffic shape (tens to hundreds of tasks/sec) fits
// comfortably inside one lock. If this ever becomes a bottleneck, replace
// MemStore with a SQL store rather than optimizing this file.
type MemStore struct {
	mu       sync.Mutex
	tasks    map[string]*Task
	events   map[string][]*TaskEvent
	nextEvID int64
	// Now is swappable for deterministic tests.
	Now func() time.Time
}

// NewMemStore returns a ready-to-use in-memory store.
func NewMemStore() *MemStore {
	return &MemStore{
		tasks:  make(map[string]*Task),
		events: make(map[string][]*TaskEvent),
		Now:    time.Now,
	}
}

func (s *MemStore) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// cloneTask returns a deep-enough copy that callers can mutate freely
// without affecting the stored record. json.RawMessage and the Metadata map
// are copied; everything else is a value type.
func cloneTask(t *Task) *Task {
	cp := *t
	if t.PlanJSON != nil {
		cp.PlanJSON = append([]byte(nil), t.PlanJSON...)
	}
	if t.ApplyResultJSON != nil {
		cp.ApplyResultJSON = append([]byte(nil), t.ApplyResultJSON...)
	}
	if t.Metadata != nil {
		cp.Metadata = make(map[string]string, len(t.Metadata))
		for k, v := range t.Metadata {
			cp.Metadata[k] = v
		}
	}
	if t.HeartbeatAt != nil {
		hb := *t.HeartbeatAt
		cp.HeartbeatAt = &hb
	}
	return &cp
}

func (s *MemStore) Create(_ context.Context, t *Task) (*Task, error) {
	if t.ID == "" {
		return nil, ErrTaskNotFound
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.tasks[t.ID]; exists {
		return nil, ErrDuplicateTask
	}
	now := s.now()
	stored := cloneTask(t)
	stored.State = StateCreated
	stored.StateVersion = 1
	stored.CreatedAt = now
	stored.UpdatedAt = now
	s.tasks[stored.ID] = stored
	return cloneTask(stored), nil
}

func (s *MemStore) Get(_ context.Context, id string) (*Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return nil, ErrTaskNotFound
	}
	return cloneTask(t), nil
}

func (s *MemStore) Transition(_ context.Context, id string, expectVersion int64, to TaskState,
	evt Event, actor string, payload []byte, mutate func(*Task)) (*Task, *TaskEvent, error) {

	s.mu.Lock()
	defer s.mu.Unlock()

	cur, ok := s.tasks[id]
	if !ok {
		return nil, nil, ErrTaskNotFound
	}
	if cur.StateVersion != expectVersion {
		return nil, nil, ErrStateVersionMismatch
	}

	next := cloneTask(cur)
	if mutate != nil {
		mutate(next)
	}
	from := cur.State
	next.State = to
	next.StateVersion = cur.StateVersion + 1
	next.UpdatedAt = s.now()

	// Payload may be aliased by the caller; copy to isolate.
	var payloadCopy []byte
	if len(payload) > 0 {
		payloadCopy = append([]byte(nil), payload...)
	}

	s.nextEvID++
	event := &TaskEvent{
		ID:      s.nextEvID,
		TaskID:  id,
		From:    from,
		To:      to,
		Event:   evt,
		Actor:   actor,
		At:      s.now(),
		Payload: payloadCopy,
	}

	s.tasks[id] = next
	s.events[id] = append(s.events[id], event)
	return cloneTask(next), cloneEvent(event), nil
}

func (s *MemStore) Heartbeat(_ context.Context, id string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	t, ok := s.tasks[id]
	if !ok {
		return ErrTaskNotFound
	}
	hb := now
	t.HeartbeatAt = &hb
	return nil
}

func (s *MemStore) ListByState(_ context.Context, states []TaskState, limit int) ([]*Task, error) {
	if len(states) == 0 {
		return nil, nil
	}
	want := make(map[TaskState]struct{}, len(states))
	for _, st := range states {
		want[st] = struct{}{}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	var out []*Task
	for _, t := range s.tasks {
		if _, ok := want[t.State]; ok {
			out = append(out, cloneTask(t))
		}
	}
	slices.SortFunc(out, func(a, b *Task) int {
		switch {
		case a.CreatedAt.Before(b.CreatedAt):
			return -1
		case a.CreatedAt.After(b.CreatedAt):
			return 1
		default:
			return 0
		}
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (s *MemStore) ListEvents(_ context.Context, taskID string) ([]*TaskEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	src, ok := s.events[taskID]
	if !ok {
		if _, taskExists := s.tasks[taskID]; !taskExists {
			return nil, ErrTaskNotFound
		}
		return nil, nil
	}
	out := make([]*TaskEvent, 0, len(src))
	for _, e := range src {
		out = append(out, cloneEvent(e))
	}
	return out, nil
}

func cloneEvent(e *TaskEvent) *TaskEvent {
	cp := *e
	if e.Payload != nil {
		cp.Payload = append([]byte(nil), e.Payload...)
	}
	return &cp
}
