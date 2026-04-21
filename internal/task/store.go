package task

import (
	"context"
	"time"
)

// Store is the persistence contract for tasks + their event log.
//
// Every mutating method MUST be atomic and MUST enforce optimistic locking
// on the task's StateVersion when the caller provides one. The in-memory
// implementation in store_mem.go satisfies this via a single big mutex;
// a SQL implementation would use a CAS UPDATE with WHERE state_version = ?.
type Store interface {
	// Create inserts a new task. It returns ErrDuplicateTask if the ID
	// already exists. The returned Task has StateVersion == 1 and
	// CreatedAt/UpdatedAt filled.
	Create(ctx context.Context, t *Task) (*Task, error)

	// Get returns the task or ErrTaskNotFound. Callers must treat the
	// result as a snapshot; another writer may have advanced the state.
	Get(ctx context.Context, id string) (*Task, error)

	// Transition atomically:
	//   1) verifies current task's StateVersion matches expectVersion;
	//   2) applies mutator on a copy (mutator MAY update any field except
	//      ID, CreatedAt, StateVersion);
	//   3) sets To and bumps StateVersion / UpdatedAt;
	//   4) appends the event to the event log.
	//
	// Returns the new Task and the persisted TaskEvent, or
	// ErrStateVersionMismatch / ErrTaskNotFound on failure.
	Transition(ctx context.Context, id string, expectVersion int64, to TaskState,
		evt Event, actor string, payload []byte,
		mutate func(*Task)) (*Task, *TaskEvent, error)

	// Heartbeat updates HeartbeatAt. Used by the worker to prove liveness
	// on long-running planning/applying states.
	Heartbeat(ctx context.Context, id string, now time.Time) error

	// ListByState returns tasks currently in any of the supplied states,
	// ordered by CreatedAt ascending. Callers use this to find queued /
	// approved work. A zero limit means "no limit" (tests).
	ListByState(ctx context.Context, states []TaskState, limit int) ([]*Task, error)

	// ListEvents returns the full event log for a task, oldest first.
	ListEvents(ctx context.Context, taskID string) ([]*TaskEvent, error)
}
