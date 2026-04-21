// Package task implements the orchestration layer that drives the two-phase
// plan/apply workflow. It owns the task state machine, persistence contract,
// and the worker loop that shells out to the AI CLI runner.
//
// Layering:
//
//	Service ──► StateMachine (pure) ──┐
//	   │                              │
//	   ▼                              ▼
//	Store (persist tasks + events, optimistic locking)
//	   ▲
//	   │
//	Worker ──► PlanExecutor / ApplyExecutor (runner-backed)
//
// The state machine is a pure function: (state, event) → (state, error).
// The Service is the only writer of Store; it serializes all transitions
// through the StateMachine plus an optimistic-lock CAS on state_version.
package task

import (
	"encoding/json"
	"errors"
	"time"
)

// TaskState enumerates every terminal and intermediate state a task can be in.
// States are stable strings so they survive DB migrations and can be filtered
// in BI tools. See docs/design.md (state machine section) for the full table.
type TaskState string

const (
	StateCreated     TaskState = "created"
	StateQueued      TaskState = "queued"
	StatePlanning    TaskState = "planning"
	StatePlanReady   TaskState = "plan_ready"
	StateRevising    TaskState = "revising"
	StateApproved    TaskState = "approved"
	StateApplying    TaskState = "applying"
	StateSelfTesting TaskState = "self_testing"
	StateMRCreating  TaskState = "mr_creating"
	StateDone        TaskState = "done"
	StateRejected    TaskState = "rejected"
	StateFailed      TaskState = "failed"
	StateCancelled   TaskState = "cancelled"
)

// IsTerminal reports whether no further transitions can leave this state.
// Terminal states are filtered by the worker loop.
func (s TaskState) IsTerminal() bool {
	switch s {
	case StateDone, StateRejected, StateFailed, StateCancelled:
		return true
	default:
		return false
	}
}

// Event names every external or internal signal that drives the state machine.
type Event string

const (
	EvtEnqueue       Event = "enqueue"
	EvtWorkerPick    Event = "worker_pick"
	EvtPlanOK        Event = "plan_ok"
	EvtPlanErr       Event = "plan_err"
	EvtApprove       Event = "approve"
	EvtReject        Event = "reject"
	EvtRevise        Event = "revise"
	EvtApplyOK       Event = "apply_ok"
	EvtApplyOutScope Event = "apply_out_of_scope"
	EvtApplyErr      Event = "apply_err"
	EvtTestPass      Event = "test_pass"
	EvtTestFail      Event = "test_fail"
	EvtMROK          Event = "mr_ok"
	EvtCancel        Event = "cancel"
)

// MaxRevisions is the hard cap on revise rounds. Past this point we force a
// human to take over — otherwise the agent can spin on reviewer feedback
// indefinitely and burn tokens.
const MaxRevisions = 5

// Task is the aggregate root persisted by Store. It intentionally keeps
// payload fields (plan, apply result) as raw JSON so the schema stays
// compatible with agents emitting extra fields we don't model yet.
type Task struct {
	ID           string
	Repo         string
	BaseRef      string
	Kind         string
	Title        string
	Prompt       string
	State        TaskState
	StateVersion int64
	Revision     int

	PlanJSON       json.RawMessage
	PlanSessionID  string
	ApplyResultJSON json.RawMessage
	FailReason     string

	Metadata map[string]string

	CreatedAt   time.Time
	UpdatedAt   time.Time
	HeartbeatAt *time.Time
}

// TaskEvent is one line in the append-only audit log for a task.
// Actor identifies the caller (e.g. "user:alice", "system:worker-01").
type TaskEvent struct {
	ID        int64
	TaskID    string
	From      TaskState
	To        TaskState
	Event     Event
	Actor     string
	At        time.Time
	Payload   json.RawMessage
}

// Store-level errors, returned to the Service and then to the API.
var (
	// ErrTaskNotFound means the lookup key didn't match any row. Callers
	// typically translate this to a 404.
	ErrTaskNotFound = errors.New("task: not found")
	// ErrStateVersionMismatch signals a concurrent write lost the CAS race.
	// The caller should re-read and decide whether to retry.
	ErrStateVersionMismatch = errors.New("task: state version mismatch")
	// ErrDuplicateTask is returned when inserting a task with an ID that
	// already exists. Used mostly in tests, but also covers idempotent
	// submission retries.
	ErrDuplicateTask = errors.New("task: duplicate id")
)

// Service-level errors for illegal external transitions (wrong state, etc).
var (
	// ErrIllegalTransition means the (state, event) pair has no transition
	// defined. This is a client bug (or a stale UI); we never auto-recover.
	ErrIllegalTransition = errors.New("task: illegal state transition")
	// ErrRevisionLimit is returned when revise has been requested too often.
	ErrRevisionLimit = errors.New("task: revision limit exceeded")
	// ErrTerminal means the task has already reached a terminal state.
	ErrTerminal = errors.New("task: already terminal")
)
