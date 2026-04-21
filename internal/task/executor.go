package task

import "context"

// PlanOutcome is what a plan phase produces when it succeeds.
// Reaching this struct implies the executor has already validated the plan
// against the schema — worker trusts these bytes.
type PlanOutcome struct {
	PlanJSON  []byte
	SessionID string
}

// ApplyStatusCode is the abbreviated outcome class for the apply phase.
// Kept as its own tiny enum to avoid importing the plan package here (and
// to keep the worker pure of contract-schema concerns).
type ApplyStatusCode string

const (
	ApplyOK         ApplyStatusCode = "ok"
	ApplyOutOfScope ApplyStatusCode = "out_of_scope"
)

// ApplyOutcome is returned by the apply phase on a logical (non-crash) exit.
// For crashes/timeouts the executor returns a plain error instead.
type ApplyOutcome struct {
	Status     ApplyStatusCode
	ResultJSON []byte
	Reason     string // required when Status == ApplyOutOfScope
}

// PlanExecutor runs the plan phase for a task and returns the validated plan
// plus a session id for later resume. A returned error means the phase
// cannot be retried in place — the worker will transition the task to
// "failed" with the error message.
type PlanExecutor interface {
	ExecutePlan(ctx context.Context, t *Task) (PlanOutcome, error)
}

// ApplyExecutor runs the apply phase. See ApplyOutcome.Status for the
// two success flavours; errors are reserved for crashes / timeouts.
type ApplyExecutor interface {
	ExecuteApply(ctx context.Context, t *Task) (ApplyOutcome, error)
}

// PlanExecutorFunc / ApplyExecutorFunc adapt plain functions to the
// interfaces. Handy in tests and small demos.
type PlanExecutorFunc func(ctx context.Context, t *Task) (PlanOutcome, error)

func (f PlanExecutorFunc) ExecutePlan(ctx context.Context, t *Task) (PlanOutcome, error) {
	return f(ctx, t)
}

type ApplyExecutorFunc func(ctx context.Context, t *Task) (ApplyOutcome, error)

func (f ApplyExecutorFunc) ExecuteApply(ctx context.Context, t *Task) (ApplyOutcome, error) {
	return f(ctx, t)
}
