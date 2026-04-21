// Package guard is the contract-enforcement layer that runs BETWEEN the AI
// producing an artifact (plan / apply) and the orchestrator persisting it.
//
// Design goals:
//   - Each Guard does ONE check and returns structured Violations.
//   - Violations carry machine-stable Codes so the UI and metrics can filter.
//   - Chain aggregates Guards and preserves order; one Guard's Skip does not
//     affect the next.
//   - Severity separates "warn" (pass with notes) from "error" (blocks the
//     transition). The caller decides what to do with warnings.
//
// These guards are the teeth behind claims like "AI can't drop our tables"
// or "AI can't rename a public RPC"; without them, the plan/apply contract
// is just a hope.
package guard

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/chowyu12/aicoder/internal/plan"
)

// Severity partitions violations into blocking vs informational.
// Only Error-severity violations make Report.Blocked true; Warnings are
// surfaced on the UI but never stop the workflow.
type Severity string

const (
	// SeverityWarn informs the reviewer; does not block the transition.
	SeverityWarn Severity = "warn"
	// SeverityError blocks the transition (plan → plan_ready / apply → self_test).
	SeverityError Severity = "error"
)

// Violation is one finding from a single Guard.
//
// Code is the machine-stable identifier (e.g. "DDL_DROP_TABLE") — keep it
// UPPER_SNAKE to make downstream filters happy. Message is a short,
// human-readable explanation; Detail is free-form extra context.
type Violation struct {
	Code     string         `json:"code"`
	Severity Severity       `json:"severity"`
	Message  string         `json:"message"`
	Detail   map[string]any `json:"detail,omitempty"`
}

// Error implements the error interface so callers can pass a single
// Violation into an errors.Is chain when needed.
func (v Violation) Error() string {
	return fmt.Sprintf("[%s %s] %s", v.Severity, v.Code, v.Message)
}

// Report is the aggregated outcome of running a Chain.
// Blocked is true iff any Violation has SeverityError.
type Report struct {
	Violations []Violation `json:"violations"`
}

// Blocked reports whether any violation would stop the transition.
// Callers should short-circuit on a Blocked report and transition the task
// to plan_err / apply_err with the report as payload.
func (r Report) Blocked() bool {
	for _, v := range r.Violations {
		if v.Severity == SeverityError {
			return true
		}
	}
	return false
}

// Errors returns only the blocking violations; useful when emitting one
// error value to the caller.
func (r Report) Errors() []Violation {
	var out []Violation
	for _, v := range r.Violations {
		if v.Severity == SeverityError {
			out = append(out, v)
		}
	}
	return out
}

// MarshalJSON gives a consistent shape even when empty.
func (r Report) MarshalJSON() ([]byte, error) {
	violations := r.Violations
	if violations == nil {
		violations = []Violation{}
	}
	return json.Marshal(struct {
		Blocked    bool        `json:"blocked"`
		Violations []Violation `json:"violations"`
	}{
		Blocked:    r.Blocked(),
		Violations: violations,
	})
}

// Input is the evidence bundle fed to every Guard. Nil fields are legal:
// a plan-phase guard only reads Plan; an apply-phase guard typically reads
// Plan plus ApplyResult plus ChangedFiles.
//
// Keeping one struct (rather than two phase-specific types) means Guards can
// easily be composed into the same Chain, and a future guard that needs both
// phase's context (e.g. Plan.files_to_change + actual diff) comes for free.
type Input struct {
	// Plan is the parsed+validated plan, if available.
	Plan *plan.Plan
	// ApplyResult is the parsed apply phase output, if available.
	ApplyResult *plan.ApplyResult
	// ChangedFiles is the authoritative "what actually changed" list,
	// sourced from `git diff --name-only` in the worktree. Callers should
	// prefer this over ApplyResult.ChangedFiles which is agent-reported.
	ChangedFiles []string
	// WorktreePath is optional; guards that run external tools (buf breaking,
	// go vet) use it as the cwd.
	WorktreePath string
}

// Guard is the minimal contract. Implementations must be stateless (or at
// least goroutine-safe) and must NOT mutate Input.
type Guard interface {
	// Name is used for logging and metrics. Keep it short and stable.
	Name() string
	// Check returns violations discovered by this guard. An empty slice
	// means "pass". A guard that cannot run (e.g. missing evidence) should
	// return an empty slice plus a Warn violation with code "GUARD_SKIPPED",
	// not an error — keeping the Chain non-fatal-by-default simplifies
	// operations.
	Check(ctx context.Context, in Input) []Violation
}

// GuardFunc adapts a plain function to Guard. name is captured eagerly.
type GuardFunc struct {
	N string
	F func(ctx context.Context, in Input) []Violation
}

func (g GuardFunc) Name() string                                            { return g.N }
func (g GuardFunc) Check(ctx context.Context, in Input) []Violation         { return g.F(ctx, in) }
