// Package executor glues the three layers together: it drives the runner to
// execute a CLI, parses the structured output with the plan contract, and
// runs the guard chain against the result before handing an Outcome back to
// the task worker.
//
// The executor is the ONLY place where the following truths intersect:
//   - "How do I call the real CLI?" (runner + Config)
//   - "What is a valid plan?" (plan.SchemaCompiler + guard.Chain)
//   - "Where did the files actually change?" (ChangedFilesProvider)
//
// Keeping this intersection tiny makes the worker unit-testable with fakes,
// and lets alternate executors (e.g. an HTTP one for a remote agent) drop
// in without touching orchestration code.
package executor

import (
	"context"
	"errors"
	"time"

	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/runner"
	"github.com/chowyu12/aicoder/internal/task"
)

// Errors surfaced by executors. Callers should errors.Is on these.
var (
	// ErrNoAssistantOutput means the CLI exited cleanly but never produced
	// any assistant text. Usually indicates a misconfigured prompt path.
	ErrNoAssistantOutput = errors.New("executor: no assistant output")
	// ErrGuardBlocked means the agent produced a well-formed payload but
	// the guard chain flagged it. The Report is available via GuardError.
	ErrGuardBlocked = errors.New("executor: guard chain blocked")
	// ErrPlanMissing means the apply phase couldn't load a plan from the
	// task — almost always a bug in the caller (worker invariants).
	ErrPlanMissing = errors.New("executor: task has no plan")
)

// GuardError carries the blocking Report out of the executor so the caller
// can persist it as task FailReason or structured metadata.
type GuardError struct {
	Phase  string       // "plan" or "apply"
	Report guard.Report
}

func (e *GuardError) Error() string {
	return "executor: guard chain blocked in " + e.Phase + " phase"
}

// Unwrap lets errors.Is(err, ErrGuardBlocked) succeed.
func (e *GuardError) Unwrap() error { return ErrGuardBlocked }

// PromptBuilder turns a Task (and in the apply case the approved plan) into
// the raw text fed to the CLI on stdin.
//
// The builder is deliberately extracted from the executor because prompts are
// where we'll iterate the most: swapping Chinese/English, enforcing extra
// rules, A/B testing templates — none of that should touch the runner glue.
type PromptBuilder interface {
	BuildPlanPrompt(t *task.Task) string
	BuildApplyPrompt(t *task.Task, planJSON []byte) string
}

// WorktreeProvider resolves the per-task checkout directory. When set on
// Config, it overrides the static Config.Worktree — the executor calls
// PathFor(ctx, t) just before invoking the CLI, so one process can drive
// many tasks in parallel, each with its own worktree.
//
// Keeping the Provider interface-shaped (rather than a plain func) mirrors
// internal/worktree.Manager so the same type can be reused end-to-end
// across Executor + Pipeline.
type WorktreeProvider interface {
	PathFor(ctx context.Context, t *task.Task) (string, error)
}

// WorktreeFunc adapts a plain function to WorktreeProvider. Convenient
// for tests that want to return a fixed path without pulling in a Manager.
type WorktreeFunc func(ctx context.Context, t *task.Task) (string, error)

// PathFor makes WorktreeFunc satisfy WorktreeProvider.
func (f WorktreeFunc) PathFor(ctx context.Context, t *task.Task) (string, error) {
	return f(ctx, t)
}

// ChangedFilesProvider answers "what did apply actually touch in the
// worktree?" Production wires this to `git -C <cwd> diff --name-only`;
// tests use StaticChangedFiles for determinism.
//
// Returning an error aborts the apply phase — we'd rather fail closed than
// let an unverifiable diff through the guard chain.
type ChangedFilesProvider interface {
	ChangedFiles(ctx context.Context, worktree string) ([]string, error)
}

// StaticChangedFiles is a trivial provider that always returns the same list.
// Useful for tests and for the demo.
type StaticChangedFiles []string

func (s StaticChangedFiles) ChangedFiles(_ context.Context, _ string) ([]string, error) {
	out := make([]string, len(s))
	copy(out, s)
	return out, nil
}

// ChangedFilesFunc adapts a plain function.
type ChangedFilesFunc func(ctx context.Context, worktree string) ([]string, error)

func (f ChangedFilesFunc) ChangedFiles(ctx context.Context, worktree string) ([]string, error) {
	return f(ctx, worktree)
}

// SessionIDGen produces a plan-phase session id. Real impls return UUIDv4;
// tests use a deterministic counter. The task worker stores this id so the
// apply phase can resume the same CLI session if the executor supports it.
type SessionIDGen func(taskID string) string

// Config is the shared knobs between plan and apply executors. It's a single
// struct because 95% of the fields are identical and copy-paste is worse
// than a nested BudgetLimits.
type Config struct {
	// Bin is the CLI binary path (e.g. /usr/local/bin/claude-code).
	Bin string
	// PlanArgs / ApplyArgs are passed to the CLI verbatim; use these to inject
	// profile / model / stream-json flags that differ by phase.
	PlanArgs  []string
	ApplyArgs []string
	// Worktree is a FALLBACK cwd for the child process — used only when
	// Worktrees is nil. In production, set Worktrees to a per-task
	// Manager; this field is kept for simple single-task configurations.
	Worktree string
	// Worktrees, when non-nil, supplies a per-task worktree for each
	// invocation. Wins over Worktree.
	Worktrees WorktreeProvider
	// Env is the full environment for the child. Nil inherits os.Environ.
	Env []string
	// PlanDeadline / ApplyDeadline cap wall-clock runtime; 0 means "no cap"
	// (strongly discouraged in production).
	PlanDeadline  time.Duration
	ApplyDeadline time.Duration
	// GracePeriod is SIGTERM → SIGKILL delay. Defaults to 5s.
	GracePeriod time.Duration

	// PlanBudget / ApplyBudget cap token usage per phase. Zero-value limits
	// mean unlimited; use this sparingly.
	PlanBudget  runner.BudgetLimits
	ApplyBudget runner.BudgetLimits

	// Prompts builds the plan/apply prompt text. Required.
	Prompts PromptBuilder
	// Schemas is the shared compiled-schema cache. Required.
	// Callers typically construct one at boot and share across executors.
	Schemas *plan.SchemaCompiler
	// PlanChain runs after the plan parses successfully. Nil disables it
	// (tests only — production must configure a chain).
	PlanChain *guard.Chain
	// ApplyChain runs after the apply parses successfully and the changed
	// files are enumerated. Nil disables.
	ApplyChain *guard.Chain
	// ChangedFiles resolves the authoritative file list for the apply
	// guard. Required when ApplyChain is non-nil.
	ChangedFiles ChangedFilesProvider
	// SessionGen yields the session id recorded on PlanOutcome. Required.
	SessionGen SessionIDGen

	// Sink is optional; when set, every stream event is forwarded to it so
	// the UI can render live progress. The executor always records events
	// internally for JSON extraction; Sink is purely a side-channel.
	Sink runner.Sink

	// Run is the CLI invocation hook. Defaults to runner.Run in production;
	// tests inject a fake to bypass the child process entirely. The hook
	// contract matches runner.Run exactly — do NOT use it to alter event
	// ordering or context semantics.
	Run RunFunc
}

// RunFunc is the abstract shape of runner.Run, extracted so executors can
// be unit-tested without spinning up a child process.
type RunFunc func(ctx context.Context, cfg runner.Config, sink runner.Sink, budget *runner.Budget) (runner.Result, error)

func (c Config) validate() error {
	switch {
	case c.Bin == "":
		return errors.New("executor: Config.Bin is empty")
	case c.Prompts == nil:
		return errors.New("executor: Config.Prompts is nil")
	case c.Schemas == nil:
		return errors.New("executor: Config.Schemas is nil")
	case c.SessionGen == nil:
		return errors.New("executor: Config.SessionGen is nil")
	}
	return nil
}

// runFunc returns the configured Run hook, falling back to runner.Run.
func (c Config) runFunc() RunFunc {
	if c.Run != nil {
		return c.Run
	}
	return runner.Run
}

// resolveWorktree returns the cwd for this task's CLI invocation: prefer
// the per-task Provider if configured, otherwise fall back to the static
// Config.Worktree. Returning "" is legal (same as before this hook
// existed) — the child inherits the Go process' cwd. Production callers
// should always configure one of the two to keep Plan/Apply hermetic.
func (c Config) resolveWorktree(ctx context.Context, t *task.Task) (string, error) {
	if c.Worktrees != nil {
		p, err := c.Worktrees.PathFor(ctx, t)
		if err != nil {
			return "", err
		}
		if p == "" {
			return "", errors.New("executor: worktree provider returned empty path")
		}
		return p, nil
	}
	return c.Worktree, nil
}
