package executor

import (
	"context"
	"fmt"

	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/runner"
	"github.com/chowyu12/aicoder/internal/task"
)

// CLIPlanExecutor implements task.PlanExecutor by shelling out to a
// claude-code / cursor-agent compatible CLI. Construction validates the
// Config so misconfigurations fail at boot, not at the first task.
type CLIPlanExecutor struct {
	cfg Config
}

// NewCLIPlanExecutor builds an executor; returns an error if Config is
// incomplete. The returned value is safe for concurrent use — the runner
// has no shared mutable state.
func NewCLIPlanExecutor(cfg Config) (*CLIPlanExecutor, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return &CLIPlanExecutor{cfg: cfg}, nil
}

// ExecutePlan runs the plan phase and returns the canonical plan JSON
// (extracted by ExtractLastJSONBlock) plus the session id.
//
// Error semantics (in order of evaluation):
//   - context cancellation / deadline → task worker will retry on next tick
//   - CLI non-zero exit (no valid payload) → plain error with stderr tail
//   - no assistant text at all → ErrNoAssistantOutput
//   - schema / semantic violation → plan.ErrSchemaViolation / ErrSemanticInvalid
//   - guard block → *GuardError (errors.Is ErrGuardBlocked succeeds)
//
// On success we persist the *exact bytes* of the extracted JSON — not the
// serialization of our parsed struct. This matters because Plan.Summary and
// friends might round-trip with extra whitespace, breaking downstream
// deterministic signatures.
func (e *CLIPlanExecutor) ExecutePlan(ctx context.Context, t *task.Task) (task.PlanOutcome, error) {
	cwd, err := e.cfg.resolveWorktree(ctx, t)
	if err != nil {
		return task.PlanOutcome{}, fmt.Errorf("plan executor: %w", err)
	}
	prompt := e.cfg.Prompts.BuildPlanPrompt(t)

	sink := &multiSink{primary: &runner.MemorySink{}, echo: e.cfg.Sink}
	budget := runner.NewBudget(e.cfg.PlanBudget)

	runCfg := runner.Config{
		Bin:         e.cfg.Bin,
		Args:        e.cfg.PlanArgs,
		Prompt:      prompt,
		Cwd:         cwd,
		Env:         e.cfg.Env,
		Deadline:    e.cfg.PlanDeadline,
		GracePeriod: e.cfg.GracePeriod,
	}

	if _, err := e.cfg.runFunc()(ctx, runCfg, sink, budget); err != nil {
		return task.PlanOutcome{}, fmt.Errorf("plan executor: run: %w", err)
	}

	finalText := sink.primary.FinalAssistantText()
	if finalText == "" {
		return task.PlanOutcome{}, ErrNoAssistantOutput
	}

	planJSON, err := plan.ExtractLastJSONBlock(finalText)
	if err != nil {
		return task.PlanOutcome{}, fmt.Errorf("plan executor: extract: %w", err)
	}

	// ParsePlan both validates the schema and runs semantic checks (safe
	// paths, breaking-change details, etc). Guards run AFTER this so they
	// can assume structural sanity.
	p, err := e.cfg.Schemas.ParsePlan(finalText)
	if err != nil {
		return task.PlanOutcome{}, fmt.Errorf("plan executor: parse: %w", err)
	}

	if e.cfg.PlanChain != nil {
		rep := e.cfg.PlanChain.Run(ctx, guard.Input{
			Plan:         p,
			WorktreePath: cwd,
		})
		if rep.Blocked() {
			return task.PlanOutcome{}, &GuardError{Phase: "plan", Report: rep}
		}
	}

	return task.PlanOutcome{
		PlanJSON:  planJSON,
		SessionID: e.cfg.SessionGen(t.ID),
	}, nil
}

// multiSink forwards every event to both an internal MemorySink (so the
// executor can extract the final JSON) and an optional external Sink (so
// the UI/dashboard can stream events live). Both receive every event
// before the runner moves on, preserving ordering for the caller.
type multiSink struct {
	primary *runner.MemorySink
	echo    runner.Sink
}

func (m *multiSink) OnEvent(e runner.Event) {
	m.primary.OnEvent(e)
	if m.echo != nil {
		m.echo.OnEvent(e)
	}
}

func (m *multiSink) OnRaw(line []byte) {
	m.primary.OnRaw(line)
	if m.echo != nil {
		m.echo.OnRaw(line)
	}
}
