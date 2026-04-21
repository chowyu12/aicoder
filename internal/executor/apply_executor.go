package executor

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/runner"
	"github.com/chowyu12/aicoder/internal/task"
)

// CLIApplyExecutor implements task.ApplyExecutor. The invariants it enforces:
//
//   - The plan persisted on the Task is the ONLY plan the agent sees. If the
//     apply result disagrees with it (extra files changed), we flip the
//     outcome to ApplyOutOfScope so the worker fires EvtApplyOutScope.
//   - Changed-files ground truth comes from ChangedFilesProvider, not from
//     the agent's self-reported list. Never trust the agent to audit itself.
//   - Non-zero exit from the CLI is a runtime failure, NOT an out-of-scope
//     signal — the worker transitions to "apply_err" via EvtApplyErr.
type CLIApplyExecutor struct {
	cfg Config
}

// NewCLIApplyExecutor validates config and returns a ready executor.
// If ApplyChain is configured, ChangedFiles MUST also be configured; the
// executor fails loud here rather than silently passing unverified diffs.
func NewCLIApplyExecutor(cfg Config) (*CLIApplyExecutor, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.ApplyChain != nil && cfg.ChangedFiles == nil {
		return nil, fmt.Errorf("executor: ApplyChain set but ChangedFiles provider is nil")
	}
	return &CLIApplyExecutor{cfg: cfg}, nil
}

// ExecuteApply runs the apply phase. See CLIApplyExecutor doc for invariants.
func (e *CLIApplyExecutor) ExecuteApply(ctx context.Context, t *task.Task) (task.ApplyOutcome, error) {
	if len(t.PlanJSON) == 0 {
		return task.ApplyOutcome{}, ErrPlanMissing
	}
	var p plan.Plan
	if err := json.Unmarshal(t.PlanJSON, &p); err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: reload plan: %w", err)
	}

	cwd, err := e.cfg.resolveWorktree(ctx, t)
	if err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: %w", err)
	}
	prompt := e.cfg.Prompts.BuildApplyPrompt(t, t.PlanJSON)
	sink := &multiSink{primary: &runner.MemorySink{}, echo: e.cfg.Sink}
	budget := runner.NewBudget(e.cfg.ApplyBudget)

	runCfg := runner.Config{
		Bin:         e.cfg.Bin,
		Args:        e.cfg.ApplyArgs,
		Prompt:      prompt,
		Cwd:         cwd,
		Env:         e.cfg.Env,
		Deadline:    e.cfg.ApplyDeadline,
		GracePeriod: e.cfg.GracePeriod,
	}

	if _, err := e.cfg.runFunc()(ctx, runCfg, sink, budget); err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: run: %w", err)
	}

	finalText := sink.primary.FinalAssistantText()
	if finalText == "" {
		return task.ApplyOutcome{}, ErrNoAssistantOutput
	}

	resultJSON, err := plan.ExtractLastJSONBlock(finalText)
	if err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: extract: %w", err)
	}

	r, err := e.cfg.Schemas.ParseApplyResult(finalText)
	if err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: parse: %w", err)
	}

	// Agent self-reported status is respected when it says "out of scope"
	// or "failed" — those are voluntary admissions we trust. "ok" is still
	// subject to guard-chain verification below.
	switch r.Status {
	case plan.ApplyStatusOutOfScope:
		return task.ApplyOutcome{
			Status:     task.ApplyOutOfScope,
			ResultJSON: resultJSON,
			Reason:     fallback(r.Reason, "agent declared out_of_scope"),
		}, nil
	case plan.ApplyStatusFailed:
		// Map to an error so the worker fires EvtApplyErr (not EvtApplyOK).
		return task.ApplyOutcome{}, fmt.Errorf("apply executor: agent reported failed: %s", r.Reason)
	}

	// Gather the authoritative changed-file list and run the apply chain.
	if e.cfg.ApplyChain != nil {
		actual, err := e.cfg.ChangedFiles.ChangedFiles(ctx, cwd)
		if err != nil {
			return task.ApplyOutcome{}, fmt.Errorf("apply executor: changed files: %w", err)
		}
		rep := e.cfg.ApplyChain.Run(ctx, guard.Input{
			Plan:         &p,
			ApplyResult:  r,
			ChangedFiles: actual,
			WorktreePath: cwd,
		})
		if rep.Blocked() {
			// Special-case out-of-scope: even though it's a blocker, the
			// state machine has a dedicated event for it so the reviewer
			// sees "scope creep" rather than a generic failure.
			if guard.IsOutOfScope(rep) {
				return task.ApplyOutcome{
					Status:     task.ApplyOutOfScope,
					ResultJSON: resultJSON,
					Reason:     summarizeReport(rep),
				}, nil
			}
			return task.ApplyOutcome{}, &GuardError{Phase: "apply", Report: rep}
		}
	}

	return task.ApplyOutcome{
		Status:     task.ApplyOK,
		ResultJSON: resultJSON,
	}, nil
}

// summarizeReport returns a concise human string from a Report's error
// violations, suitable for Task.Reason. Warnings are intentionally excluded
// since they don't drive the transition.
func summarizeReport(r guard.Report) string {
	errs := r.Errors()
	if len(errs) == 0 {
		return "guard chain blocked (no errors recorded)"
	}
	if len(errs) == 1 {
		return errs[0].Error()
	}
	return fmt.Sprintf("%s (+%d more)", errs[0].Error(), len(errs)-1)
}

func fallback(primary, secondary string) string {
	if primary != "" {
		return primary
	}
	return secondary
}
