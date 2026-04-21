package demoexec

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/task"
)

func newFastConfig() Config {
	return Config{
		PlanDelayMin:  time.Millisecond,
		PlanDelayMax:  2 * time.Millisecond,
		ApplyDelayMin: time.Millisecond,
		ApplyDelayMax: 2 * time.Millisecond,
	}
}

func newCompiler(t *testing.T) *plan.SchemaCompiler {
	t.Helper()
	c, err := plan.NewSchemaCompiler()
	if err != nil {
		t.Fatalf("NewSchemaCompiler: %v", err)
	}
	return c
}

// TestPlanOutcome_PassesSchemaAndGuards is the critical smoke test:
// whatever demoexec emits MUST survive the real plan parser and the
// production guard chain — otherwise the server will reject the task
// in front of users.
func TestPlanOutcome_PassesSchemaAndGuards(t *testing.T) {
	pe := NewPlanExecutor(newFastConfig())
	tk := &task.Task{
		ID: "t-1", Repo: "devops-service", BaseRef: "master",
		Kind: "base_crud", Title: "add demo_record",
		Prompt: "please add a demo CRUD\nsecond line just for context",
	}

	out, err := pe.ExecutePlan(t.Context(), tk)
	if err != nil {
		t.Fatalf("plan: %v", err)
	}
	if len(out.PlanJSON) == 0 {
		t.Fatal("empty plan JSON")
	}

	parsed, err := newCompiler(t).ParsePlan(string(out.PlanJSON))
	if err != nil {
		t.Fatalf("ParsePlan rejected demo plan: %v", err)
	}

	chain := guard.NewChain(guard.NamingGuard{}, guard.DDLSafetyGuard{})
	report := chain.Run(t.Context(), guard.Input{Plan: parsed})
	if report.Blocked() {
		t.Fatalf("guard chain blocked demo plan: %+v", report.Violations)
	}
}

func TestPlanOutcome_FailEveryN(t *testing.T) {
	cfg := newFastConfig()
	cfg.FailEveryN = 3
	pe := NewPlanExecutor(cfg)

	tk := &task.Task{ID: "t", Title: "x", Prompt: "p"}

	for i := 1; i <= 6; i++ {
		_, err := pe.ExecutePlan(t.Context(), tk)
		if i%3 == 0 {
			if err == nil {
				t.Fatalf("call %d: want simulated failure, got nil", i)
			}
		} else {
			if err != nil {
				t.Fatalf("call %d: unexpected err %v", i, err)
			}
		}
	}
}

func TestApplyOutcome_ChangedFilesMatchPlan(t *testing.T) {
	pe := NewPlanExecutor(newFastConfig())
	tk := &task.Task{ID: "t-1", Title: "demo", Prompt: "p"}
	po, err := pe.ExecutePlan(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	tk.PlanJSON = po.PlanJSON

	ae := NewApplyExecutor(newFastConfig())
	ar, err := ae.ExecuteApply(t.Context(), tk)
	if err != nil {
		t.Fatalf("apply: %v", err)
	}
	if ar.Status != task.ApplyOK {
		t.Fatalf("status = %s", ar.Status)
	}

	c := newCompiler(t)
	parsed, _ := c.ParsePlan(string(po.PlanJSON))
	applyResult, err := c.ParseApplyResult(string(ar.ResultJSON))
	if err != nil {
		t.Fatalf("ParseApplyResult: %v", err)
	}
	rep := guard.NewChain(guard.ChangedFilesGuard{}).Run(t.Context(), guard.Input{
		Plan:         parsed,
		ApplyResult:  applyResult,
		ChangedFiles: applyResult.ChangedFiles,
	})
	if rep.Blocked() {
		t.Fatalf("ChangedFilesGuard blocked: %+v", rep.Violations)
	}
}

func TestApplyOutcome_FallbackWhenPlanMissing(t *testing.T) {
	ae := NewApplyExecutor(newFastConfig())
	tk := &task.Task{ID: "t", PlanJSON: nil}

	ar, err := ae.ExecuteApply(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if ar.Status != task.ApplyOK {
		t.Fatalf("status = %s", ar.Status)
	}
	if _, err := newCompiler(t).ParseApplyResult(string(ar.ResultJSON)); err != nil {
		t.Fatalf("fallback result invalid: %v", err)
	}
}

func TestSleepRespectsContext(t *testing.T) {
	// If the context fires, ExecutePlan must return promptly.
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()

	cfg := Config{
		PlanDelayMin:  500 * time.Millisecond,
		PlanDelayMax:  600 * time.Millisecond,
		ApplyDelayMin: time.Millisecond,
		ApplyDelayMax: 2 * time.Millisecond,
	}
	pe := NewPlanExecutor(cfg)

	start := time.Now()
	_, err := pe.ExecutePlan(ctx, &task.Task{ID: "t", Title: "x", Prompt: "p"})
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("did not honor ctx: slept for %v", elapsed)
	}
	if err == nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected deadline exceeded, got %v", err)
	}
}
