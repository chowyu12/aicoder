package executor

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/runner"
	"github.com/chowyu12/aicoder/internal/task"
)

// fakeRun is a RunFunc that emits a canned assistant event carrying the
// supplied JSON payload as text, followed by a result event. It mirrors the
// shape of claude-code stream-json output without requiring a real binary.
//
// Returning an error short-circuits the whole run so we can also test the
// "CLI crashed" path.
type fakeRun struct {
	assistantJSON string // JSON string emitted inside the assistant text
	preExit       error  // if non-nil, returned instead of success
}

func (f fakeRun) do(_ context.Context, cfg runner.Config, sink runner.Sink, budget *runner.Budget) (runner.Result, error) {
	if f.preExit != nil {
		return runner.Result{}, f.preExit
	}

	// Emit a couple of realistic stream events. We embed the payload in an
	// assistant event by building the raw JSON ourselves (easier than
	// escaping inside a string literal).
	type content struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}
	type msg struct {
		Content []content `json:"content"`
	}
	type assistantEvt struct {
		Type    string         `json:"type"`
		Message msg            `json:"message"`
		Usage   *runner.Usage  `json:"usage,omitempty"`
	}
	evt := assistantEvt{
		Type: "assistant",
		Message: msg{Content: []content{{Type: "text", Text: f.assistantJSON}}},
		Usage: &runner.Usage{InputTokens: 10, OutputTokens: 5},
	}
	raw, _ := json.Marshal(evt)

	sink.OnEvent(runner.Event{
		Type:  runner.EventAssistant,
		Usage: evt.Usage,
		Raw:   raw,
		At:    time.Now(),
	})
	// A result event closes out the run and lets the budget accumulate.
	resultRaw := []byte(`{"type":"result","subtype":"success","result":"done","usage":{"input_tokens":100,"output_tokens":20}}`)
	sink.OnEvent(runner.Event{
		Type:   runner.EventResult,
		Result: "done",
		Usage:  &runner.Usage{InputTokens: 100, OutputTokens: 20},
		Raw:    resultRaw,
	})

	// Feed the budget so the snapshot has something non-zero. Ignored if
	// budget is unlimited (all BudgetLimits zero).
	_ = budget.Add(&runner.Usage{InputTokens: 100, OutputTokens: 20})

	return runner.Result{ExitCode: 0, DurationMs: 1}, nil
}

// loadFixture reads one of the plan/testdata files relative to the module
// root so we don't drift between schema versions.
func loadFixture(t *testing.T, name string) string {
	t.Helper()
	p := filepath.Join("..", "plan", "testdata", name)
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	return string(b)
}

func newSchemas(t *testing.T) *plan.SchemaCompiler {
	t.Helper()
	sc, err := plan.NewSchemaCompiler()
	if err != nil {
		t.Fatalf("compile schemas: %v", err)
	}
	return sc
}

// --- Plan executor ----------------------------------------------------------

func TestCLIPlanExecutor_HappyPath(t *testing.T) {
	payload := loadFixture(t, "plan_valid_base_crud.json")

	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return "sess-" + id },
		PlanChain:  guard.NewChain(guard.NamingGuard{}, guard.DDLSafetyGuard{}),
		Run:        fakeRun{assistantJSON: payload}.do,
	}
	ex, err := NewCLIPlanExecutor(cfg)
	if err != nil {
		t.Fatal(err)
	}

	tk := &task.Task{ID: "t-1", Prompt: "please plan", Repo: "r", BaseRef: "main"}
	out, err := ex.ExecutePlan(t.Context(), tk)
	if err != nil {
		t.Fatalf("ExecutePlan: %v", err)
	}
	if out.SessionID != "sess-t-1" {
		t.Fatalf("session id = %q", out.SessionID)
	}
	// PlanJSON is the EXTRACTED original bytes, not a re-serialization.
	if !strings.Contains(string(out.PlanJSON), `"task_kind": "base_crud"`) {
		t.Fatalf("plan json missing marker: %s", out.PlanJSON)
	}
}

func TestCLIPlanExecutor_NoAssistantOutput(t *testing.T) {
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run: func(_ context.Context, _ runner.Config, _ runner.Sink, _ *runner.Budget) (runner.Result, error) {
			// No events emitted at all.
			return runner.Result{}, nil
		},
	}
	ex, _ := NewCLIPlanExecutor(cfg)
	_, err := ex.ExecutePlan(t.Context(), &task.Task{ID: "x"})
	if !errors.Is(err, ErrNoAssistantOutput) {
		t.Fatalf("want ErrNoAssistantOutput, got %v", err)
	}
}

func TestCLIPlanExecutor_SchemaViolation(t *testing.T) {
	payload := loadFixture(t, "plan_invalid_missing_summary.json")
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run:        fakeRun{assistantJSON: payload}.do,
	}
	ex, _ := NewCLIPlanExecutor(cfg)
	_, err := ex.ExecutePlan(t.Context(), &task.Task{ID: "x"})
	if !errors.Is(err, plan.ErrSchemaViolation) {
		t.Fatalf("want ErrSchemaViolation, got %v", err)
	}
}

func TestCLIPlanExecutor_GuardBlocks_DDL(t *testing.T) {
	// Start from the valid plan and mutate its DDL to a DROP TABLE — keeps
	// everything else schema-compliant so we isolate the guard error.
	raw := loadFixture(t, "plan_valid_base_crud.json")
	var p plan.Plan
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	p.DDLChanges = []plan.DDLChange{{
		Table: "contract_archive",
		Kind:  plan.DDLAddTable, // kind stays schema-valid; SQL triggers guard
		SQL:   "DROP TABLE contract_archive;",
	}}
	mutated, _ := json.Marshal(p)

	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		PlanChain:  guard.NewChain(guard.DDLSafetyGuard{}),
		Run:        fakeRun{assistantJSON: string(mutated)}.do,
	}
	ex, _ := NewCLIPlanExecutor(cfg)

	_, err := ex.ExecutePlan(t.Context(), &task.Task{ID: "x"})
	if !errors.Is(err, ErrGuardBlocked) {
		t.Fatalf("want ErrGuardBlocked, got %v", err)
	}
	var ge *GuardError
	if !errors.As(err, &ge) {
		t.Fatal("err should be *GuardError")
	}
	if ge.Phase != "plan" {
		t.Fatalf("phase = %q", ge.Phase)
	}
	var sawDrop bool
	for _, v := range ge.Report.Violations {
		if v.Code == "DDL_DROP_TABLE" {
			sawDrop = true
		}
	}
	if !sawDrop {
		t.Fatalf("expected DDL_DROP_TABLE violation, got %+v", ge.Report.Violations)
	}
}

func TestCLIPlanExecutor_RunnerFailurePropagates(t *testing.T) {
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run:        fakeRun{preExit: runner.ErrCLINonZero}.do,
	}
	ex, _ := NewCLIPlanExecutor(cfg)
	_, err := ex.ExecutePlan(t.Context(), &task.Task{ID: "x"})
	if !errors.Is(err, runner.ErrCLINonZero) {
		t.Fatalf("want ErrCLINonZero, got %v", err)
	}
}

func TestCLIPlanExecutor_MissingConfigIsRefused(t *testing.T) {
	_, err := NewCLIPlanExecutor(Config{}) // no Bin, no Prompts, ...
	if err == nil {
		t.Fatal("expected validation error")
	}
}

// --- Apply executor ---------------------------------------------------------

// mustTask returns a task with a valid plan JSON preloaded.
func mustTask(t *testing.T) *task.Task {
	t.Helper()
	p := loadFixture(t, "plan_valid_base_crud.json")
	// collapse whitespace for deterministic embedding
	var any map[string]any
	if err := json.Unmarshal([]byte(p), &any); err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(any)
	return &task.Task{
		ID:       "t-apply",
		Prompt:   "apply it",
		Repo:     "r",
		BaseRef:  "main",
		PlanJSON: b,
	}
}

func TestCLIApplyExecutor_HappyPath(t *testing.T) {
	payload := loadFixture(t, "apply_ok.json")
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		ApplyChain: guard.NewChain(guard.ChangedFilesGuard{}),
		ChangedFiles: StaticChangedFiles{
			"devops_service.proto",
			"internal/logic/contract_archive/create_contract_archive_logic.go",
		},
		Run: fakeRun{assistantJSON: payload}.do,
	}
	ex, err := NewCLIApplyExecutor(cfg)
	if err != nil {
		t.Fatal(err)
	}

	out, err := ex.ExecuteApply(t.Context(), mustTask(t))
	if err != nil {
		t.Fatalf("ExecuteApply: %v", err)
	}
	if out.Status != task.ApplyOK {
		t.Fatalf("status = %s", out.Status)
	}
	if len(out.ResultJSON) == 0 {
		t.Fatal("empty result json")
	}
}

func TestCLIApplyExecutor_OutOfScope_FromGuard(t *testing.T) {
	payload := loadFixture(t, "apply_ok.json")
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		ApplyChain: guard.NewChain(guard.ChangedFilesGuard{}),
		// note: the first file here is NOT in the plan → should block
		ChangedFiles: StaticChangedFiles{
			"README.md",
			"devops_service.proto",
			"internal/logic/contract_archive/create_contract_archive_logic.go",
		},
		Run: fakeRun{assistantJSON: payload}.do,
	}
	ex, _ := NewCLIApplyExecutor(cfg)
	out, err := ex.ExecuteApply(t.Context(), mustTask(t))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out.Status != task.ApplyOutOfScope {
		t.Fatalf("status = %s, want out_of_scope", out.Status)
	}
	if !strings.Contains(out.Reason, "CHANGED_UNPLANNED") &&
		!strings.Contains(out.Reason, "out of scope") {
		t.Fatalf("reason = %q", out.Reason)
	}
}

func TestCLIApplyExecutor_OutOfScope_FromAgent(t *testing.T) {
	payload := loadFixture(t, "apply_out_of_scope.json")
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run:        fakeRun{assistantJSON: payload}.do,
	}
	ex, _ := NewCLIApplyExecutor(cfg)
	out, err := ex.ExecuteApply(t.Context(), mustTask(t))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if out.Status != task.ApplyOutOfScope {
		t.Fatalf("status = %s", out.Status)
	}
	if out.Reason == "" {
		t.Fatal("reason should be populated")
	}
}

func TestCLIApplyExecutor_MissingPlan(t *testing.T) {
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run:        fakeRun{assistantJSON: "{}"}.do,
	}
	ex, _ := NewCLIApplyExecutor(cfg)
	_, err := ex.ExecuteApply(t.Context(), &task.Task{ID: "no-plan"})
	if !errors.Is(err, ErrPlanMissing) {
		t.Fatalf("want ErrPlanMissing, got %v", err)
	}
}

func TestCLIApplyExecutor_GuardRequiresChangedFilesProvider(t *testing.T) {
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		ApplyChain: guard.NewChain(guard.ChangedFilesGuard{}),
		// ChangedFiles missing on purpose
	}
	_, err := NewCLIApplyExecutor(cfg)
	if err == nil || !strings.Contains(err.Error(), "ChangedFiles") {
		t.Fatalf("expected ChangedFiles validation error, got %v", err)
	}
}

// --- worker-style end-to-end: Service + Worker + executors + fake runner ----

func TestEndToEnd_SubmitPlanApproveApply(t *testing.T) {
	store := task.NewMemStore()
	svc := task.NewService(store)

	planPayload := loadFixture(t, "plan_valid_base_crud.json")
	applyPayload := loadFixture(t, "apply_ok.json")

	schemas := newSchemas(t)
	cfg := Config{
		Bin:        "/nonexistent",
		Prompts:    DefaultPrompts{},
		Schemas:    schemas,
		SessionGen: func(id string) string { return "sess-" + id },
		PlanChain:  guard.NewChain(guard.NamingGuard{}, guard.DDLSafetyGuard{}),
		ApplyChain: guard.NewChain(guard.ChangedFilesGuard{}),
		ChangedFiles: StaticChangedFiles{
			"devops_service.proto",
			"internal/logic/contract_archive/create_contract_archive_logic.go",
		},
	}

	planCfg := cfg
	planCfg.Run = fakeRun{assistantJSON: planPayload}.do
	pe, err := NewCLIPlanExecutor(planCfg)
	if err != nil {
		t.Fatal(err)
	}

	applyCfg := cfg
	applyCfg.Run = fakeRun{assistantJSON: applyPayload}.do
	ae, err := NewCLIApplyExecutor(applyCfg)
	if err != nil {
		t.Fatal(err)
	}

	worker := task.NewWorker(
		"wkr-1", svc, store, pe, ae,
		task.WithPollInterval(5*time.Millisecond),
		task.WithHeartbeatInterval(50*time.Millisecond),
	)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	done := make(chan struct{})
	go func() {
		worker.Run(ctx)
		close(done)
	}()

	// Submit → goes to Queued, worker picks, plans, lands in PlanReady.
	tk, err := svc.Submit(ctx, task.SubmitInput{
		Repo:    "r",
		BaseRef: "main",
		Kind:    string(plan.TaskKindBaseCRUD),
		Title:   "add contract archive",
		Prompt:  "please plan and apply",
		Actor:   "user:tester",
	})
	if err != nil {
		t.Fatalf("Submit: %v", err)
	}

	waitFor(t, ctx, func() bool {
		cur, _ := svc.Get(ctx, tk.ID)
		return cur != nil && cur.State == task.StatePlanReady
	}, "plan_ready")

	// Approve → worker picks up again and runs apply.
	if _, err := svc.Approve(ctx, tk.ID, "user:tester", ""); err != nil {
		t.Fatalf("Approve: %v", err)
	}

	waitFor(t, ctx, func() bool {
		cur, _ := svc.Get(ctx, tk.ID)
		return cur != nil && cur.State == task.StateSelfTesting
	}, "self_testing")

	// The task now waits for external TestPass → out of scope of this test.
	cur, _ := svc.Get(ctx, tk.ID)
	if len(cur.PlanJSON) == 0 || len(cur.ApplyResultJSON) == 0 {
		t.Fatalf("expected both plan and apply JSON, got plan=%d apply=%d",
			len(cur.PlanJSON), len(cur.ApplyResultJSON))
	}

	cancel()
	<-done
}

// --- Worktree hook ---------------------------------------------------------

// TestCLIPlanExecutor_UsesWorktreeProvider proves the Provider wins over
// Config.Worktree: when both are set, the executor uses the Provider's
// path as the child's cwd.
func TestCLIPlanExecutor_UsesWorktreeProvider(t *testing.T) {
	payload := loadFixture(t, "plan_valid_base_crud.json")

	var capturedCwd string
	capture := func(_ context.Context, rc runner.Config, sink runner.Sink, bud *runner.Budget) (runner.Result, error) {
		capturedCwd = rc.Cwd
		return fakeRun{assistantJSON: payload}.do(context.Background(), rc, sink, bud)
	}

	cfg := Config{
		Bin:        "/nonexistent",
		Worktree:   "/loser-static",
		Worktrees:  WorktreeFunc(func(_ context.Context, tk *task.Task) (string, error) { return "/winner/" + tk.ID, nil }),
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run:        capture,
	}
	ex, err := NewCLIPlanExecutor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ex.ExecutePlan(t.Context(), &task.Task{ID: "tid", Prompt: "p", Repo: "r", BaseRef: "b"}); err != nil {
		t.Fatalf("ExecutePlan: %v", err)
	}
	if capturedCwd != "/winner/tid" {
		t.Fatalf("cwd = %q; Provider should have won", capturedCwd)
	}
}

// TestCLIApplyExecutor_WorktreeProviderError propagates the provider's
// error instead of running the CLI. We deliberately check the error
// substring rather than a sentinel so callers can return rich diagnostics.
func TestCLIApplyExecutor_WorktreeProviderError(t *testing.T) {
	cfg := Config{
		Bin:        "/nonexistent",
		Worktrees:  WorktreeFunc(func(_ context.Context, _ *task.Task) (string, error) { return "", errors.New("disk full") }),
		Prompts:    DefaultPrompts{},
		Schemas:    newSchemas(t),
		SessionGen: func(id string) string { return id },
		Run: func(_ context.Context, _ runner.Config, _ runner.Sink, _ *runner.Budget) (runner.Result, error) {
			t.Fatal("runner should not be invoked when provider fails")
			return runner.Result{}, nil
		},
	}
	ex, err := NewCLIApplyExecutor(cfg)
	if err != nil {
		t.Fatal(err)
	}
	tk := &task.Task{ID: "t", PlanJSON: []byte(`{"summary":"x","task_kind":"other","analysis":{"requirement":"y","scope_in":["a"],"scope_out":[],"impact":[]},"files_to_change":[],"proto_changes":[],"ddl_changes":[],"test_strategy":{"unit":["T"],"cmd":"c"},"risks":[],"rollback":"r","acceptance":["a"],"questions_for_reviewer":[],"estimated_tokens":{"plan":1,"apply":1}}`)}
	_, err = ex.ExecuteApply(t.Context(), tk)
	if err == nil || !strings.Contains(err.Error(), "disk full") {
		t.Fatalf("want disk-full error, got %v", err)
	}
}

// waitFor polls the condition every 10ms until either it becomes true or
// ctx is done. Keeps the end-to-end test tight without spin-waiting.
func waitFor(t *testing.T, ctx context.Context, cond func() bool, what string) {
	t.Helper()
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		if cond() {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("timeout waiting for %s: %v", what, ctx.Err())
		}
	}
}
