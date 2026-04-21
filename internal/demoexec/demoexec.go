// Package demoexec provides deterministic fake Plan / Apply executors so
// the server can run end-to-end without Claude Code / Cursor CLI installed.
// It's NOT for production use: the "plan" and "apply result" are built-in
// templates interpolated with the task prompt, and the delays are just
// time.Sleep calls to give the UI enough time to show each state.
//
// Why separate from internal/executor:
//   - internal/executor drives a real child process and has to carry a lot
//     of runner/prompt/schema dependencies. demoexec is a few hundred lines
//     of stdlib, suitable for demos and smoke tests.
//   - Keeping "demo" and "prod" apart prevents accidental deploy of the
//     fake executor in production.
package demoexec

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"strings"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

// Config tunes the demo behavior. All fields optional; zero values are
// reasonable.
type Config struct {
	// PlanDelay is the fake "AI thinking" duration in the plan phase.
	// Default: 1.5s–3s randomized so concurrent demo sessions don't all
	// finish at the exact same moment.
	PlanDelayMin time.Duration
	PlanDelayMax time.Duration

	// ApplyDelay is the fake apply duration.
	ApplyDelayMin time.Duration
	ApplyDelayMax time.Duration

	// FailEveryN causes every N-th plan to surface as plan_err. Set to 0
	// to disable; 5 is a good value for a UI demo that shows the failure
	// branch exists.
	FailEveryN int

	// Now is swappable for deterministic tests. Default: time.Now.
	Now func() time.Time

	// Rand is the random source. Default: a new rand.ChaCha8.
	Rand *rand.Rand
}

func (c *Config) defaults() {
	if c.PlanDelayMin == 0 {
		c.PlanDelayMin = 1500 * time.Millisecond
	}
	if c.PlanDelayMax < c.PlanDelayMin {
		c.PlanDelayMax = 3 * time.Second
	}
	if c.ApplyDelayMin == 0 {
		c.ApplyDelayMin = 2 * time.Second
	}
	if c.ApplyDelayMax < c.ApplyDelayMin {
		c.ApplyDelayMax = 4 * time.Second
	}
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.Rand == nil {
		var seed [32]byte
		copy(seed[:], []byte("aicoder-demo-seed-do-not-ship!!!"))
		c.Rand = rand.New(rand.NewChaCha8(seed))
	}
}

// PlanExecutor produces a plan whose files_to_change / proto_changes /
// ddl_changes line up with our naming/DDL guards. The summary and scope
// echo the user-submitted prompt so reviewers can tell tasks apart.
type PlanExecutor struct {
	cfg Config
	// call counter is used for FailEveryN cadence. Written only from
	// ExecutePlan (one call = one transition, no contention in normal use).
	calls int
}

// NewPlanExecutor returns a PlanExecutor with config defaults applied.
func NewPlanExecutor(cfg Config) *PlanExecutor {
	cfg.defaults()
	return &PlanExecutor{cfg: cfg}
}

// ExecutePlan mimics the behavior of internal/executor.CLIPlanExecutor:
// either returns a validated plan JSON or an error. We write the plan
// bytes raw so they match the schema + pass the guard chain when the
// server wires them in.
func (p *PlanExecutor) ExecutePlan(ctx context.Context, t *task.Task) (task.PlanOutcome, error) {
	p.calls++
	if err := sleep(ctx, randDuration(p.cfg.Rand, p.cfg.PlanDelayMin, p.cfg.PlanDelayMax)); err != nil {
		return task.PlanOutcome{}, err
	}

	if p.cfg.FailEveryN > 0 && p.calls%p.cfg.FailEveryN == 0 {
		return task.PlanOutcome{}, fmt.Errorf("demoexec: simulated plan failure (call #%d)", p.calls)
	}

	plan := buildDemoPlan(t)
	raw, err := json.Marshal(plan)
	if err != nil {
		return task.PlanOutcome{}, fmt.Errorf("demoexec: marshal plan: %w", err)
	}
	return task.PlanOutcome{
		PlanJSON:  raw,
		SessionID: fmt.Sprintf("demo-plan-%d-%d", p.calls, p.cfg.Now().UnixNano()),
	}, nil
}

// ApplyExecutor pretends to apply the plan. It always succeeds, returning
// an apply_result whose changed_files match the planned files so the
// ChangedFilesGuard is satisfied.
type ApplyExecutor struct {
	cfg   Config
	calls int
}

// NewApplyExecutor returns an ApplyExecutor with config defaults applied.
func NewApplyExecutor(cfg Config) *ApplyExecutor {
	cfg.defaults()
	return &ApplyExecutor{cfg: cfg}
}

// ExecuteApply pretends to run Claude Code in apply mode. We read the
// plan JSON off the task to recover which files the plan declared, and
// claim we changed exactly those.
func (a *ApplyExecutor) ExecuteApply(ctx context.Context, t *task.Task) (task.ApplyOutcome, error) {
	a.calls++
	if err := sleep(ctx, randDuration(a.cfg.Rand, a.cfg.ApplyDelayMin, a.cfg.ApplyDelayMax)); err != nil {
		return task.ApplyOutcome{}, err
	}

	// Recover the plan so we can echo its file list back. If the plan
	// can't be parsed, fall back to a generic "ok" so the demo still
	// flows (real executors would hard-fail).
	var planned []string
	if len(t.PlanJSON) > 0 {
		var shape struct {
			FilesToChange []struct {
				Path string `json:"path"`
			} `json:"files_to_change"`
		}
		if json.Unmarshal(t.PlanJSON, &shape) == nil {
			for _, f := range shape.FilesToChange {
				planned = append(planned, f.Path)
			}
		}
	}
	if len(planned) == 0 {
		planned = []string{"devops_service.proto"}
	}

	result := map[string]any{
		"status":        "ok",
		"changed_files": planned,
		"tests_run": []map[string]any{
			{"cmd": "make test", "pass": true, "log_ref": fmt.Sprintf("obj://demo/%s/tests.log", t.ID)},
		},
		"notes":      "demoexec: synthetic apply result; no code was actually changed",
		"follow_ups": []string{"replace demoexec with a real executor before production"},
	}
	raw, err := json.Marshal(result)
	if err != nil {
		return task.ApplyOutcome{}, fmt.Errorf("demoexec: marshal apply: %w", err)
	}
	return task.ApplyOutcome{
		Status:     task.ApplyOK,
		ResultJSON: raw,
	}, nil
}

// buildDemoPlan composes a schema-compliant plan for a task. We keep the
// structure minimal — just enough fields to pass the plan JSON schema and
// the default guard chain (naming + DDL safety + changed files).
//
// The `title` echoes the user's task title so reviewers can tell apart
// tasks in a live demo.
func buildDemoPlan(t *task.Task) map[string]any {
	title := strings.TrimSpace(t.Title)
	if title == "" {
		title = "unnamed task"
	}
	prompt := firstLine(t.Prompt)

	return map[string]any{
		"summary":   fmt.Sprintf("[DEMO] %s", title),
		"task_kind": fallback(t.Kind, "base_crud"),
		"analysis": map[string]any{
			"requirement": prompt,
			"scope_in":    []string{"新增 proto RPC", "新增对应 logic 目录", "生成单测占位"},
			"scope_out":   []string{"前端页面", "BFF 层"},
			"impact":      []string{"service proto 新增 RPC", "DB 新增占位表"},
		},
		"files_to_change": []map[string]any{
			{
				"path":    "devops_service.proto",
				"op":      "modify",
				"reason":  "新增 Demo 相关 RPC 与 message",
				"est_loc": 40,
			},
			{
				"path":    "internal/logic/demo/create_demo_logic.go",
				"op":      "create",
				"reason":  "Demo 业务逻辑占位",
				"est_loc": 30,
			},
		},
		"proto_changes": []map[string]any{
			{
				"file":   "devops_service.proto",
				"kind":   "add_rpc",
				"compat": "backward_compatible",
			},
		},
		"ddl_changes": []map[string]any{
			{
				"table": "demo_record",
				"kind":  "add_table",
				// Safe DDL: adds a new table, no DROP/RENAME, no NOT NULL without DEFAULT.
				"sql": "CREATE TABLE demo_record (id BIGINT PRIMARY KEY, name VARCHAR(64) NOT NULL DEFAULT '') ENGINE=InnoDB;",
			},
		},
		"test_strategy": map[string]any{
			"unit": []string{"TestCreateDemo_Success"},
			"cmd":  "make test",
		},
		"risks":                  []string{"[DEMO] 仅供试用演示，不代表真实影响评估"},
		"rollback":               "DROP TABLE demo_record; 回滚 proto 并重新生成",
		"acceptance":             []string{"make test 通过", "grpcurl 调用 CreateDemo 成功"},
		"questions_for_reviewer": []string{},
		"estimated_tokens": map[string]any{
			"plan":  4000,
			"apply": 15000,
		},
	}
}

// firstLine returns the first non-empty line of s, trimmed, capped at
// 200 runes. Used so `requirement` (which schema requires to be present
// and non-empty) doesn't become a several-KB prompt dump.
func firstLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		l := strings.TrimSpace(line)
		if l == "" {
			continue
		}
		runes := []rune(l)
		if len(runes) > 200 {
			return string(runes[:200]) + "…"
		}
		return l
	}
	return "no prompt provided"
}

func fallback(v, def string) string {
	if strings.TrimSpace(v) == "" {
		return def
	}
	return v
}

func randDuration(r *rand.Rand, lo, hi time.Duration) time.Duration {
	if hi <= lo {
		return lo
	}
	spread := int64(hi - lo)
	return lo + time.Duration(r.Int64N(spread))
}

// sleep respects ctx cancellation. Worker cancels the executor context on
// shutdown, so we must honor it to avoid lingering demo goroutines.
func sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
