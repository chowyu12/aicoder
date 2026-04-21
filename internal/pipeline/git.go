package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/task"
	"github.com/chowyu12/aicoder/internal/worktree"
)

// GitPipeline is the real post-apply pipeline: run `go test ./...` (or a
// configured test command) inside the task's worktree, then commit +
// push + `glab mr create`. Everything that could shell out goes through
// a worktree.Runner so unit tests can stay process-free.
//
// Known constraints (intentional, to keep the first cut small):
//
//   - Assumes a GitLab-compatible `glab` CLI on PATH. Switching to GitHub
//     would mean a sibling pipeline using `gh`; we'll add it when we
//     need it, not before.
//   - Assumes the MR target is task.BaseRef on remote origin. No
//     per-task target branches yet.
//   - Does NOT retry on failure. A transient push error means the task
//     sits in mr_creating until someone kicks it. That's a known gap.
type GitPipeline struct {
	// Worktrees supplies the per-task checkout directory. Required.
	Worktrees worktree.Manager
	// TestCmd is the argv to run for "self test". Defaults to
	// [go test ./...]. First element is the executable, the rest are
	// arguments. Empty or nil falls back to the default.
	TestCmd []string
	// TargetBranch is the MR target ref. When empty, task.BaseRef is
	// used (stripped of any "origin/" prefix).
	TargetBranch string
	// RemoteName is the git remote to push to. Default: "origin".
	RemoteName string
	// ActorEmail / ActorName are embedded in commit metadata via `-c`
	// flags so the workflow doesn't depend on the host's git config.
	// Both default to "aicoder" when empty.
	ActorEmail string
	ActorName  string
	// Run is the shell runner. Nil falls back to worktree.DefaultRunner.
	Run worktree.Runner
}

// SelfTest runs TestCmd inside the task's worktree. Non-zero exit →
// Pass=false with the combined output as Log. Any other error (e.g.
// worktree resolution failure) is returned verbatim so the Runner can
// decide what to do.
func (g *GitPipeline) SelfTest(ctx context.Context, t *task.Task) (TestResult, error) {
	if g.Worktrees == nil {
		return TestResult{}, errors.New("git pipeline: Worktrees is nil")
	}
	wt, err := g.Worktrees.PathFor(ctx, t)
	if err != nil {
		return TestResult{}, fmt.Errorf("git pipeline: resolve worktree: %w", err)
	}

	cmd := g.testCmd()
	out, err := g.runFunc()(ctx, wt, cmd[0], cmd[1:]...)
	if err != nil {
		// A non-zero exit is a legitimate TestFail, not a runner error.
		// DefaultRunner's error message already includes stderr; combine
		// it with stdout so the reviewer sees the full picture.
		return TestResult{
			Pass: false,
			Log:  tailText(string(out), err.Error(), 8000),
		}, nil
	}
	return TestResult{Pass: true}, nil
}

// CreateMR performs: git add -A, git commit, git push -u origin branch,
// glab mr create. Each step that fails short-circuits; partial state
// (e.g. commit without push) stays in the worktree for a human to
// inspect.
func (g *GitPipeline) CreateMR(ctx context.Context, t *task.Task) (MRResult, error) {
	if g.Worktrees == nil {
		return MRResult{}, errors.New("git pipeline: Worktrees is nil")
	}
	wt, err := g.Worktrees.PathFor(ctx, t)
	if err != nil {
		return MRResult{}, fmt.Errorf("git pipeline: resolve worktree: %w", err)
	}

	branch := "aicoder/" + t.ID
	target := g.TargetBranch
	if target == "" {
		target = strings.TrimPrefix(t.BaseRef, g.remote()+"/")
	}
	actorEmail := nonempty(g.ActorEmail, "aicoder@example.com")
	actorName := nonempty(g.ActorName, "aicoder")

	run := g.runFunc()

	// Stage everything. `git add -A` catches deletions, which `-u` wouldn't.
	if out, err := run(ctx, wt, "git", "add", "-A"); err != nil {
		return MRResult{}, fmt.Errorf("git add: %w: %s", err, out)
	}

	title, body := commitMessage(t)

	// Commit. Use -c user.name / -c user.email so the host's global
	// gitconfig doesn't leak in. --allow-empty is deliberately omitted:
	// empty commits mean the apply phase did nothing, which is a bug
	// the reviewer should see rather than silently papered over.
	commitArgs := []string{
		"-c", "user.email=" + actorEmail,
		"-c", "user.name=" + actorName,
		"commit", "-m", title, "-m", body,
	}
	if out, err := run(ctx, wt, "git", commitArgs...); err != nil {
		return MRResult{}, fmt.Errorf("git commit: %w: %s", err, out)
	}

	// Push. -u tracks the branch so subsequent `git push` calls (if we
	// ever retry) don't need the full arg list.
	if out, err := run(ctx, wt, "git", "push", "-u", g.remote(), branch); err != nil {
		return MRResult{}, fmt.Errorf("git push: %w: %s", err, out)
	}

	// Create the MR. `--fill` prefers the commit message; we override
	// with explicit title/description to keep the MR body in sync with
	// the plan rather than the commit.
	glabArgs := []string{
		"mr", "create",
		"--source-branch", branch,
		"--target-branch", target,
		"--title", title,
		"--description", body,
		"--yes",
	}
	out, err := run(ctx, wt, "glab", glabArgs...)
	if err != nil {
		return MRResult{}, fmt.Errorf("glab mr create: %w: %s", err, out)
	}
	url := extractMRURL(string(out))
	if url == "" {
		return MRResult{}, fmt.Errorf("glab mr create: no URL in output: %s", string(out))
	}
	return MRResult{URL: url}, nil
}

// --- internals --------------------------------------------------------------

func (g *GitPipeline) testCmd() []string {
	if len(g.TestCmd) == 0 {
		return []string{"go", "test", "./..."}
	}
	return g.TestCmd
}

func (g *GitPipeline) runFunc() worktree.Runner {
	if g.Run != nil {
		return g.Run
	}
	return worktree.DefaultRunner
}

func (g *GitPipeline) remote() string {
	if g.RemoteName != "" {
		return g.RemoteName
	}
	return "origin"
}

// commitMessage composes the commit title/body. We prefer the plan's
// summary over task.Prompt because the summary is the reviewer-approved
// synthesis (Prompt is the raw ask). Falls back gracefully when no plan.
func commitMessage(t *task.Task) (title, body string) {
	title = fmt.Sprintf("[aicoder] %s", firstLine(t.Prompt))
	if len(t.PlanJSON) == 0 {
		body = "Applied by aicoder (no plan captured)."
		return
	}
	var p plan.Plan
	if err := json.Unmarshal(t.PlanJSON, &p); err != nil {
		body = "Applied by aicoder; plan JSON unreadable: " + err.Error()
		return
	}
	if strings.TrimSpace(p.Summary) != "" {
		title = fmt.Sprintf("[aicoder] %s", firstLine(p.Summary))
	}
	body = strings.Join([]string{
		p.Summary,
		"",
		"Task ID: " + t.ID,
		"Base ref: " + t.BaseRef,
	}, "\n")
	return
}

// mrURLRe matches http(s) URLs — enough to pick a merge_request URL out
// of glab's output without overfitting to any particular format.
var mrURLRe = regexp.MustCompile(`https?://\S+/-/merge_requests/\d+`)

func extractMRURL(s string) string {
	if m := mrURLRe.FindString(s); m != "" {
		return m
	}
	// Fallback: any https URL on a line mentioning "merge" or "mr".
	for _, line := range strings.Split(s, "\n") {
		line = strings.TrimSpace(line)
		if !strings.Contains(strings.ToLower(line), "http") {
			continue
		}
		if strings.Contains(line, "!") || strings.Contains(strings.ToLower(line), "merge") {
			for _, w := range strings.Fields(line) {
				if strings.HasPrefix(w, "http://") || strings.HasPrefix(w, "https://") {
					return w
				}
			}
		}
	}
	return ""
}

// firstLine returns the first non-empty line of s, trimmed.
func firstLine(s string) string {
	for _, line := range strings.Split(s, "\n") {
		if t := strings.TrimSpace(line); t != "" {
			return t
		}
	}
	return ""
}

// tailText keeps the last `max` bytes of combined output so the
// reviewer sees the end of the test log (where failures usually live).
// We prepend any non-empty error string so the "why did it fail"
// snippet is always visible.
func tailText(output, errStr string, max int) string {
	body := strings.TrimSpace(output)
	if len(body) > max {
		body = "…" + body[len(body)-max:]
	}
	if errStr == "" {
		return body
	}
	return errStr + "\n\n" + body
}

func nonempty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
