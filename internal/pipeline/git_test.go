package pipeline

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/chowyu12/aicoder/internal/task"
	"github.com/chowyu12/aicoder/internal/worktree"
)

// recRunner captures every shell invocation for assertions, and returns
// canned responses keyed by the (name, first-arg) pair.
type recRunner struct {
	mu       sync.Mutex
	calls    [][]string
	// responses maps "name arg0" → out/err. Missing keys default to (nil,nil).
	responses map[string]recResp
}

type recResp struct {
	out []byte
	err error
}

func (r *recRunner) run(_ context.Context, _, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := append([]string{name}, args...)
	r.calls = append(r.calls, entry)

	key := name
	if len(args) > 0 {
		key = name + " " + args[0]
	}
	if resp, ok := r.responses[key]; ok {
		return resp.out, resp.err
	}
	return nil, nil
}

func (r *recRunner) recorded() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.calls))
	for i, e := range r.calls {
		cp := make([]string, len(e))
		copy(cp, e)
		out[i] = cp
	}
	return out
}

// --- helpers ---------------------------------------------------------------

func newWorktrees(t *testing.T) worktree.Manager {
	t.Helper()
	m, err := worktree.NewFakeManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// --- SelfTest --------------------------------------------------------------

func TestGitPipeline_SelfTest_PassesWithDefaultCmd(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{}}
	p := &GitPipeline{Worktrees: newWorktrees(t), Run: rec.run}

	res, err := p.SelfTest(t.Context(), &task.Task{ID: "x", BaseRef: "m"})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Pass {
		t.Fatalf("want pass, got %+v", res)
	}
	calls := rec.recorded()
	if len(calls) != 1 || calls[0][0] != "go" || calls[0][1] != "test" || calls[0][2] != "./..." {
		t.Fatalf("unexpected calls: %v", calls)
	}
}

func TestGitPipeline_SelfTest_NonZeroExitMapsToFail(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{
		"go test": {out: []byte("--- FAIL: TestX\nFAIL\n"), err: errors.New("exit status 1")},
	}}
	p := &GitPipeline{Worktrees: newWorktrees(t), Run: rec.run}

	res, err := p.SelfTest(t.Context(), &task.Task{ID: "x", BaseRef: "m"})
	if err != nil {
		t.Fatalf("want nil err (fail is not an error), got %v", err)
	}
	if res.Pass {
		t.Fatalf("want fail, got pass")
	}
	if !strings.Contains(res.Log, "FAIL") {
		t.Fatalf("log missing output: %q", res.Log)
	}
}

func TestGitPipeline_SelfTest_HonoursCustomCmd(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{}}
	p := &GitPipeline{
		Worktrees: newWorktrees(t),
		Run:       rec.run,
		TestCmd:   []string{"make", "test"},
	}
	_, err := p.SelfTest(t.Context(), &task.Task{ID: "x", BaseRef: "m"})
	if err != nil {
		t.Fatal(err)
	}
	calls := rec.recorded()
	if calls[0][0] != "make" || calls[0][1] != "test" {
		t.Fatalf("custom cmd not used: %v", calls)
	}
}

// --- CreateMR --------------------------------------------------------------

func TestGitPipeline_CreateMR_FullHappyPath(t *testing.T) {
	rec := &recRunner{
		responses: map[string]recResp{
			"glab mr": {
				out: []byte("Creating merge request for aicoder/t-abc into master\n" +
					"https://gitlab.example.com/group/proj/-/merge_requests/42\n"),
			},
		},
	}
	p := &GitPipeline{
		Worktrees: newWorktrees(t),
		Run:       rec.run,
	}
	tk := &task.Task{
		ID:      "t-abc",
		Prompt:  "add field FooBar",
		BaseRef: "master",
		PlanJSON: []byte(`{
			"summary":"Add FooBar field",
			"task_kind":"other",
			"analysis":{"requirement":"x","scope_in":["a"],"scope_out":[],"impact":[]},
			"files_to_change":[],"proto_changes":[],"ddl_changes":[],
			"test_strategy":{"unit":["T"],"cmd":"c"},"risks":[],
			"rollback":"r","acceptance":["a"],"questions_for_reviewer":[],
			"estimated_tokens":{"plan":1,"apply":1}
		}`),
	}
	res, err := p.CreateMR(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	want := "https://gitlab.example.com/group/proj/-/merge_requests/42"
	if res.URL != want {
		t.Fatalf("URL = %q want %q", res.URL, want)
	}

	calls := rec.recorded()
	if len(calls) != 4 {
		t.Fatalf("want 4 calls, got %d: %v", len(calls), calls)
	}
	// add, commit, push, glab (in that order)
	wantStarts := [][]string{
		{"git", "add", "-A"},
		{"git", "-c"},            // commit with -c user.email etc
		{"git", "push", "-u"},
		{"glab", "mr", "create"},
	}
	for i, want := range wantStarts {
		got := calls[i]
		for j, w := range want {
			if got[j] != w {
				t.Fatalf("call %d token %d = %q want %q (full: %v)", i, j, got[j], w, got)
			}
		}
	}

	// commit must include the user.email/name `-c` flags and a title
	// mentioning the plan summary, not the raw prompt.
	commit := calls[1]
	if !containsAll(commit, "user.email=aicoder@example.com", "user.name=aicoder") {
		t.Fatalf("commit missing default user.* args: %v", commit)
	}
	titleIdx := indexOf(commit, "-m")
	if titleIdx < 0 || !strings.Contains(commit[titleIdx+1], "Add FooBar field") {
		t.Fatalf("commit title doesn't mention plan summary: %v", commit)
	}

	// push goes to origin + aicoder/<id>
	push := calls[2]
	if push[3] != "origin" || push[4] != "aicoder/t-abc" {
		t.Fatalf("push target wrong: %v", push)
	}

	// glab targets the correct branch
	glab := calls[3]
	if !containsAll(glab, "--source-branch", "aicoder/t-abc", "--target-branch", "master") {
		t.Fatalf("glab args wrong: %v", glab)
	}
}

func TestGitPipeline_CreateMR_CustomIdentity(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{
		"glab mr": {out: []byte("https://gl/a/b/-/merge_requests/1\n")},
	}}
	p := &GitPipeline{
		Worktrees:  newWorktrees(t),
		Run:        rec.run,
		ActorEmail: "bot@corp.io",
		ActorName:  "Corp Bot",
	}
	_, err := p.CreateMR(t.Context(), &task.Task{ID: "t", BaseRef: "main"})
	if err != nil {
		t.Fatal(err)
	}
	commit := rec.recorded()[1]
	if !containsAll(commit, "user.email=bot@corp.io", "user.name=Corp Bot") {
		t.Fatalf("identity not honoured: %v", commit)
	}
}

func TestGitPipeline_CreateMR_PushFailureShortCircuits(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{
		"git push": {err: errors.New("network unreachable")},
	}}
	p := &GitPipeline{Worktrees: newWorktrees(t), Run: rec.run}
	_, err := p.CreateMR(t.Context(), &task.Task{ID: "t", BaseRef: "m"})
	if err == nil || !strings.Contains(err.Error(), "network unreachable") {
		t.Fatalf("want push error, got %v", err)
	}
	// glab should NOT be invoked.
	for _, c := range rec.recorded() {
		if c[0] == "glab" {
			t.Fatalf("glab invoked after push failure: %v", c)
		}
	}
}

func TestGitPipeline_CreateMR_EmptyURLIsAnError(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{
		"glab mr": {out: []byte("ok but no URL here\n")},
	}}
	p := &GitPipeline{Worktrees: newWorktrees(t), Run: rec.run}
	_, err := p.CreateMR(t.Context(), &task.Task{ID: "t", BaseRef: "m"})
	if err == nil || !strings.Contains(err.Error(), "no URL") {
		t.Fatalf("want no-URL error, got %v", err)
	}
}

func TestGitPipeline_CreateMR_TargetBranchOverride(t *testing.T) {
	rec := &recRunner{responses: map[string]recResp{
		"glab mr": {out: []byte("https://gl/a/b/-/merge_requests/7\n")},
	}}
	p := &GitPipeline{
		Worktrees:    newWorktrees(t),
		Run:          rec.run,
		TargetBranch: "develop",
	}
	_, err := p.CreateMR(t.Context(), &task.Task{ID: "t", BaseRef: "feature/x"})
	if err != nil {
		t.Fatal(err)
	}
	glab := rec.recorded()[3]
	if !containsAll(glab, "--target-branch", "develop") {
		t.Fatalf("target override ignored: %v", glab)
	}
}

// --- helpers ---------------------------------------------------------------

func containsAll(args []string, tokens ...string) bool {
	for _, tok := range tokens {
		found := false
		for _, a := range args {
			if a == tok {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

func indexOf(args []string, tok string) int {
	for i, a := range args {
		if a == tok {
			return i
		}
	}
	return -1
}
