package worktree

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/chowyu12/aicoder/internal/task"
)

// --- FakeManager ------------------------------------------------------------

func TestFake_PathForCreatesAndCaches(t *testing.T) {
	m, err := NewFakeManager(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	tk := &task.Task{ID: "t-1", BaseRef: "master"}

	p1, err := m.PathFor(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p1); err != nil {
		t.Fatalf("path not created: %v", err)
	}

	p2, err := m.PathFor(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if p1 != p2 {
		t.Fatalf("not cached: %q vs %q", p1, p2)
	}
}

func TestFake_PathForDifferentTasks(t *testing.T) {
	m, _ := NewFakeManager(t.TempDir())
	a, _ := m.PathFor(t.Context(), &task.Task{ID: "a", BaseRef: "m"})
	b, _ := m.PathFor(t.Context(), &task.Task{ID: "b", BaseRef: "m"})
	if a == b {
		t.Fatalf("distinct tasks share path: %s", a)
	}
}

func TestFake_ReleaseIdempotent(t *testing.T) {
	m, _ := NewFakeManager(t.TempDir())
	tk := &task.Task{ID: "t", BaseRef: "m"}
	p, _ := m.PathFor(t.Context(), tk)

	if err := m.Release(t.Context(), tk.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dir still exists: %v", err)
	}
	// Second release is a no-op.
	if err := m.Release(t.Context(), tk.ID); err != nil {
		t.Fatalf("second release: %v", err)
	}
	// Unknown taskID is also a no-op.
	if err := m.Release(t.Context(), "nope"); err != nil {
		t.Fatalf("release unknown: %v", err)
	}
}

func TestFake_RejectsEmptyID(t *testing.T) {
	m, _ := NewFakeManager(t.TempDir())
	if _, err := m.PathFor(t.Context(), &task.Task{}); err == nil {
		t.Fatal("want error")
	}
	if _, err := m.PathFor(t.Context(), nil); err == nil {
		t.Fatal("want error")
	}
}

func TestFake_ConcurrentPathFor(t *testing.T) {
	m, _ := NewFakeManager(t.TempDir())
	tk := &task.Task{ID: "race", BaseRef: "m"}
	const N = 50
	var wg sync.WaitGroup
	paths := make([]string, N)
	for i := range N {
		wg.Go(func() {
			p, err := m.PathFor(t.Context(), tk)
			if err != nil {
				t.Errorf("%v", err)
				return
			}
			paths[i] = p
		})
	}
	wg.Wait()

	for i := 1; i < N; i++ {
		if paths[i] != paths[0] {
			t.Fatalf("race created divergent paths: %q vs %q", paths[0], paths[i])
		}
	}
}

func TestFake_ListSnapshot(t *testing.T) {
	m, _ := NewFakeManager(t.TempDir())
	m.PathFor(t.Context(), &task.Task{ID: "a", BaseRef: "m"})
	m.PathFor(t.Context(), &task.Task{ID: "b", BaseRef: "m"})
	l := m.List()
	got := sortedKeys(l)
	if !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Fatalf("keys = %v", got)
	}
	// Mutation of returned map must NOT affect internal state.
	l["c"] = "/bogus"
	if len(m.List()) != 2 {
		t.Fatalf("List returned an internal view")
	}
}

// --- GitManager (with injected Runner, no real git) -------------------------

func TestGit_FailsWhenBaseRefMissing(t *testing.T) {
	noop := Runner(func(_ context.Context, _, _ string, _ ...string) ([]byte, error) { return nil, nil })
	m, err := NewGitManager(GitConfig{
		Root:    t.TempDir(),
		RepoDir: t.TempDir(),
		Run:     noop,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.PathFor(t.Context(), &task.Task{ID: "t"})
	if err == nil || !strings.Contains(err.Error(), "BaseRef") {
		t.Fatalf("want BaseRef error, got %v", err)
	}
}

func TestGit_PathForCallsExpectedCommands(t *testing.T) {
	rec := &recordingRunner{}
	root := t.TempDir()
	repo := t.TempDir()

	m, _ := NewGitManager(GitConfig{
		Root: root, RepoDir: repo, Remote: "origin", Run: rec.run,
	})
	tk := &task.Task{ID: "t-abc", BaseRef: "master"}
	p, err := m.PathFor(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(root, "t-abc"); p != want {
		t.Fatalf("path = %q want %q", p, want)
	}

	calls := rec.calls()
	if len(calls) != 2 {
		t.Fatalf("want 2 git calls, got %d: %v", len(calls), calls)
	}
	// fetch origin master, then worktree add -B aicoder/t-abc <path> master
	if got := calls[0]; got[1] != "fetch" || got[2] != "origin" || got[3] != "master" {
		t.Fatalf("first call unexpected: %v", got)
	}
	wa := calls[1]
	if wa[1] != "worktree" || wa[2] != "add" || wa[3] != "-B" || wa[4] != "aicoder/t-abc" ||
		wa[5] != p || wa[6] != "master" {
		t.Fatalf("worktree add call unexpected: %v", wa)
	}

	// A second PathFor must NOT re-invoke git.
	if _, err := m.PathFor(t.Context(), tk); err != nil {
		t.Fatal(err)
	}
	if after := rec.calls(); len(after) != 2 {
		t.Fatalf("cache broken, got %d calls total", len(after))
	}
}

func TestGit_PathForSurfacesAddError(t *testing.T) {
	failOnAdd := func(_ context.Context, _, name string, args ...string) ([]byte, error) {
		if len(args) >= 2 && args[0] == "worktree" && args[1] == "add" {
			return nil, errors.New("simulated failure")
		}
		return nil, nil
	}
	m, _ := NewGitManager(GitConfig{
		Root: t.TempDir(), RepoDir: t.TempDir(), Run: failOnAdd,
	})
	_, err := m.PathFor(t.Context(), &task.Task{ID: "t", BaseRef: "m"})
	if err == nil || !strings.Contains(err.Error(), "simulated failure") {
		t.Fatalf("want wrapped error, got %v", err)
	}
	// Failure must NOT cache the task (so a retry can succeed).
	if _, ok := m.dirs["t"]; ok {
		t.Fatalf("failed task cached: %v", m.dirs)
	}
}

func TestGit_ReleaseCallsRemoveAndForgets(t *testing.T) {
	rec := &recordingRunner{}
	m, _ := NewGitManager(GitConfig{
		Root: t.TempDir(), RepoDir: t.TempDir(), Run: rec.run,
	})
	tk := &task.Task{ID: "rel", BaseRef: "m"}
	p, err := m.PathFor(t.Context(), tk)
	if err != nil {
		t.Fatal(err)
	}
	// The fake runner didn't actually create the dir; simulate it.
	_ = os.MkdirAll(p, 0o755)

	if err := m.Release(t.Context(), tk.ID); err != nil {
		t.Fatal(err)
	}
	// Directory must be gone.
	if _, err := os.Stat(p); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dir still present")
	}
	// Release is forgotten from the manager too.
	if _, ok := m.dirs[tk.ID]; ok {
		t.Fatalf("still cached")
	}
	// Last call should be worktree remove.
	last := rec.calls()[len(rec.calls())-1]
	if last[1] != "worktree" || last[2] != "remove" || last[3] != "--force" || last[4] != p {
		t.Fatalf("remove call unexpected: %v", last)
	}
}

func TestGit_ReleaseStillWipesDirOnRemoveError(t *testing.T) {
	failRemove := func(ctx context.Context, dir, name string, args ...string) ([]byte, error) {
		if len(args) >= 2 && args[0] == "worktree" && args[1] == "remove" {
			return nil, errors.New("boom")
		}
		return nil, nil
	}
	m, _ := NewGitManager(GitConfig{
		Root: t.TempDir(), RepoDir: t.TempDir(), Run: failRemove,
	})
	tk := &task.Task{ID: "t", BaseRef: "m"}
	p, _ := m.PathFor(t.Context(), tk)
	_ = os.MkdirAll(p, 0o755)

	err := m.Release(t.Context(), tk.ID)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("want surfaced err, got %v", err)
	}
	if _, statErr := os.Stat(p); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("dir NOT wiped after git failure")
	}
}

// --- helpers ----------------------------------------------------------------

type recordingRunner struct {
	mu    sync.Mutex
	log   [][]string // each entry: [name, args...]
}

func (r *recordingRunner) run(_ context.Context, _, name string, args ...string) ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry := append([]string{name}, args...)
	r.log = append(r.log, entry)
	return nil, nil
}

func (r *recordingRunner) calls() [][]string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([][]string, len(r.log))
	for i, e := range r.log {
		cp := make([]string, len(e))
		copy(cp, e)
		out[i] = cp
	}
	return out
}

func sortedKeys(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
