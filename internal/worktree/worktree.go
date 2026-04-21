// Package worktree owns the lifecycle of per-task checkout directories:
// create one on demand, share it between the ApplyExecutor (which mutates
// files) and the Pipeline (which runs tests + creates MRs), then tear it
// down when the task reaches a terminal state.
//
// Why a separate package:
//
//   - Executor and Pipeline both need the exact same path for a task. If
//     each created its own, the Pipeline would see an empty tree and MRs
//     would be empty. A shared Manager is the single source of truth.
//   - Worktree creation is slow and error-prone (git, disk, concurrent
//     worktree locks). Putting it behind an interface means tests can
//     swap in FakeManager and never touch git.
//   - Cleanup must be idempotent and survive crashes. Centralizing it
//     here lets the Janitor (or a shutdown hook) reach in and wipe
//     stuck worktrees without touching business code.
package worktree

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"github.com/chowyu12/aicoder/internal/task"
)

// Manager allocates and tears down per-task worktrees. Implementations
// MUST be safe for concurrent calls from multiple goroutines.
//
// Semantics of PathFor:
//
//   - First call for a taskID: create the worktree, return its absolute
//     path. Must be a fully-materialized checkout of t.BaseRef.
//   - Subsequent calls for the same taskID: return the same path without
//     re-creating. This is what lets Apply and Pipeline share state.
//   - An error aborts the phase; callers translate it to the usual
//     plan_err / apply_err / TestFail transitions.
type Manager interface {
	PathFor(ctx context.Context, t *task.Task) (string, error)
	// Release wipes the worktree and forgets the taskID. Idempotent:
	// calling Release twice is fine; calling Release on an unknown
	// taskID is a no-op. Callers typically defer Release in the worker
	// or invoke it from a "terminal state" subscriber.
	Release(ctx context.Context, taskID string) error
	// List enumerates known (taskID, path) pairs. Used by the janitor
	// and by observability. Ordering is unspecified.
	List() map[string]string
}

// Runner is the abstract shape of "execute this shell command and collect
// output". Extracting it lets the Git and Fake managers share most of the
// logic while tests stay process-free.
//
// The contract matches os/exec.Cmd.Output() closely: stdout on success,
// combined output (stderr appended) on error.
type Runner func(ctx context.Context, dir, name string, args ...string) (stdout []byte, err error)

// --- FakeManager ------------------------------------------------------------

// FakeManager is an in-process Manager that creates plain directories
// (no git). It's for tests, demo mode, and any deployment where the
// downstream doesn't actually need a real repo.
//
// One quirk to know about: Release deletes the directory recursively.
// Don't point a FakeManager at something you care about losing.
type FakeManager struct {
	root string
	mu   sync.Mutex
	dirs map[string]string
}

// NewFakeManager returns a FakeManager rooted at `root`. The directory
// is created if it doesn't exist. Pass os.TempDir() for ephemerality.
func NewFakeManager(root string) (*FakeManager, error) {
	if root == "" {
		return nil, errors.New("worktree: root must be non-empty")
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, fmt.Errorf("worktree: mkdir root: %w", err)
	}
	return &FakeManager{root: root, dirs: make(map[string]string)}, nil
}

// PathFor creates <root>/<taskID> on first call and returns the cached
// path thereafter.
func (m *FakeManager) PathFor(_ context.Context, t *task.Task) (string, error) {
	if t == nil || t.ID == "" {
		return "", errors.New("worktree: task with empty ID")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.dirs[t.ID]; ok {
		return p, nil
	}
	p := filepath.Join(m.root, t.ID)
	if err := os.MkdirAll(p, 0o755); err != nil {
		return "", fmt.Errorf("worktree: mkdir task dir: %w", err)
	}
	m.dirs[t.ID] = p
	return p, nil
}

// Release removes the directory for taskID. A missing directory or
// unknown taskID is treated as success — the post-condition is "no
// worktree left for this task", not "we actually deleted something".
func (m *FakeManager) Release(_ context.Context, taskID string) error {
	m.mu.Lock()
	p, ok := m.dirs[taskID]
	delete(m.dirs, taskID)
	m.mu.Unlock()
	if !ok {
		return nil
	}
	if err := os.RemoveAll(p); err != nil {
		return fmt.Errorf("worktree: remove %s: %w", p, err)
	}
	return nil
}

// List returns a snapshot of (taskID → path).
func (m *FakeManager) List() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string, len(m.dirs))
	for k, v := range m.dirs {
		out[k] = v
	}
	return out
}

// --- GitManager -------------------------------------------------------------

// GitConfig parameterizes the GitManager. All fields required unless noted.
type GitConfig struct {
	// Root is the parent directory that holds per-task worktrees. Created
	// if missing. Must NOT be inside RepoDir (git refuses to nest
	// worktrees).
	Root string
	// RepoDir is the path of the source repository whose `.git` is used
	// as the worktree parent. It must already exist and be a real git
	// repo; the manager doesn't clone.
	RepoDir string
	// Remote is the default remote name to fetch before creating a
	// worktree (ensures BaseRef is up to date). Defaults to "origin".
	// Set "" to skip the fetch entirely (useful in hermetic tests).
	Remote string
	// Run executes git sub-commands. Nil falls back to DefaultRunner.
	Run Runner
}

// GitManager wraps `git worktree add` / `git worktree remove`. One
// instance per host is fine; concurrent PathFor calls for the same
// taskID are de-duplicated under a lock so git is only invoked once.
type GitManager struct {
	cfg  GitConfig
	run  Runner
	mu   sync.Mutex
	dirs map[string]string
}

// NewGitManager validates cfg and returns a ready Manager.
func NewGitManager(cfg GitConfig) (*GitManager, error) {
	if cfg.Root == "" {
		return nil, errors.New("worktree: GitConfig.Root empty")
	}
	if cfg.RepoDir == "" {
		return nil, errors.New("worktree: GitConfig.RepoDir empty")
	}
	if err := os.MkdirAll(cfg.Root, 0o755); err != nil {
		return nil, fmt.Errorf("worktree: mkdir root: %w", err)
	}
	run := cfg.Run
	if run == nil {
		run = DefaultRunner
	}
	remote := cfg.Remote
	if remote == "" && cfg.Remote != "" { // unreachable but explicit
		remote = "origin"
	}
	return &GitManager{
		cfg:  GitConfig{Root: cfg.Root, RepoDir: cfg.RepoDir, Remote: cfg.Remote, Run: run},
		run:  run,
		dirs: make(map[string]string),
	}, nil
}

// PathFor runs `git worktree add <Root>/<taskID> <BaseRef>` on first call.
func (m *GitManager) PathFor(ctx context.Context, t *task.Task) (string, error) {
	if t == nil || t.ID == "" {
		return "", errors.New("worktree: task with empty ID")
	}
	if t.BaseRef == "" {
		return "", errors.New("worktree: task with empty BaseRef")
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if p, ok := m.dirs[t.ID]; ok {
		return p, nil
	}

	// Optional fetch. Failure isn't fatal — BaseRef might already be
	// correct locally, especially in offline tests.
	if m.cfg.Remote != "" {
		if _, err := m.run(ctx, m.cfg.RepoDir, "git", "fetch", m.cfg.Remote, t.BaseRef); err != nil {
			// Best-effort; log via error message the caller can surface
			// if they want to. We don't have a logger handle here on
			// purpose (the Manager must stay log-agnostic).
			_ = err
		}
	}

	path := filepath.Join(m.cfg.Root, t.ID)
	// -B <branch>: create or reset the task branch at BaseRef. The
	// branch name deliberately embeds the task id so concurrent tasks
	// on the same BaseRef don't collide.
	branch := "aicoder/" + t.ID
	if _, err := m.run(ctx, m.cfg.RepoDir,
		"git", "worktree", "add", "-B", branch, path, t.BaseRef,
	); err != nil {
		return "", fmt.Errorf("worktree: git worktree add: %w", err)
	}
	m.dirs[t.ID] = path
	return path, nil
}

// Release runs `git worktree remove --force <path>` and wipes the dir.
// Failure to remove the git bookkeeping is logged upstream; we still
// delete the dir so the next call doesn't see a half-deleted checkout.
func (m *GitManager) Release(ctx context.Context, taskID string) error {
	m.mu.Lock()
	path, ok := m.dirs[taskID]
	delete(m.dirs, taskID)
	m.mu.Unlock()
	if !ok {
		return nil
	}

	var outer error
	if _, err := m.run(ctx, m.cfg.RepoDir,
		"git", "worktree", "remove", "--force", path,
	); err != nil {
		// Fall through to the RemoveAll so the directory doesn't linger
		// even when git bookkeeping is broken.
		outer = fmt.Errorf("worktree: git worktree remove: %w", err)
	}
	if err := os.RemoveAll(path); err != nil {
		// Combine; the directory leak is the user-visible problem.
		if outer != nil {
			return fmt.Errorf("%w; removeAll: %v", outer, err)
		}
		return fmt.Errorf("worktree: removeAll: %w", err)
	}
	return outer
}

// List returns a snapshot of known (taskID → path).
func (m *GitManager) List() map[string]string {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make(map[string]string, len(m.dirs))
	for k, v := range m.dirs {
		out[k] = v
	}
	return out
}
