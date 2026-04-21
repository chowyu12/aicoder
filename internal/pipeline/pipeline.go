// Package pipeline is the post-apply finalization layer. Once an apply
// phase succeeds, the Task lands in state self_testing; something needs
// to actually run the tests and, on success, create the MR. That
// "something" is this package.
//
// The contract is intentionally minimal:
//
//   - Pipeline.SelfTest turns a checked-out worktree into a TestResult.
//   - Pipeline.CreateMR commits + pushes + opens an MR and returns a URL.
//
// Runner wires a Pipeline to the eventbus: when a task enters
// self_testing or mr_creating, Runner calls the matching Pipeline method
// and translates the result into the correct task.Service transition
// (TestPass / TestFail / MROK).
//
// Keeping Pipeline free of the Service/Bus means:
//
//   - GitPipeline can be unit-tested without a running task.Service
//     (pass fake shell runners and check return values).
//   - Alternate pipelines (e.g. github-pipeline, or a "skip MR, deliver
//     as patch" pipeline) can drop in without touching orchestration.
package pipeline

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/task"
)

// TestResult is what SelfTest returns. Pass=true means "call TestPass";
// Pass=false + Log means "call TestFail with Log as the FailReason".
//
// A non-nil err from SelfTest is treated as Pass=false with Log=err.Error().
// This keeps callers from having to decide whether a test-harness crash
// is "real" failure or "framework" failure — both block the pipeline, so
// both surface as TestFail.
type TestResult struct {
	Pass bool
	Log  string
}

// MRResult is what CreateMR returns. URL is persisted via svc.MROK; an
// empty URL is treated as failure (the Runner will NOT call MROK, and
// the task stays in mr_creating until something else resolves it — a
// janitor, a manual nudge, or a retry).
type MRResult struct {
	URL string
}

// Pipeline is the post-apply contract. Both methods are expected to
// respect ctx cancellation and be safe for concurrent calls across
// different tasks.
type Pipeline interface {
	// SelfTest runs the task's tests in its worktree. Implementations
	// fetch the worktree path via an injected WorktreeProvider (or
	// similar) — this interface deliberately doesn't take a path so
	// alternate strategies (e.g. CI delegation) can use something else.
	SelfTest(ctx context.Context, t *task.Task) (TestResult, error)
	// CreateMR commits, pushes, and opens a merge/pull request. On
	// success, returns the MR URL.
	CreateMR(ctx context.Context, t *task.Task) (MRResult, error)
}

// Runner subscribes to the event bus and dispatches state changes
// to the Pipeline. It owns NO business rules — if the Pipeline says
// "pass", Runner calls TestPass; if it says "fail", Runner calls TestFail.
//
// On shutdown (ctx cancelled), Run drains in-flight pipeline calls with
// a small WaitGroup so logs/metrics land before the process exits.
type Runner struct {
	svc  *task.Service
	bus  *eventbus.Bus
	pipe Pipeline
	log  *slog.Logger

	actor string // actor attached to TestPass/TestFail/MROK calls

	// sub is created at construction time (not inside Run) so callers
	// that submit events immediately after New don't race with the
	// subscribe side. Close it by calling Stop or by cancelling Run's
	// context (whichever comes first).
	sub eventbus.Subscription
}

// Option tweaks a Runner.
type Option func(*Runner)

// WithLogger attaches a structured logger. Default: slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(r *Runner) {
		if l != nil {
			r.log = l
		}
	}
}

// WithActor overrides the default "system:pipeline" actor. Used to
// distinguish audit trails when multiple Runners (e.g. demo vs git)
// share a Service.
func WithActor(a string) Option {
	return func(r *Runner) {
		if a != "" {
			r.actor = a
		}
	}
}

// New constructs a Runner AND immediately registers its bus subscription.
// Doing this here — rather than inside Run — means the caller can submit
// tasks right after New and be sure the Runner's subscription has already
// been wired into the bus's fan-out set. Tests depend on this invariant.
//
// The Pipeline MUST be non-nil; the Service and Bus must be the same
// instances the worker / httpapi use, otherwise events will silently drop.
func New(svc *task.Service, bus *eventbus.Bus, pipe Pipeline, opts ...Option) *Runner {
	r := &Runner{
		svc:   svc,
		bus:   bus,
		pipe:  pipe,
		log:   slog.Default(),
		actor: "system:pipeline",
	}
	for _, o := range opts {
		o(r)
	}
	if bus != nil {
		r.sub = bus.Subscribe(eventbus.Filter{})
	}
	return r
}

// Run drains the subscription registered by New and dispatches pipeline
// work. It returns nil on context cancellation. The subscription is
// closed on exit; calling Run twice on the same Runner is not supported.
func (r *Runner) Run(ctx context.Context) error {
	if r.svc == nil || r.bus == nil || r.pipe == nil {
		return errors.New("pipeline: svc, bus, and Pipeline are required")
	}
	if r.sub == nil {
		return errors.New("pipeline: Runner not subscribed (constructed without bus?)")
	}
	defer r.sub.Close()

	var wg sync.WaitGroup
	defer wg.Wait()

	for {
		select {
		case <-ctx.Done():
			return nil
		case ev, ok := <-r.sub.C():
			if !ok {
				return nil
			}
			// Only react to state-transition events into terminal-ish
			// phases we own. Ignoring everything else keeps the log
			// quiet for the vast majority of bus traffic.
			switch ev.To {
			case task.StateSelfTesting:
				wg.Go(func() {
					r.handleSelfTest(ctx, ev.TaskID)
				})
			case task.StateMRCreating:
				wg.Go(func() {
					r.handleMR(ctx, ev.TaskID)
				})
			}
		}
	}
}

func (r *Runner) handleSelfTest(ctx context.Context, taskID string) {
	tk, err := r.svc.Get(ctx, taskID)
	if err != nil {
		r.log.Warn("pipeline: load task", "task_id", taskID, "err", err)
		return
	}
	// Re-check state: between the event publish and our Get, the task
	// could have been cancelled or rolled back (TestFail → applying).
	// Skipping silently is safer than firing stale transitions.
	if tk.State != task.StateSelfTesting {
		return
	}

	res, err := r.pipe.SelfTest(ctx, tk)
	if err != nil {
		r.log.Warn("pipeline: self test err", "task_id", taskID, "err", err)
		res = TestResult{Pass: false, Log: err.Error()}
	}

	if res.Pass {
		if _, err := r.svc.TestPass(ctx, taskID, r.actor); err != nil {
			r.log.Error("pipeline: TestPass", "task_id", taskID, "err", err)
		}
		return
	}
	if _, err := r.svc.TestFail(ctx, taskID, r.actor, res.Log); err != nil {
		r.log.Error("pipeline: TestFail", "task_id", taskID, "err", err)
	}
}

func (r *Runner) handleMR(ctx context.Context, taskID string) {
	tk, err := r.svc.Get(ctx, taskID)
	if err != nil {
		r.log.Warn("pipeline: load task", "task_id", taskID, "err", err)
		return
	}
	if tk.State != task.StateMRCreating {
		return
	}

	res, err := r.pipe.CreateMR(ctx, tk)
	if err != nil {
		// No failure edge out of mr_creating exists in the state
		// machine. Log + leave the task stuck; an operator can retry
		// via a manual kick (or the Janitor if we later model stuck MRs).
		r.log.Error("pipeline: CreateMR", "task_id", taskID, "err", err)
		return
	}
	if res.URL == "" {
		r.log.Error("pipeline: CreateMR returned empty URL", "task_id", taskID)
		return
	}
	if _, err := r.svc.MROK(ctx, taskID, r.actor, res.URL); err != nil {
		r.log.Error("pipeline: MROK", "task_id", taskID, "err", err)
	}
}
