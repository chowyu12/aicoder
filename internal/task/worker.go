package task

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// Worker drives tasks through the state machine by shelling out to the
// configured Plan/Apply executors. One Worker processes one task at a time;
// horizontal scale comes from running multiple Workers (each with a unique
// ID) against the same Store.
//
// Concurrency story:
//   - Pick is atomic (via Service.WorkerPick CAS), so two Workers can race
//     on the same queued/approved task and only one wins.
//   - A heartbeat goroutine runs during plan/apply; if the Worker process
//     dies mid-flight, a separate janitor (not in this package) can scan
//     for tasks in planning/applying with stale heartbeats and fail them.
type Worker struct {
	id                string
	svc               *Service
	store             Store
	plan              PlanExecutor
	apply             ApplyExecutor
	pollInterval      time.Duration
	heartbeatInterval time.Duration
	log               *slog.Logger
}

// WorkerOption configures a Worker.
type WorkerOption func(*Worker)

// WithPollInterval controls how long to sleep between empty poll rounds.
// Defaults to 500ms — short enough for snappy local dev, long enough not to
// burn CPU.
func WithPollInterval(d time.Duration) WorkerOption {
	return func(w *Worker) { w.pollInterval = d }
}

// WithHeartbeatInterval controls how often the Worker touches HeartbeatAt
// while an executor runs. Defaults to 5s.
func WithHeartbeatInterval(d time.Duration) WorkerOption {
	return func(w *Worker) { w.heartbeatInterval = d }
}

// WithLogger plugs a structured logger. Defaults to slog.Default().
func WithLogger(l *slog.Logger) WorkerOption {
	return func(w *Worker) { w.log = l }
}

// NewWorker constructs a Worker. id should be unique per process.
func NewWorker(id string, svc *Service, store Store, plan PlanExecutor, apply ApplyExecutor, opts ...WorkerOption) *Worker {
	w := &Worker{
		id:                id,
		svc:               svc,
		store:             store,
		plan:              plan,
		apply:             apply,
		pollInterval:      500 * time.Millisecond,
		heartbeatInterval: 5 * time.Second,
		log:               slog.Default(),
	}
	for _, o := range opts {
		o(w)
	}
	return w
}

// Run loops until ctx is cancelled. Each iteration processes at most one
// plan task and one apply task, then sleeps pollInterval if nothing was
// done. Errors during a single task are logged and swallowed — they do not
// kill the worker.
func (w *Worker) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		did := w.Step(ctx)
		if !did {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(w.pollInterval):
			}
		}
	}
}

// Step executes one unit of work and returns true if anything was done.
// Exposed separately so tests can drive the worker deterministically.
func (w *Worker) Step(ctx context.Context) bool {
	did := false
	if t, err := w.pickNext(ctx, []TaskState{StateQueued, StateRevising}); err == nil && t != nil {
		w.runPlan(ctx, t)
		did = true
	}
	if t, err := w.pickNext(ctx, []TaskState{StateApproved}); err == nil && t != nil {
		w.runApply(ctx, t)
		did = true
	}
	return did
}

// pickNext walks the oldest candidate first and tries to claim it via
// WorkerPick. On CAS loss (another worker grabbed it) we simply move on.
// Returns nil if no pickable task exists right now.
func (w *Worker) pickNext(ctx context.Context, states []TaskState) (*Task, error) {
	candidates, err := w.store.ListByState(ctx, states, 16)
	if err != nil {
		return nil, err
	}
	for _, c := range candidates {
		claimed, err := w.svc.WorkerPick(ctx, c.ID, "system:"+w.id)
		switch {
		case err == nil:
			return claimed, nil
		case errors.Is(err, ErrStateVersionMismatch), errors.Is(err, ErrIllegalTransition):
			// Another worker raced us, or the task moved on. Try the next.
			continue
		default:
			return nil, err
		}
	}
	return nil, nil
}

// runPlan invokes the plan executor, handles heartbeat, and reports the
// outcome via Service. Any panic inside the executor is recovered and
// reported as a plan error (defensive: we never let a user plug-in crash
// the whole worker).
func (w *Worker) runPlan(ctx context.Context, t *Task) {
	stopHB := w.startHeartbeat(ctx, t.ID)
	defer stopHB()

	outcome, err := safeRunPlan(ctx, w.plan, t)
	if err != nil {
		if _, rerr := w.svc.PlanErr(ctx, t.ID, "system:"+w.id, err); rerr != nil {
			w.log.Error("plan_err record failed", "task_id", t.ID, "err", rerr)
		}
		return
	}
	if _, rerr := w.svc.PlanOK(ctx, t.ID, "system:"+w.id, outcome.PlanJSON, outcome.SessionID); rerr != nil {
		w.log.Error("plan_ok record failed", "task_id", t.ID, "err", rerr)
	}
}

// runApply mirrors runPlan but with three logical outcomes: ok, out_of_scope,
// and error. We deliberately report out_of_scope as a successful return from
// the executor (no error) so that errors stay reserved for crashes/timeouts.
func (w *Worker) runApply(ctx context.Context, t *Task) {
	stopHB := w.startHeartbeat(ctx, t.ID)
	defer stopHB()

	outcome, err := safeRunApply(ctx, w.apply, t)
	if err != nil {
		if _, rerr := w.svc.ApplyErr(ctx, t.ID, "system:"+w.id, err); rerr != nil {
			w.log.Error("apply_err record failed", "task_id", t.ID, "err", rerr)
		}
		return
	}
	switch outcome.Status {
	case ApplyOK:
		if _, rerr := w.svc.ApplyOK(ctx, t.ID, "system:"+w.id, outcome.ResultJSON); rerr != nil {
			w.log.Error("apply_ok record failed", "task_id", t.ID, "err", rerr)
		}
	case ApplyOutOfScope:
		reason := outcome.Reason
		if reason == "" {
			reason = "out of plan scope"
		}
		if _, rerr := w.svc.ApplyOutOfScope(ctx, t.ID, "system:"+w.id, reason); rerr != nil {
			w.log.Error("apply_out_of_scope record failed", "task_id", t.ID, "err", rerr)
		}
	default:
		if _, rerr := w.svc.ApplyErr(ctx, t.ID, "system:"+w.id,
			fmt.Errorf("unknown apply status %q", outcome.Status)); rerr != nil {
			w.log.Error("apply_err record failed", "task_id", t.ID, "err", rerr)
		}
	}
}

// safeRunPlan/safeRunApply shield the worker loop from executor panics.
// A panic is surfaced as an error so it gets recorded in the audit log
// rather than crashing the whole orchestrator.
func safeRunPlan(ctx context.Context, p PlanExecutor, t *Task) (outcome PlanOutcome, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("plan executor panic: %v", r)
		}
	}()
	return p.ExecutePlan(ctx, t)
}

func safeRunApply(ctx context.Context, a ApplyExecutor, t *Task) (outcome ApplyOutcome, err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("apply executor panic: %v", r)
		}
	}()
	return a.ExecuteApply(ctx, t)
}

// startHeartbeat launches a background heartbeat goroutine. The returned
// stop() drains the goroutine synchronously so callers can defer it.
func (w *Worker) startHeartbeat(ctx context.Context, taskID string) func() {
	hbCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(w.heartbeatInterval)
		defer ticker.Stop()
		for {
			select {
			case <-hbCtx.Done():
				return
			case now := <-ticker.C:
				if err := w.store.Heartbeat(hbCtx, taskID, now); err != nil {
					w.log.Warn("heartbeat failed", "task_id", taskID, "err", err)
				}
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}
