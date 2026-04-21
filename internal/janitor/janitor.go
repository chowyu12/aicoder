// Package janitor is the safety net for tasks that a Worker started but
// never finished. In normal operation a Worker heartbeats every few seconds
// while executing plan/apply; if the Worker process crashes, goes network-
// partitioned, or its host is SIGKILLed, those tasks will sit in
// "planning" / "applying" forever without further progress.
//
// Janitor fixes that by periodically scanning those states and failing any
// task whose last heartbeat (or, absent one, last state change) is older
// than the configured timeout. Failing happens through the normal Service
// entrypoints (PlanErr / ApplyErr), which means the state machine and
// event log see the sweep as a first-class actor — not as some raw DB
// surgery.
//
// Tuning rule of thumb:
//
//	timeout  ≈ 3 × worker heartbeat interval
//	interval ≈ timeout / 3
//
// Too tight a timeout produces false positives on slow CLI startups;
// too loose delays recovery after a real Worker crash.
package janitor

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

// Sweeper runs Janitor's scan loop. One Sweeper per cluster is plenty —
// multiple instances are safe (they race on the same Service CAS), but
// they waste cycles.
type Sweeper struct {
	svc      *task.Service
	store    task.Store
	timeout  time.Duration
	interval time.Duration
	batch    int
	now      func() time.Time
	actor    string
	log      *slog.Logger
}

// Option tunes a Sweeper. All have safe defaults so minimal call sites work.
type Option func(*Sweeper)

// WithTimeout sets how stale a heartbeat may get before the task is failed.
// Default: 60 seconds. See package doc for tuning guidance.
func WithTimeout(d time.Duration) Option { return func(s *Sweeper) { s.timeout = d } }

// WithInterval sets the pause between scan rounds in Run. Default: 20s.
func WithInterval(d time.Duration) Option { return func(s *Sweeper) { s.interval = d } }

// WithBatch caps the number of candidates inspected per round. Default: 256.
// Keeps memory bounded on very large stores; stale tasks past this batch
// are picked up on the next tick.
func WithBatch(n int) Option { return func(s *Sweeper) { s.batch = n } }

// WithNow replaces the clock. Tests use this to fast-forward past the
// timeout; production never needs it.
func WithNow(f func() time.Time) Option { return func(s *Sweeper) { s.now = f } }

// WithActor sets the audit-log actor string. Default: "system:janitor".
func WithActor(a string) Option { return func(s *Sweeper) { s.actor = a } }

// WithLogger plugs in a structured logger. Default: slog.Default().
func WithLogger(l *slog.Logger) Option { return func(s *Sweeper) { s.log = l } }

// NewSweeper constructs a Sweeper with sane defaults.
func NewSweeper(svc *task.Service, store task.Store, opts ...Option) *Sweeper {
	s := &Sweeper{
		svc:      svc,
		store:    store,
		timeout:  60 * time.Second,
		interval: 20 * time.Second,
		batch:    256,
		now:      func() time.Time { return time.Now().UTC() },
		actor:    "system:janitor",
		log:      slog.Default(),
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// Run loops until ctx is cancelled. Errors from a single Sweep are logged
// and swallowed — the janitor's job is best-effort, and a transient DB
// error on one round must not take the whole loop down.
func (s *Sweeper) Run(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if n, err := s.Sweep(ctx); err != nil {
			s.log.Warn("janitor sweep error", "err", err)
		} else if n > 0 {
			s.log.Info("janitor swept stale tasks", "count", n)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.interval):
		}
	}
}

// Sweep performs exactly one round and returns the number of tasks it
// transitioned to failed. Useful for tests and for admin "sweep now"
// endpoints; production mostly calls Run.
//
// Idempotency: calling Sweep twice in quick succession is safe — the
// second call will see the newly-failed tasks are already terminal and
// skip them. Any race with a Worker that just completed is resolved by
// the Service's CAS: the late transition is simply discarded as
// ErrIllegalTransition, and the task remains in its real next state.
func (s *Sweeper) Sweep(ctx context.Context) (int, error) {
	// We scan the two states a Worker might be stuck in. Other transient
	// states (revising, self_testing, mr_creating) are driven by different
	// actors and have their own recovery paths; the janitor deliberately
	// doesn't reach into them to avoid double-failing legitimate flows.
	states := []task.TaskState{task.StatePlanning, task.StateApplying}
	candidates, err := s.store.ListByState(ctx, states, s.batch)
	if err != nil {
		return 0, fmt.Errorf("janitor: list: %w", err)
	}

	cutoff := s.now().Add(-s.timeout)
	var swept int
	for _, t := range candidates {
		if !s.isStale(t, cutoff) {
			continue
		}
		if err := s.fail(ctx, t); err != nil {
			// Non-fatal: a race with the Worker finishing is both possible
			// and expected. Log at Debug because it would otherwise spam.
			s.log.Debug("janitor fail skipped", "task_id", t.ID, "err", err)
			continue
		}
		swept++
	}
	return swept, nil
}

// isStale encapsulates the "how long without heartbeat before we bail"
// rule. A task with no heartbeat yet falls back to UpdatedAt — that way a
// task that just picked but never got a heartbeat still has a grace period
// equal to `timeout` from the moment the state changed.
func (s *Sweeper) isStale(t *task.Task, cutoff time.Time) bool {
	var ref time.Time
	if t.HeartbeatAt != nil {
		ref = *t.HeartbeatAt
	} else {
		ref = t.UpdatedAt
	}
	// strictly before cutoff = older than timeout window
	return ref.Before(cutoff)
}

// fail dispatches the right error event for the current state. If the task
// moved on between ListByState and here, Service will reject the transition
// with ErrIllegalTransition and fail returns that error to the caller.
func (s *Sweeper) fail(ctx context.Context, t *task.Task) error {
	reason := s.staleReason(t)
	switch t.State {
	case task.StatePlanning:
		_, err := s.svc.PlanErr(ctx, t.ID, s.actor, reason)
		return err
	case task.StateApplying:
		_, err := s.svc.ApplyErr(ctx, t.ID, s.actor, reason)
		return err
	default:
		return fmt.Errorf("janitor: unexpected state %s", t.State)
	}
}

// staleReason produces a consistent, machine-readable Reason so monitoring
// can filter "what killed this task" without regex gymnastics.
func (s *Sweeper) staleReason(t *task.Task) error {
	var last time.Time
	source := "updated_at"
	if t.HeartbeatAt != nil {
		last = *t.HeartbeatAt
		source = "heartbeat_at"
	} else {
		last = t.UpdatedAt
	}
	age := s.now().Sub(last).Truncate(time.Second)
	return fmt.Errorf("janitor: heartbeat timeout (state=%s, %s=%s, age=%s)",
		t.State, source, last.UTC().Format(time.RFC3339), age)
}
