package task

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// Service is the single writer on top of Store. It serializes every external
// or internal signal through (a) the pure state machine and (b) the store's
// optimistic CAS. Callers should use these methods — never touch Store
// directly — so the audit log stays complete and consistent.
type Service struct {
	store    Store
	now      func() time.Time
	idGen    func() string
	maxRetry int
	// publish, when set, is invoked synchronously with every TaskEvent that
	// was successfully persisted. It is deliberately a bare function rather
	// than a typed "bus" dependency so Service stays free of any eventbus
	// import; the adapter lives in internal/eventbus.
	//
	// Contract on the publisher: MUST NOT block. Service calls it inside
	// the CAS success path; a blocking publisher turns into tail-latency
	// on every user-visible transition. The in-process bus in
	// internal/eventbus satisfies this by dropping on a full per-subscriber
	// buffer.
	publish func(context.Context, *TaskEvent)
}

// ServiceOption tunes optional dependencies for testability.
type ServiceOption func(*Service)

// WithNow replaces the wall clock. Useful for deterministic tests.
func WithNow(f func() time.Time) ServiceOption { return func(s *Service) { s.now = f } }

// WithIDGen replaces the task-id generator.
func WithIDGen(f func() string) ServiceOption { return func(s *Service) { s.idGen = f } }

// WithCASRetry sets how many times a single method will retry on a
// StateVersion mismatch. Zero means "no retry". Default: 3.
func WithCASRetry(n int) ServiceOption { return func(s *Service) { s.maxRetry = n } }

// WithPublisher registers a function that receives every persisted
// TaskEvent immediately after its CAS succeeds. See the `publish` field
// doc for the non-blocking contract. A nil argument is a no-op (useful
// for "unset in tests").
func WithPublisher(p func(context.Context, *TaskEvent)) ServiceOption {
	return func(s *Service) { s.publish = p }
}

// NewService constructs a Service with sensible defaults.
func NewService(store Store, opts ...ServiceOption) *Service {
	s := &Service{
		store:    store,
		now:      time.Now,
		idGen:    defaultIDGen,
		maxRetry: 3,
	}
	for _, o := range opts {
		o(s)
	}
	return s
}

// defaultIDGen builds monotonic IDs suitable for manual scanning.
// In production swap for UUIDv7 or ULID via WithIDGen.
func defaultIDGen() string {
	return fmt.Sprintf("t-%d", time.Now().UnixNano())
}

// SubmitInput bundles all fields accepted from an external caller when
// creating a new task. Anything derived (state, version) is NOT accepted.
type SubmitInput struct {
	Repo     string
	BaseRef  string
	Kind     string
	Title    string
	Prompt   string
	Actor    string
	Metadata map[string]string
}

// Submit creates a new task in "created" state and immediately enqueues it.
// The two-step flow is recorded as two events so the audit log tells a
// complete story.
func (s *Service) Submit(ctx context.Context, in SubmitInput) (*Task, error) {
	if in.Actor == "" {
		return nil, errors.New("task: actor required")
	}
	if in.Prompt == "" {
		return nil, errors.New("task: prompt required")
	}

	created, err := s.store.Create(ctx, &Task{
		ID:       s.idGen(),
		Repo:     in.Repo,
		BaseRef:  in.BaseRef,
		Kind:     in.Kind,
		Title:    in.Title,
		Prompt:   in.Prompt,
		Metadata: in.Metadata,
	})
	if err != nil {
		return nil, err
	}

	enqueued, _, err := s.applyEvent(ctx, created.ID, EvtEnqueue, in.Actor, nil, nil)
	if err != nil {
		return nil, fmt.Errorf("enqueue after create: %w", err)
	}
	return enqueued, nil
}

// Approve marks a plan_ready task approved, which lets a worker pick it up
// for the apply phase. Comments from the reviewer, if any, are recorded in
// the event payload.
func (s *Service) Approve(ctx context.Context, taskID, actor, comments string) (*Task, error) {
	payload := optionalPayload("comments", comments)
	t, _, err := s.applyEvent(ctx, taskID, EvtApprove, actor, payload, nil)
	return t, err
}

// Reject terminates a task from plan_ready with a human reason. Reason is
// required; we want the audit trail to be self-explanatory.
func (s *Service) Reject(ctx context.Context, taskID, actor, reason string) (*Task, error) {
	if reason == "" {
		return nil, errors.New("task: reject reason required")
	}
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	t, _, err := s.applyEvent(ctx, taskID, EvtReject, actor, payload, func(tt *Task) {
		tt.FailReason = reason
	})
	return t, err
}

// Revise sends plan_ready back into revising for another pass with the
// reviewer's comments. Hits ErrRevisionLimit once the cap is reached.
func (s *Service) Revise(ctx context.Context, taskID, actor, comments string) (*Task, error) {
	if comments == "" {
		return nil, errors.New("task: revise requires comments")
	}
	payload, _ := json.Marshal(map[string]string{"comments": comments})
	t, _, err := s.applyEvent(ctx, taskID, EvtRevise, actor, payload, func(tt *Task) {
		tt.Revision++
	})
	if errors.Is(err, ErrRevisionLimit) {
		return nil, err
	}
	return t, err
}

// Cancel terminates any non-terminal task. Safe to call repeatedly from the
// same cancel button — ErrTerminal just means "already done".
func (s *Service) Cancel(ctx context.Context, taskID, actor, reason string) (*Task, error) {
	payload := optionalPayload("reason", reason)
	t, _, err := s.applyEvent(ctx, taskID, EvtCancel, actor, payload, func(tt *Task) {
		if reason != "" {
			tt.FailReason = reason
		}
	})
	return t, err
}

// PlanOK is called by the worker when the plan phase produced a valid,
// schema-compliant plan. planJSON should already be the validated bytes.
func (s *Service) PlanOK(ctx context.Context, taskID, actor string, planJSON []byte, sessionID string) (*Task, error) {
	if len(planJSON) == 0 {
		return nil, errors.New("task: planOK requires plan json")
	}
	t, _, err := s.applyEvent(ctx, taskID, EvtPlanOK, actor, nil, func(tt *Task) {
		tt.PlanJSON = append(tt.PlanJSON[:0:0], planJSON...)
		if sessionID != "" {
			tt.PlanSessionID = sessionID
		}
	})
	return t, err
}

// PlanErr is called when planning failed or produced an unusable output.
func (s *Service) PlanErr(ctx context.Context, taskID, actor string, err error) (*Task, error) {
	reason := "plan failed"
	if err != nil {
		reason = err.Error()
	}
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	t, _, serr := s.applyEvent(ctx, taskID, EvtPlanErr, actor, payload, func(tt *Task) {
		tt.FailReason = reason
	})
	return t, serr
}

// WorkerPick advances either queued → planning or approved → applying.
// The state machine figures out which one is legal based on current state.
func (s *Service) WorkerPick(ctx context.Context, taskID, actor string) (*Task, error) {
	t, _, err := s.applyEvent(ctx, taskID, EvtWorkerPick, actor, nil, func(tt *Task) {
		now := s.now()
		tt.HeartbeatAt = &now
	})
	return t, err
}

// ApplyOK is called when apply succeeded and wrote changes to the worktree.
func (s *Service) ApplyOK(ctx context.Context, taskID, actor string, resultJSON []byte) (*Task, error) {
	t, _, err := s.applyEvent(ctx, taskID, EvtApplyOK, actor, nil, func(tt *Task) {
		tt.ApplyResultJSON = append(tt.ApplyResultJSON[:0:0], resultJSON...)
	})
	return t, err
}

// ApplyOutOfScope pushes a task back to plan_ready because the agent
// discovered that fulfilling the plan required work the plan did not cover.
// This is a feature, not a failure — it is the circuit breaker that
// preserves the review contract.
func (s *Service) ApplyOutOfScope(ctx context.Context, taskID, actor, reason string) (*Task, error) {
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	t, _, err := s.applyEvent(ctx, taskID, EvtApplyOutScope, actor, payload, nil)
	return t, err
}

// ApplyErr sinks the task to failed. Distinct from ApplyOutOfScope on purpose.
func (s *Service) ApplyErr(ctx context.Context, taskID, actor string, err error) (*Task, error) {
	reason := "apply failed"
	if err != nil {
		reason = err.Error()
	}
	payload, _ := json.Marshal(map[string]string{"reason": reason})
	t, _, serr := s.applyEvent(ctx, taskID, EvtApplyErr, actor, payload, func(tt *Task) {
		tt.FailReason = reason
	})
	return t, serr
}

// TestPass/TestFail are surfaced by the self-testing step.
func (s *Service) TestPass(ctx context.Context, taskID, actor string) (*Task, error) {
	t, _, err := s.applyEvent(ctx, taskID, EvtTestPass, actor, nil, nil)
	return t, err
}

func (s *Service) TestFail(ctx context.Context, taskID, actor, log string) (*Task, error) {
	payload := optionalPayload("log", log)
	t, _, err := s.applyEvent(ctx, taskID, EvtTestFail, actor, payload, nil)
	return t, err
}

// MROK marks the task done after a successful MR handoff.
func (s *Service) MROK(ctx context.Context, taskID, actor, mrURL string) (*Task, error) {
	payload := optionalPayload("mr_url", mrURL)
	t, _, err := s.applyEvent(ctx, taskID, EvtMROK, actor, payload, nil)
	return t, err
}

// Get is a pass-through with a narrower return contract.
func (s *Service) Get(ctx context.Context, taskID string) (*Task, error) {
	return s.store.Get(ctx, taskID)
}

// ListEvents is a pass-through used by the UI audit timeline.
func (s *Service) ListEvents(ctx context.Context, taskID string) ([]*TaskEvent, error) {
	return s.store.ListEvents(ctx, taskID)
}

// ListByState is a pass-through used by the management/UI list view.
// Kept on Service (not exposing Store directly) so future authz/metrics
// hooks have a single place to land.
func (s *Service) ListByState(ctx context.Context, states []TaskState, limit int) ([]*Task, error) {
	return s.store.ListByState(ctx, states, limit)
}

// applyEvent is the one place that resolves (state, event) → target state,
// enforces the revision cap, CAS-writes the transition, and retries on
// version contention. All exported methods funnel through it.
func (s *Service) applyEvent(ctx context.Context, id string, evt Event, actor string, payload []byte, mutate func(*Task)) (*Task, *TaskEvent, error) {
	for attempt := 0; attempt <= s.maxRetry; attempt++ {
		cur, err := s.store.Get(ctx, id)
		if err != nil {
			return nil, nil, err
		}

		if evt == EvtRevise && cur.Revision >= MaxRevisions {
			return nil, nil, ErrRevisionLimit
		}

		to, err := Next(cur.State, evt)
		if err != nil {
			return nil, nil, err
		}

		next, ev, err := s.store.Transition(ctx, id, cur.StateVersion, to, evt, actor, payload, mutate)
		if errors.Is(err, ErrStateVersionMismatch) {
			continue
		}
		if err != nil {
			return nil, nil, err
		}
		// Publish AFTER the CAS committed. Ordering matters: a subscriber
		// that reacts by re-reading the task must not see a stale row.
		// Failures from the publisher are swallowed — the transition itself
		// is the source of truth (stored in the event log), the bus is
		// best-effort. Still, we guard against a misbehaving publisher
		// panicking and taking the Service down.
		if s.publish != nil {
			safePublish(ctx, s.publish, ev)
		}
		return next, ev, nil
	}
	return nil, nil, ErrStateVersionMismatch
}

// safePublish invokes the publisher with a panic shield. An exported
// Publish implementation is expected to be non-blocking; a well-behaved
// bus never panics, but external code (e.g. a webhook shim) might, and
// we don't want that to roll back a successful CAS.
func safePublish(ctx context.Context, p func(context.Context, *TaskEvent), ev *TaskEvent) {
	defer func() {
		_ = recover() // intentionally silent; Service has no logger handle.
	}()
	p(ctx, ev)
}

// optionalPayload returns a JSON payload {key: value} or nil when value is
// empty. Keeping payloads nil when there's nothing to say keeps the event
// log lean.
func optionalPayload(key, value string) []byte {
	if value == "" {
		return nil
	}
	b, _ := json.Marshal(map[string]string{key: value})
	return b
}
