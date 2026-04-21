package task

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strconv"
	"sync/atomic"
	"testing"
	"time"
)

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newFixture(t *testing.T, plan PlanExecutor, apply ApplyExecutor) (*Service, *MemStore, *Worker) {
	t.Helper()
	store := newTestStore()
	n := int64(0)
	svc := NewService(store,
		WithNow(store.Now),
		WithIDGen(func() string {
			v := atomic.AddInt64(&n, 1)
			return "task-" + strconv.FormatInt(v, 10)
		}),
	)
	w := NewWorker("w1", svc, store, plan, apply,
		WithPollInterval(10*time.Millisecond),
		WithHeartbeatInterval(24*time.Hour), // effectively disable in tests
		WithLogger(silentLogger()),
	)
	return svc, store, w
}

func TestWorker_Step_PlanHappyPath(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		return PlanOutcome{
			PlanJSON:  []byte(`{"summary":"done"}`),
			SessionID: "sess-x",
		}, nil
	})
	svc, _, w := newFixture(t, plan, nil)
	tk := mustSubmit(t, svc)

	if !w.Step(t.Context()) {
		t.Fatal("expected step to claim and run plan")
	}

	got, err := svc.Get(t.Context(), tk.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.State != StatePlanReady {
		t.Fatalf("state: %s", got.State)
	}
	if string(got.PlanJSON) != `{"summary":"done"}` {
		t.Fatalf("plan json: %s", got.PlanJSON)
	}
	if got.PlanSessionID != "sess-x" {
		t.Fatalf("session id: %q", got.PlanSessionID)
	}
}

func TestWorker_Step_PlanError(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		return PlanOutcome{}, errors.New("boom")
	})
	svc, _, w := newFixture(t, plan, nil)
	tk := mustSubmit(t, svc)

	w.Step(t.Context())

	got, _ := svc.Get(t.Context(), tk.ID)
	if got.State != StateFailed {
		t.Fatalf("state: %s", got.State)
	}
	if got.FailReason != "boom" {
		t.Fatalf("fail reason: %q", got.FailReason)
	}
}

func TestWorker_Step_PlanPanicRecovered(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		panic("executor exploded")
	})
	svc, _, w := newFixture(t, plan, nil)
	tk := mustSubmit(t, svc)

	w.Step(t.Context())

	got, _ := svc.Get(t.Context(), tk.ID)
	if got.State != StateFailed {
		t.Fatalf("state: %s", got.State)
	}
}

func TestWorker_Step_FullFlow(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		return PlanOutcome{PlanJSON: []byte(`{"summary":"x"}`)}, nil
	})
	apply := ApplyExecutorFunc(func(ctx context.Context, tk *Task) (ApplyOutcome, error) {
		return ApplyOutcome{Status: ApplyOK, ResultJSON: []byte(`{"status":"ok"}`)}, nil
	})
	svc, _, w := newFixture(t, plan, apply)
	ctx := t.Context()
	tk := mustSubmit(t, svc)

	w.Step(ctx) // plan
	got, _ := svc.Get(ctx, tk.ID)
	if got.State != StatePlanReady {
		t.Fatalf("after plan: %s", got.State)
	}
	_, err := svc.Approve(ctx, tk.ID, "user:lead", "ok")
	if err != nil {
		t.Fatal(err)
	}
	w.Step(ctx) // apply
	got, _ = svc.Get(ctx, tk.ID)
	if got.State != StateSelfTesting {
		t.Fatalf("after apply: %s", got.State)
	}
}

func TestWorker_Step_OutOfScopeReturnsToPlanReady(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		return PlanOutcome{PlanJSON: []byte(`{}`)}, nil
	})
	apply := ApplyExecutorFunc(func(ctx context.Context, tk *Task) (ApplyOutcome, error) {
		return ApplyOutcome{Status: ApplyOutOfScope, Reason: "需要改 Session"}, nil
	})
	svc, _, w := newFixture(t, plan, apply)
	ctx := t.Context()
	tk := mustSubmit(t, svc)

	w.Step(ctx)                                        // plan → plan_ready
	_, _ = svc.Approve(ctx, tk.ID, "user:lead", "")
	w.Step(ctx)                                        // apply → plan_ready (out of scope)

	got, _ := svc.Get(ctx, tk.ID)
	if got.State != StatePlanReady {
		t.Fatalf("state: %s", got.State)
	}
}

func TestWorker_Step_ConcurrentWorkersOneClaimsTask(t *testing.T) {
	var wonBy atomic.Int64
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		wonBy.Add(1)
		return PlanOutcome{PlanJSON: []byte(`{}`)}, nil
	})
	svc, store, _ := newFixture(t, plan, nil)
	_ = mustSubmit(t, svc)

	w1 := NewWorker("a", svc, store, plan, nil,
		WithLogger(silentLogger()), WithHeartbeatInterval(24*time.Hour))
	w2 := NewWorker("b", svc, store, plan, nil,
		WithLogger(silentLogger()), WithHeartbeatInterval(24*time.Hour))

	done := make(chan bool, 2)
	go func() { done <- w1.Step(t.Context()) }()
	go func() { done <- w2.Step(t.Context()) }()
	r1, r2 := <-done, <-done
	if r1 == r2 {
		// Both ran, or neither ran — but there was exactly one task queued.
		// Exactly one must have done work; the other must have idled.
		t.Fatalf("expected exactly one worker to do work, got r1=%v r2=%v", r1, r2)
	}
	if wonBy.Load() != 1 {
		t.Fatalf("executor should fire once, fired %d times", wonBy.Load())
	}
}

func TestWorker_Heartbeat_UpdatesOnTick(t *testing.T) {
	block := make(chan struct{})
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		<-block
		return PlanOutcome{PlanJSON: []byte(`{}`)}, nil
	})
	store := newTestStore()
	// Step the store's clock forward on each tick so we can observe HB updates.
	tick := time.Unix(1_700_000_100, 0).UTC()
	store.Now = func() time.Time { return tick }

	svc := NewService(store, WithNow(store.Now), WithIDGen(func() string { return "tk" }))
	w := NewWorker("w1", svc, store, plan, nil,
		WithLogger(silentLogger()),
		WithHeartbeatInterval(15*time.Millisecond),
	)

	tk := mustSubmit(t, svc)

	go w.Step(t.Context())

	deadline := time.Now().Add(500 * time.Millisecond)
	for time.Now().Before(deadline) {
		got, _ := store.Get(t.Context(), tk.ID)
		if got.HeartbeatAt != nil {
			close(block)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	close(block)
	t.Fatal("heartbeat never observed")
}

// Ensure the worker stops cleanly when ctx is cancelled mid-Run (no leaks).
func TestWorker_Run_ExitsOnContextCancel(t *testing.T) {
	plan := PlanExecutorFunc(func(ctx context.Context, tk *Task) (PlanOutcome, error) {
		return PlanOutcome{}, fmt.Errorf("shouldn't be called")
	})
	_, _, w := newFixture(t, plan, nil)

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- w.Run(ctx) }()

	time.Sleep(30 * time.Millisecond)
	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
	case <-time.After(1 * time.Second):
		t.Fatal("worker did not exit on cancel")
	}
}
