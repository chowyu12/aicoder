package task

import (
	"errors"
	"strconv"
	"testing"
	"time"
)

func newTestSvc(t *testing.T) (*Service, *MemStore) {
	t.Helper()
	store := newTestStore()
	n := 0
	svc := NewService(store,
		WithNow(store.Now),
		WithIDGen(func() string {
			n++
			return "task-" + strconv.Itoa(n)
		}),
	)
	return svc, store
}

func mustSubmit(t *testing.T, s *Service) *Task {
	t.Helper()
	tk, err := s.Submit(t.Context(), SubmitInput{
		Repo:    "devops-service",
		BaseRef: "master",
		Kind:    "base_crud",
		Title:   "add contract_archive",
		Prompt:  "please add a CRUD for contract_archive",
		Actor:   "user:alice",
	})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	return tk
}

func TestService_Submit_CreatesAndEnqueues(t *testing.T) {
	svc, _ := newTestSvc(t)
	tk := mustSubmit(t, svc)
	if tk.State != StateQueued {
		t.Fatalf("state: %s", tk.State)
	}
	if tk.ID != "task-1" {
		t.Fatalf("id: %s", tk.ID)
	}
	events, _ := svc.ListEvents(t.Context(), tk.ID)
	if len(events) != 1 || events[0].Event != EvtEnqueue {
		t.Fatalf("events: %+v", events)
	}
}

func TestService_FullHappyPath(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)

	tk, err := svc.WorkerPick(ctx, tk.ID, "system:worker-1")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StatePlanning {
		t.Fatalf("state: %s", tk.State)
	}

	tk, err = svc.PlanOK(ctx, tk.ID, "system:worker-1", []byte(`{"summary":"ok"}`), "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StatePlanReady {
		t.Fatalf("state: %s", tk.State)
	}
	if string(tk.PlanJSON) != `{"summary":"ok"}` {
		t.Fatalf("plan json missing")
	}

	tk, err = svc.Approve(ctx, tk.ID, "user:lead", "LGTM")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StateApproved {
		t.Fatalf("state: %s", tk.State)
	}

	tk, _ = svc.WorkerPick(ctx, tk.ID, "system:worker-1")
	if tk.State != StateApplying {
		t.Fatalf("state: %s", tk.State)
	}

	tk, _ = svc.ApplyOK(ctx, tk.ID, "system:worker-1", []byte(`{"status":"ok"}`))
	if tk.State != StateSelfTesting {
		t.Fatalf("state: %s", tk.State)
	}

	tk, _ = svc.TestPass(ctx, tk.ID, "system:worker-1")
	if tk.State != StateMRCreating {
		t.Fatalf("state: %s", tk.State)
	}

	tk, _ = svc.MROK(ctx, tk.ID, "system:worker-1", "https://gitlab/.../mr/1")
	if tk.State != StateDone {
		t.Fatalf("state: %s", tk.State)
	}
}

func TestService_Reject_Terminates(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, _ = svc.PlanOK(ctx, tk.ID, "w", []byte(`{}`), "")
	tk, err := svc.Reject(ctx, tk.ID, "user:lead", "方案不合理")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StateRejected {
		t.Fatalf("state: %s", tk.State)
	}
	if tk.FailReason != "方案不合理" {
		t.Fatalf("fail reason: %q", tk.FailReason)
	}
}

func TestService_Reject_RequiresReason(t *testing.T) {
	svc, _ := newTestSvc(t)
	tk := mustSubmit(t, svc)
	if _, err := svc.Reject(t.Context(), tk.ID, "u", ""); err == nil {
		t.Fatalf("empty reason should fail")
	}
}

func TestService_Revise_IncrementsAndCaps(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, _ = svc.PlanOK(ctx, tk.ID, "w", []byte(`{}`), "s")

	for i := 1; i <= MaxRevisions; i++ {
		var err error
		tk, err = svc.Revise(ctx, tk.ID, "u", "fix")
		if err != nil {
			t.Fatalf("revise %d: %v", i, err)
		}
		if tk.Revision != i {
			t.Fatalf("revision count: got %d want %d", tk.Revision, i)
		}
		tk, err = svc.PlanOK(ctx, tk.ID, "w", []byte(`{}`), "s")
		if err != nil {
			t.Fatalf("plan_ok after revise %d: %v", i, err)
		}
	}

	_, err := svc.Revise(ctx, tk.ID, "u", "once more")
	if !errors.Is(err, ErrRevisionLimit) {
		t.Fatalf("expected revision limit, got %v", err)
	}
}

func TestService_Cancel_FromMostStates(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")

	tk, err := svc.Cancel(ctx, tk.ID, "user:admin", "change of plans")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StateCancelled {
		t.Fatalf("state: %s", tk.State)
	}
	if tk.FailReason != "change of plans" {
		t.Fatalf("fail reason: %q", tk.FailReason)
	}

	_, err = svc.Cancel(ctx, tk.ID, "user:admin", "again")
	if !errors.Is(err, ErrTerminal) {
		t.Fatalf("cancel on terminal should fail with ErrTerminal, got %v", err)
	}
}

func TestService_ApplyOutOfScope_ReturnsToPlanReady(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, _ = svc.PlanOK(ctx, tk.ID, "w", []byte(`{}`), "s")
	tk, _ = svc.Approve(ctx, tk.ID, "u", "")
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, err := svc.ApplyOutOfScope(ctx, tk.ID, "w", "需要改 Session struct")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StatePlanReady {
		t.Fatalf("state: %s", tk.State)
	}
}

func TestService_TestFail_LoopsBackToApplying(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc)
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, _ = svc.PlanOK(ctx, tk.ID, "w", []byte(`{}`), "")
	tk, _ = svc.Approve(ctx, tk.ID, "u", "")
	tk, _ = svc.WorkerPick(ctx, tk.ID, "w")
	tk, _ = svc.ApplyOK(ctx, tk.ID, "w", []byte(`{"status":"ok"}`))
	tk, err := svc.TestFail(ctx, tk.ID, "w", "TestX: FAIL")
	if err != nil {
		t.Fatal(err)
	}
	if tk.State != StateApplying {
		t.Fatalf("state: %s", tk.State)
	}
}

func TestService_IllegalTransitionRejected(t *testing.T) {
	svc, _ := newTestSvc(t)
	ctx := t.Context()
	tk := mustSubmit(t, svc) // state=queued

	_, err := svc.Approve(ctx, tk.ID, "u", "")
	if !errors.Is(err, ErrIllegalTransition) {
		t.Fatalf("approve from queued should be illegal, got %v", err)
	}
}

func TestService_HeartbeatOnWorkerPick(t *testing.T) {
	store := newTestStore()
	tick := time.Unix(1_700_000_500, 0).UTC()
	svc := NewService(store, WithNow(func() time.Time { return tick }), WithIDGen(func() string { return "t1" }))
	tk := mustSubmit(t, svc)
	got, err := svc.WorkerPick(t.Context(), tk.ID, "w")
	if err != nil {
		t.Fatal(err)
	}
	if got.HeartbeatAt == nil || !got.HeartbeatAt.Equal(tick) {
		t.Fatalf("heartbeat not set: %v", got.HeartbeatAt)
	}
}
