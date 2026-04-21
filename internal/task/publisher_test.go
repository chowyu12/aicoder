package task

import (
	"context"
	"sync"
	"testing"
)

// TestService_PublisherReceivesEveryEvent pins down the contract:
// every successful applyEvent produces exactly one publish call, in the
// same order as CAS commits. Submit is two transitions (Create + Enqueue)
// but only Enqueue funnels through applyEvent, so the count should be 1
// for a bare Submit. Each later transition adds one.
func TestService_PublisherReceivesEveryEvent(t *testing.T) {
	store := newTestStore()

	var mu sync.Mutex
	var got []*TaskEvent
	publisher := func(_ context.Context, ev *TaskEvent) {
		mu.Lock()
		defer mu.Unlock()
		got = append(got, ev)
	}

	svc := NewService(store, WithNow(store.Now), WithPublisher(publisher))
	ctx := t.Context()

	tk, err := svc.Submit(ctx, SubmitInput{
		Repo: "r", BaseRef: "main", Kind: "base_crud",
		Title: "t", Prompt: "p", Actor: "user:alice",
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := svc.WorkerPick(ctx, tk.ID, "worker-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.PlanErr(ctx, tk.ID, "worker-1", nil); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(got) != 3 {
		t.Fatalf("publisher calls = %d, want 3", len(got))
	}
	want := []Event{EvtEnqueue, EvtWorkerPick, EvtPlanErr}
	for i, ev := range got {
		if ev.Event != want[i] {
			t.Fatalf("publisher[%d] = %s, want %s", i, ev.Event, want[i])
		}
	}
}

// TestService_PublisherPanicShielded ensures a buggy publisher can't take
// down the service: the CAS result is still returned, the caller sees no
// error, and no publisher exception surfaces.
func TestService_PublisherPanicShielded(t *testing.T) {
	store := newTestStore()
	svc := NewService(store, WithNow(store.Now), WithPublisher(func(context.Context, *TaskEvent) {
		panic("boom")
	}))

	tk, err := svc.Submit(t.Context(), SubmitInput{
		Repo: "r", BaseRef: "main", Prompt: "p", Actor: "user:alice",
	})
	if err != nil {
		t.Fatalf("submit blocked by panic: %v", err)
	}
	if tk.State != StateQueued {
		t.Fatalf("state = %s, want queued", tk.State)
	}
}

// TestService_PublisherSeesFinalRowSnapshot guarantees the publisher reads
// the post-commit event — i.e. the ev argument reflects the state the
// transition just produced, not the prior version.
func TestService_PublisherSeesFinalRowSnapshot(t *testing.T) {
	store := newTestStore()
	var gotEvent *TaskEvent
	svc := NewService(store, WithNow(store.Now), WithPublisher(func(_ context.Context, ev *TaskEvent) {
		gotEvent = ev
	}))

	tk, _ := svc.Submit(t.Context(), SubmitInput{
		Repo: "r", BaseRef: "main", Prompt: "p", Actor: "user:alice",
	})
	// last publisher call should match the last commit: EvtEnqueue, from=created, to=queued
	if gotEvent == nil {
		t.Fatal("publisher never called")
	}
	if gotEvent.From != StateCreated || gotEvent.To != StateQueued {
		t.Fatalf("publisher saw from=%s to=%s", gotEvent.From, gotEvent.To)
	}
	if gotEvent.TaskID != tk.ID {
		t.Fatalf("publisher task id mismatch: got=%s want=%s", gotEvent.TaskID, tk.ID)
	}
}
