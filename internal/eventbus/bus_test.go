package eventbus

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

func silentBus(opts ...Option) *Bus {
	return New(append([]Option{
		WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))),
	}, opts...)...)
}

func ev(id int64, taskID string, to task.TaskState) *task.TaskEvent {
	return &task.TaskEvent{
		ID: id, TaskID: taskID, From: task.StateCreated, To: to,
		Event: task.EvtEnqueue, Actor: "test", At: time.Unix(int64(id), 0).UTC(),
	}
}

func TestBus_FanoutDeliversToAllSubscribers(t *testing.T) {
	b := silentBus()
	defer b.Close()

	s1 := b.Subscribe(Filter{})
	defer s1.Close()
	s2 := b.Subscribe(Filter{})
	defer s2.Close()

	want := ev(1, "t-1", task.StateQueued)
	b.Publish(t.Context(), want)

	for _, s := range []Subscription{s1, s2} {
		select {
		case got := <-s.C():
			if got.ID != want.ID || got.TaskID != want.TaskID {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		case <-time.After(time.Second):
			t.Fatalf("subscriber missed event")
		}
	}
}

func TestBus_FilterByTaskID(t *testing.T) {
	b := silentBus()
	defer b.Close()

	onlyOne := b.Subscribe(Filter{TaskID: "t-1"})
	defer onlyOne.Close()
	all := b.Subscribe(Filter{})
	defer all.Close()

	b.Publish(t.Context(), ev(1, "t-1", task.StateQueued))
	b.Publish(t.Context(), ev(2, "t-2", task.StateQueued))

	// onlyOne should get exactly the t-1 event.
	select {
	case got := <-onlyOne.C():
		if got.TaskID != "t-1" {
			t.Fatalf("filter leaked: got %s", got.TaskID)
		}
	case <-time.After(time.Second):
		t.Fatal("filtered sub missed event")
	}
	// Guard: no more events for onlyOne.
	select {
	case unexpected := <-onlyOne.C():
		t.Fatalf("filtered sub got unwanted event: %+v", unexpected)
	case <-time.After(50 * time.Millisecond):
	}

	// all should see both events.
	got := 0
	for range 2 {
		select {
		case <-all.C():
			got++
		case <-time.After(time.Second):
			t.Fatalf("unfiltered sub saw only %d/2 events", got)
		}
	}
}

func TestBus_OverflowDropsPerSubscriber(t *testing.T) {
	// Tiny buffer; a subscriber that never reads. After more publishes
	// than the buffer can hold, DroppedCount must be positive and the
	// buffered delivery count can't exceed the buffer size.
	b := silentBus(WithBufferSize(2))
	defer b.Close()

	sub := b.Subscribe(Filter{})
	defer sub.Close()

	const N = 10
	for i := 1; i <= N; i++ {
		b.Publish(t.Context(), ev(int64(i), "t-1", task.StateQueued))
	}

	if drop := sub.DroppedCount(); drop == 0 {
		t.Fatalf("subscriber never read; expected drops, got 0")
	}
	// Drain whatever is buffered.
	drained := 0
drainLoop:
	for {
		select {
		case <-sub.C():
			drained++
		default:
			break drainLoop
		}
	}
	if drained > 2 {
		t.Fatalf("buffered more than buffer size: drained=%d", drained)
	}
	if int64(drained)+sub.DroppedCount() != N {
		t.Fatalf("drained(%d)+dropped(%d) != N(%d)", drained, sub.DroppedCount(), N)
	}
}

func TestBus_FastAndSlowSubscribersAreIndependent(t *testing.T) {
	// Pacing the publisher to the fast subscriber guarantees it never
	// falls behind; the slow subscriber still drops because it never
	// reads. This nails down "drops are per-subscription".
	b := silentBus(WithBufferSize(1))
	defer b.Close()

	slow := b.Subscribe(Filter{})
	defer slow.Close()
	fast := b.Subscribe(Filter{})
	defer fast.Close()

	const N = 8
	var received atomic.Int64
	done := make(chan struct{})
	go func() {
		for range fast.C() {
			received.Add(1)
			if received.Load() == N {
				close(done)
				return
			}
		}
	}()

	for i := 1; i <= N; i++ {
		b.Publish(t.Context(), ev(int64(i), "t-x", task.StateQueued))
		// Wait until fast has caught up to i before publishing i+1. That
		// way fast's buffer of 1 is always reachable.
		for received.Load() < int64(i) && ctx.Err() == nil {
			time.Sleep(200 * time.Microsecond)
		}
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatalf("fast sub stalled at %d/%d", received.Load(), N)
	}
	if slow.DroppedCount() == 0 {
		t.Fatalf("slow sub should have drops")
	}
}

var ctx = context.Background()

func TestBus_CloseStopsAllSubscribers(t *testing.T) {
	b := silentBus()
	s := b.Subscribe(Filter{})
	defer s.Close()

	b.Close()

	// Channel must be closed; range exits immediately.
	select {
	case _, ok := <-s.C():
		if ok {
			t.Fatal("expected closed channel")
		}
	case <-time.After(time.Second):
		t.Fatal("closed bus didn't close subscriber")
	}

	// Publish after close is a no-op; no panic.
	b.Publish(context.Background(), ev(1, "t-1", task.StateQueued))
}

func TestBus_SubscribeAfterCloseReturnsClosedSub(t *testing.T) {
	b := silentBus()
	b.Close()

	s := b.Subscribe(Filter{})
	select {
	case _, ok := <-s.C():
		if ok {
			t.Fatal("post-close subscribe must yield closed channel")
		}
	case <-time.After(time.Second):
		t.Fatal("post-close subscribe blocked")
	}
}

func TestBus_NilEventNoop(t *testing.T) {
	b := silentBus()
	defer b.Close()
	s := b.Subscribe(Filter{})
	defer s.Close()
	b.Publish(t.Context(), nil)

	select {
	case unexpected := <-s.C():
		t.Fatalf("nil should not deliver: %+v", unexpected)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestBus_ConcurrentPublishAndSubscribe(t *testing.T) {
	// Goal: hammer the bus with concurrent Publish/Subscribe/Close and
	// make sure -race stays quiet and no goroutine leaks.
	b := silentBus(WithBufferSize(8))
	defer b.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	var wg sync.WaitGroup

	// publishers
	for p := range 4 {
		wg.Go(func() {
			i := int64(p * 1000)
			for {
				if ctx.Err() != nil {
					return
				}
				i++
				b.Publish(ctx, ev(i, "t-x", task.StateQueued))
			}
		})
	}

	// churning subscribers: subscribe, read a bit, close.
	for range 10 {
		wg.Go(func() {
			for ctx.Err() == nil {
				s := b.Subscribe(Filter{})
				deadline := time.After(20 * time.Millisecond)
			consume:
				for {
					select {
					case <-s.C():
					case <-deadline:
						break consume
					case <-ctx.Done():
						break consume
					}
				}
				s.Close()
			}
		})
	}

	wg.Wait()
}

func TestPublisherFuncAdapter(t *testing.T) {
	b := silentBus()
	defer b.Close()

	s := b.Subscribe(Filter{})
	defer s.Close()

	publish := PublisherFunc(b)
	publish(t.Context(), ev(42, "t-x", task.StateQueued))

	select {
	case got := <-s.C():
		if got.ID != 42 {
			t.Fatalf("got %d, want 42", got.ID)
		}
	case <-time.After(time.Second):
		t.Fatal("adapter did not publish")
	}
}
