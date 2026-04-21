// Package eventbus is an in-process pub/sub for task.TaskEvent fan-out.
// Service writes one event per CAS-successful transition; HTTP/SSE and any
// future async consumers subscribe to observe them.
//
// Design choices worth flagging:
//
//   - Publish MUST NOT block. A slow subscriber (e.g. a stalled SSE client)
//     can't be allowed to back-pressure the task Service, so we drop on full
//     buffer and bump a per-subscription counter. Clients that care poll
//     DroppedCount() and can decide to reconnect.
//   - A Subscription's channel is closed exactly once, by Close(). Publishers
//     never close consumer channels (send-after-close would panic).
//   - Filter is evaluated under the bus-wide RLock before trying the send,
//     so irrelevant traffic never reaches subscribers' channels.
//   - The bus has no persistence. Callers that need replay use
//     task.Service.ListEvents() first, then subscribe. "Exactly once" is
//     explicitly not offered; the event log in Store is the source of truth.
package eventbus

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/chowyu12/aicoder/internal/task"
)

// Filter narrows a subscription. Zero-value matches everything.
// More fields may be added (event types, actor regex, etc.) — keep them
// optional so existing call sites never need to change.
type Filter struct {
	// TaskID, when non-empty, limits the subscription to events for that
	// task. Used by the per-task SSE endpoint.
	TaskID string
}

func (f Filter) matches(ev *task.TaskEvent) bool {
	if f.TaskID != "" && ev.TaskID != f.TaskID {
		return false
	}
	return true
}

// Subscription is the consumer handle returned by Bus.Subscribe.
// Clients should range over C() and call Close() on exit.
type Subscription interface {
	// C is the delivery channel. Closed when Close() is called.
	C() <-chan *task.TaskEvent
	// Close releases the subscription; idempotent.
	Close()
	// DroppedCount reports how many events were skipped for this
	// subscription because its channel was full. Callers can decide to
	// reconnect / log / alert.
	DroppedCount() int64
}

type subscription struct {
	ch      chan *task.TaskEvent
	filter  Filter
	dropped atomic.Int64

	closeOnce sync.Once
	closed    chan struct{}

	bus *Bus
}

func (s *subscription) C() <-chan *task.TaskEvent { return s.ch }
func (s *subscription) DroppedCount() int64       { return s.dropped.Load() }

func (s *subscription) Close() {
	s.closeOnce.Do(func() {
		s.bus.remove(s)
		close(s.closed)
		close(s.ch)
	})
}

// Bus is a concurrent, non-blocking fan-out of task.TaskEvent.
type Bus struct {
	mu      sync.RWMutex
	subs    map[*subscription]struct{}
	bufSize int
	log     *slog.Logger
	closed  atomic.Bool
}

// Option tunes a Bus.
type Option func(*Bus)

// WithBufferSize sets the per-subscription channel buffer. Default: 64.
// Larger buffers hide slow consumers longer; smaller ones drop sooner.
func WithBufferSize(n int) Option {
	return func(b *Bus) {
		if n > 0 {
			b.bufSize = n
		}
	}
}

// WithLogger plugs in a structured logger. Default: slog.Default().
func WithLogger(l *slog.Logger) Option {
	return func(b *Bus) {
		if l != nil {
			b.log = l
		}
	}
}

// New returns a ready-to-use Bus.
func New(opts ...Option) *Bus {
	b := &Bus{
		subs:    map[*subscription]struct{}{},
		bufSize: 64,
		log:     slog.Default(),
	}
	for _, o := range opts {
		o(b)
	}
	return b
}

// Subscribe registers a new subscription. Callers MUST Close() when done
// or the bus holds onto the channel forever.
//
// Filter is copied into the subscription; future mutations to the passed
// value don't leak into the bus.
func (b *Bus) Subscribe(f Filter) Subscription {
	sub := &subscription{
		ch:     make(chan *task.TaskEvent, b.bufSize),
		filter: f,
		closed: make(chan struct{}),
		bus:    b,
	}
	b.mu.Lock()
	if !b.closed.Load() {
		b.subs[sub] = struct{}{}
	}
	b.mu.Unlock()
	// If the bus was already closed, return a sub whose ch is immediately
	// closed so the consumer's range exits.
	if b.closed.Load() {
		sub.Close()
	}
	return sub
}

// Publish fans the event out to every matching subscription. Non-blocking:
// if any subscriber's buffer is full, its counter is bumped and the event
// is dropped FOR THAT SUBSCRIBER ONLY. Other subscribers still receive it.
//
// Concurrency: Publish holds the bus RLock for the full duration of its
// sends. That's intentional — remove() takes the write lock, which by Go's
// rwmutex semantics cannot proceed while any RLock is held. So while a
// Publish is in flight, no subscriber can be concurrently closed underneath
// it, and we never risk "send on closed channel". Sends are non-blocking
// (select default), so holding RLock here can't stall remove forever.
//
// ctx is reserved for future tracing/observability hooks; it is not used
// to gate delivery today. The Service already guarantees the event has
// been durably persisted before Publish is called, so cancellation here
// would only delay UI updates, not lose data.
func (b *Bus) Publish(_ context.Context, ev *task.TaskEvent) {
	if ev == nil || b.closed.Load() {
		return
	}
	b.mu.RLock()
	defer b.mu.RUnlock()

	for s := range b.subs {
		if !s.filter.matches(ev) {
			continue
		}
		select {
		case s.ch <- ev:
		default:
			n := s.dropped.Add(1)
			if n == 1 {
				b.log.Info("eventbus: subscriber buffer full, dropping event",
					"filter_task_id", s.filter.TaskID)
			} else {
				b.log.Debug("eventbus: drop", "subscriber_dropped", n)
			}
		}
	}
}

// remove unregisters the subscription from the bus. The write lock here
// is what makes Publish safe: taking WLock waits for in-flight publishers
// to release their RLocks, so by the time remove() returns no goroutine
// is about to send on this subscription's channel.
func (b *Bus) remove(s *subscription) {
	b.mu.Lock()
	delete(b.subs, s)
	b.mu.Unlock()
}

// Close shuts the bus down. After Close returns:
//   - Publish is a no-op.
//   - Existing subscriptions see their channels closed; ranges exit.
//   - New Subscribe() returns an already-closed subscription.
func (b *Bus) Close() {
	if !b.closed.CompareAndSwap(false, true) {
		return
	}
	b.mu.Lock()
	subs := make([]*subscription, 0, len(b.subs))
	for s := range b.subs {
		subs = append(subs, s)
	}
	b.subs = map[*subscription]struct{}{}
	b.mu.Unlock()
	for _, s := range subs {
		s.Close()
	}
}

// PublisherFunc adapts Bus.Publish into the single-function signature that
// task.Service expects via WithPublisher. Using a func value keeps Service
// from importing this package.
func PublisherFunc(b *Bus) func(context.Context, *task.TaskEvent) {
	return b.Publish
}
