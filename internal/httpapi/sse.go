package httpapi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"time"

	"github.com/chowyu12/aicoder/internal/eventbus"
)

// sseHeartbeat is how often we emit a comment frame to keep proxies /
// load balancers from timing the connection out. 15s is safely below
// the 30-60s default idle window most L7 proxies enforce.
const sseHeartbeat = 15 * time.Second

// handleTaskStream tails events for one task ID. Shape matches
// /api/events/stream; only the filter differs.
func (s *Server) handleTaskStream(w http.ResponseWriter, r *http.Request) {
	s.streamSSE(w, r, eventbus.Filter{TaskID: r.PathValue("id")})
}

// handleBusStream tails all events.
func (s *Server) handleBusStream(w http.ResponseWriter, r *http.Request) {
	s.streamSSE(w, r, eventbus.Filter{})
}

// streamSSE is the one place SSE semantics live:
//   - Writes the required SSE headers.
//   - Subscribes on the bus *before* any optional replay step so
//     the client cannot miss an event that fires between ListEvents
//     and Subscribe.
//   - Sends a heartbeat comment every sseHeartbeat.
//   - Exits cleanly when the client disconnects (r.Context() done)
//     or the bus is closed (subscription channel closed).
//
// Output format per message:
//
//	id: <event.ID>
//	event: task_event
//	data: <json-encoded eventDTO>
//	\n
//
// The `id` line lets browsers set Last-Event-ID on reconnect; we don't
// honor it yet (replay from DB on reconnect is the future story).
func (s *Server) streamSSE(w http.ResponseWriter, r *http.Request, filter eventbus.Filter) {
	if s.bus == nil {
		writeError(w, http.StatusNotImplemented, "no_bus", "event bus not configured")
		return
	}

	// SSE requires a flushable response. http.NewResponseController works
	// regardless of whether the ResponseWriter implements http.Flusher
	// directly (it also handles wrapped writers used by middleware).
	rc := http.NewResponseController(w)

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-cache")
	h.Set("Connection", "keep-alive")
	h.Set("X-Accel-Buffering", "no") // disable nginx buffering
	w.WriteHeader(http.StatusOK)
	if err := rc.Flush(); err != nil {
		return // client bailed before we even started
	}

	sub := s.bus.Subscribe(filter)
	defer sub.Close()

	// Subscribing first, then optionally replaying historical events,
	// avoids a lost-message window: events that fire between ListEvents
	// and Subscribe would otherwise go missing. Replay is deliberately
	// best-effort (on error we just keep streaming live data).
	if replay := r.URL.Query().Get("replay"); replay == "1" && filter.TaskID != "" {
		events, err := s.svc.ListEvents(r.Context(), filter.TaskID)
		if err == nil {
			for _, e := range events {
				if !writeSSEEvent(w, rc, e.ID, newEventDTO(e)) {
					return
				}
			}
		}
	}

	tick := time.NewTicker(sseHeartbeat)
	defer tick.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case ev, ok := <-sub.C():
			if !ok {
				return // bus closed
			}
			if !writeSSEEvent(w, rc, ev.ID, newEventDTO(ev)) {
				return
			}
		case <-tick.C:
			// Comment-only frame (starts with ":" — browsers ignore it).
			if _, err := fmt.Fprintf(w, ": ping %d\n\n", time.Now().Unix()); err != nil {
				return
			}
			if err := rc.Flush(); err != nil {
				return
			}
		}
	}
}

// writeSSEEvent emits one event frame and flushes. Returns false when the
// write fails (client gone), telling the caller to stop the loop.
func writeSSEEvent(w http.ResponseWriter, rc *http.ResponseController, id int64, payload any) bool {
	data, err := json.Marshal(payload)
	if err != nil {
		// Marshalling our own DTO shouldn't fail; if it somehow does we
		// drop this frame rather than tear the connection down. The next
		// event will very likely succeed.
		return true
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: task_event\ndata: %s\n\n", id, data); err != nil {
		return false
	}
	return rc.Flush() == nil
}
