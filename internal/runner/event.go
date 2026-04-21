// Package runner executes an external AI coding CLI (claude code / cursor-agent)
// as a child process, parses its stream-json output, and exposes events plus
// the final assistant text back to the orchestrator.
//
// The package deliberately keeps state to a minimum: one Runner == one CLI
// invocation. Retries, resumes, and queuing are the caller's responsibility.
package runner

import (
	"encoding/json"
	"sync"
	"time"
)

// EventType mirrors the "type" field emitted by claude-code stream-json.
// We enumerate the ones we care about; unknown types are preserved verbatim
// in the Raw field so the caller can still inspect them.
type EventType string

const (
	EventSystem    EventType = "system"
	EventAssistant EventType = "assistant"
	EventUser      EventType = "user"
	EventResult    EventType = "result"
	EventUnknown   EventType = "unknown"
)

// Usage captures token counters from a result or assistant event.
// Field names follow Anthropic's API conventions; missing fields default to 0.
type Usage struct {
	InputTokens              int `json:"input_tokens,omitempty"`
	OutputTokens             int `json:"output_tokens,omitempty"`
	CacheCreationInputTokens int `json:"cache_creation_input_tokens,omitempty"`
	CacheReadInputTokens     int `json:"cache_read_input_tokens,omitempty"`
}

// Total returns the billable token footprint attributed to this usage snapshot.
// Cache-read tokens are billed at a discount in practice; we count them here
// so budgeters can opt to divide if they want cost-accurate metering.
func (u Usage) Total() int {
	return u.InputTokens + u.OutputTokens + u.CacheCreationInputTokens + u.CacheReadInputTokens
}

// Event is the decoded form of a single stream-json line.
// Raw always holds the original JSON bytes so callers can extract fields the
// runner doesn't know about (future-proofing against CLI version drift).
type Event struct {
	Type    EventType
	Subtype string
	Usage   *Usage
	Result  string
	Raw     json.RawMessage
	At      time.Time
}

// Sink receives events as they arrive. Implementations MUST be non-blocking
// or the CLI will stall behind its pipe buffer. If you need to do heavy work
// (DB writes, SSE fan-out), buffer via a channel inside the sink.
type Sink interface {
	OnEvent(Event)
	// OnRaw is called for lines that failed to parse as JSON. This includes
	// CLI debug prints and future event types we don't understand. The raw
	// bytes are NOT a valid JSON object — treat as opaque text.
	OnRaw(line []byte)
}

// SinkFunc adapts a plain function into a Sink. The default OnRaw drops data.
type SinkFunc func(Event)

func (f SinkFunc) OnEvent(e Event) { f(e) }
func (f SinkFunc) OnRaw([]byte)    {}

// MemorySink is a simple recording Sink used in tests and as a building block
// for production sinks that need to buffer the full transcript. All reads and
// writes are mutex-protected — the runner emits events from a dedicated
// goroutine, and observers (dashboards, tests) typically read concurrently.
type MemorySink struct {
	mu     sync.Mutex
	Events []Event
	Raw    [][]byte
}

func (m *MemorySink) OnEvent(e Event) {
	m.mu.Lock()
	m.Events = append(m.Events, e)
	m.mu.Unlock()
}

func (m *MemorySink) OnRaw(line []byte) {
	cp := make([]byte, len(line))
	copy(cp, line)
	m.mu.Lock()
	m.Raw = append(m.Raw, cp)
	m.mu.Unlock()
}

// Snapshot returns a defensive copy of the currently recorded events, safe
// for callers to iterate without holding the sink lock.
func (m *MemorySink) Snapshot() []Event {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Event, len(m.Events))
	copy(out, m.Events)
	return out
}

// FinalAssistantText walks the recorded events in reverse and returns the
// text body of the last assistant message. Returns "" if none was seen.
// Used by the plan/apply parsers to pluck the structured JSON payload.
func (m *MemorySink) FinalAssistantText() string {
	m.mu.Lock()
	events := make([]Event, len(m.Events))
	copy(events, m.Events)
	m.mu.Unlock()
	for i := len(events) - 1; i >= 0; i-- {
		e := events[i]
		if e.Type != EventAssistant {
			continue
		}
		if s := extractAssistantText(e.Raw); s != "" {
			return s
		}
	}
	return ""
}

// assistantMessagePayload matches the shape claude-code emits on assistant
// events: { "message": { "content": [ { "type":"text", "text":"..." } ] } }.
// We're permissive — unknown content types are skipped, not rejected.
type assistantMessagePayload struct {
	Message struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	} `json:"message"`
}

// extractAssistantText concatenates all text segments inside an assistant
// event's message.content array. Returns "" if none found.
func extractAssistantText(raw json.RawMessage) string {
	var p assistantMessagePayload
	if err := json.Unmarshal(raw, &p); err != nil {
		return ""
	}
	var buf []byte
	for _, c := range p.Message.Content {
		if c.Type != "text" {
			continue
		}
		if len(buf) > 0 {
			buf = append(buf, '\n')
		}
		buf = append(buf, c.Text...)
	}
	return string(buf)
}
