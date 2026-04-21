package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"
)

// parseStream reads newline-delimited JSON events from r, decodes them, and
// fans them out to the sink. It is cancellable via ctx; on ctx cancellation
// the function returns ctx.Err() (wrapped with cause when available).
//
// Budget is optional; pass nil to disable per-event budget enforcement.
// On ErrBudgetExceeded the function returns the error AFTER forwarding the
// triggering event, so callers still see why the budget blew up.
//
// streamBufferCap is the per-line upper bound. 16 MiB handles giant tool
// results (entire file dumps, long test logs) without rejecting them.
const streamBufferCap = 16 << 20

func parseStream(ctx context.Context, r io.Reader, sink Sink, budget *Budget) error {
	if sink == nil {
		return errors.New("runner: nil sink")
	}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64<<10), streamBufferCap)

	// Drain the pipe until EOF. We deliberately do NOT abort on ctx.Done():
	// the CLI is being torn down via cmd.Cancel + WaitDelay which will
	// ultimately close stdout for us. Reading to EOF preserves any final
	// events (e.g. a SIGTERM acknowledgement or a final `result`) the CLI
	// prints on its way out.
	for sc.Scan() {
		line := sc.Bytes()
		if len(line) == 0 {
			continue
		}
		evt, ok := decodeEvent(line)
		if !ok {
			cp := make([]byte, len(line))
			copy(cp, line)
			sink.OnRaw(cp)
			continue
		}
		sink.OnEvent(evt)
		if budget != nil && evt.Usage != nil {
			if err := budget.Add(evt.Usage); err != nil {
				return err
			}
		}
	}
	if err := sc.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("runner: stream line exceeded %d bytes: %w", streamBufferCap, err)
		}
		// If ctx was cancelled, surface that — the caller can inspect cause.
		if ctxErr := ctx.Err(); ctxErr != nil {
			if cause := context.Cause(ctx); cause != nil && cause != ctxErr {
				return cause
			}
			return ctxErr
		}
		return fmt.Errorf("runner: read stream: %w", err)
	}
	return nil
}

// eventWire is the minimal wire shape we decode. Everything else stays in Raw.
type eventWire struct {
	Type    string          `json:"type"`
	Subtype string          `json:"subtype,omitempty"`
	Usage   *Usage          `json:"usage,omitempty"`
	Result  string          `json:"result,omitempty"`
	Message json.RawMessage `json:"message,omitempty"`
}

func decodeEvent(line []byte) (Event, bool) {
	var w eventWire
	if err := json.Unmarshal(line, &w); err != nil {
		return Event{}, false
	}
	if w.Type == "" {
		return Event{}, false
	}
	raw := make(json.RawMessage, len(line))
	copy(raw, line)
	return Event{
		Type:    classifyType(w.Type),
		Subtype: w.Subtype,
		Usage:   w.Usage,
		Result:  w.Result,
		Raw:     raw,
		At:      time.Now(),
	}, true
}

func classifyType(t string) EventType {
	switch t {
	case "system":
		return EventSystem
	case "assistant":
		return EventAssistant
	case "user":
		return EventUser
	case "result":
		return EventResult
	default:
		return EventUnknown
	}
}
