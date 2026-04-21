package runner

import (
	"errors"
	"strings"
	"testing"
)

func TestParseStream_HappyPath(t *testing.T) {
	ctx := t.Context()
	data := strings.Join([]string{
		`{"type":"system","subtype":"init","session_id":"s1"}`,
		`{"type":"assistant","message":{"content":[{"type":"text","text":"hello"}]},"usage":{"input_tokens":10,"output_tokens":5}}`,
		`{"type":"result","subtype":"success","result":"ok","usage":{"input_tokens":100,"output_tokens":20}}`,
	}, "\n")

	sink := &MemorySink{}
	if err := parseStream(ctx, strings.NewReader(data), sink, nil); err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got := len(sink.Events); got != 3 {
		t.Fatalf("events: got %d want 3", got)
	}
	if got := sink.FinalAssistantText(); got != "hello" {
		t.Fatalf("assistant text: %q", got)
	}
}

func TestParseStream_NonJSONLineGoesToRaw(t *testing.T) {
	ctx := t.Context()
	data := "debug: starting\n" +
		`{"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}` + "\n"
	sink := &MemorySink{}
	if err := parseStream(ctx, strings.NewReader(data), sink, nil); err != nil {
		t.Fatal(err)
	}
	if len(sink.Raw) != 1 {
		t.Fatalf("raw count: %d", len(sink.Raw))
	}
	if string(sink.Raw[0]) != "debug: starting" {
		t.Fatalf("raw content: %q", sink.Raw[0])
	}
	if len(sink.Events) != 1 {
		t.Fatalf("event count: %d", len(sink.Events))
	}
}

func TestParseStream_BudgetExceeded(t *testing.T) {
	ctx := t.Context()
	data := `{"type":"assistant","message":{"content":[]},"usage":{"input_tokens":100}}` + "\n" +
		`{"type":"assistant","message":{"content":[]},"usage":{"input_tokens":100}}` + "\n"

	sink := &MemorySink{}
	b := NewBudget(BudgetLimits{MaxInput: 150})
	err := parseStream(ctx, strings.NewReader(data), sink, b)
	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected budget error, got %v", err)
	}
	if len(sink.Events) != 2 {
		t.Fatalf("event count before exit: %d", len(sink.Events))
	}
}

func TestExtractAssistantText_Multipart(t *testing.T) {
	raw := []byte(`{"message":{"content":[{"type":"text","text":"part1"},{"type":"tool_use"},{"type":"text","text":"part2"}]}}`)
	got := extractAssistantText(raw)
	if got != "part1\npart2" {
		t.Fatalf("got %q", got)
	}
}
