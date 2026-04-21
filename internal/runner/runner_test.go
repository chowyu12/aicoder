package runner

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"
	"time"
)

func fakeCLIPath(t *testing.T) string {
	t.Helper()
	if runtime.GOOS == "windows" {
		t.Skip("fake CLI is a bash script; skipping on windows")
	}
	abs, err := filepath.Abs(filepath.Join("testdata", "fake_cli.sh"))
	if err != nil {
		t.Fatalf("abs: %v", err)
	}
	if _, err := os.Stat(abs); err != nil {
		t.Fatalf("fake cli not found: %v", err)
	}
	return abs
}

func TestRunner_HappyPath(t *testing.T) {
	sink := &MemorySink{}
	budget := NewBudget(BudgetLimits{})
	res, err := Run(t.Context(), Config{
		Bin:      fakeCLIPath(t),
		Args:     []string{"ok"},
		Deadline: 10 * time.Second,
	}, sink, budget)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	if res.ExitCode != 0 {
		t.Fatalf("exit code: %d", res.ExitCode)
	}
	if n := len(sink.Events); n != 3 {
		t.Fatalf("events: %d", n)
	}
	if got := sink.FinalAssistantText(); !strings.Contains(got, "summary") {
		t.Fatalf("assistant text: %q", got)
	}
	if res.Usage.InputTokens == 0 {
		t.Fatalf("expected usage to be captured")
	}
}

func TestRunner_DeadlineTerminatesGracefully(t *testing.T) {
	sink := &MemorySink{}
	start := time.Now()
	res, err := Run(t.Context(), Config{
		Bin:         fakeCLIPath(t),
		Args:        []string{"slow", "0.1"},
		Deadline:    500 * time.Millisecond,
		GracePeriod: 2 * time.Second,
	}, sink, nil)

	if !errors.Is(err, ErrCancelled) {
		t.Fatalf("expected cancelled, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("took too long (%v), did SIGTERM fire?", elapsed)
	}
	if res.ExitCode < 0 {
		t.Logf("note: fake CLI was killed by signal (exit %d)", res.ExitCode)
	}
	hasSigterm := false
	subtypes := make([]string, 0, len(sink.Events))
	for _, e := range sink.Events {
		subtypes = append(subtypes, e.Subtype)
		if e.Type == EventSystem && e.Subtype == "sigterm" {
			hasSigterm = true
			break
		}
	}
	if !hasSigterm {
		t.Fatalf("expected SIGTERM to be received gracefully; events=%d subtypes=%v stderr=%q", len(sink.Events), subtypes, res.Stderr)
	}
}

func TestRunner_ContextCancelKillsProcessGroup(t *testing.T) {
	sink := &MemorySink{}
	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		_, err := Run(ctx, Config{
			Bin:         fakeCLIPath(t),
			Args:        []string{"child"},
			GracePeriod: 2 * time.Second,
		}, sink, nil)
		errCh <- err
	}()

	time.Sleep(400 * time.Millisecond)

	var childPID int
	for _, e := range sink.Snapshot() {
		if e.Type == EventSystem && e.Subtype == "child_spawned" {
			var payload struct {
				PID int `json:"pid"`
			}
			_ = json.Unmarshal(e.Raw, &payload)
			childPID = payload.PID
		}
	}
	if childPID == 0 {
		t.Fatal("did not observe child spawn event")
	}

	cancel()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrCancelled) {
			t.Fatalf("expected cancelled, got %v", err)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("runner did not return after cancel")
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if err := syscall.Kill(childPID, 0); err != nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("child pid %d still alive after cancel — pgid kill did not propagate", childPID)
}

func TestRunner_BudgetExceededCancelsRun(t *testing.T) {
	sink := &MemorySink{}
	b := NewBudget(BudgetLimits{MaxInput: 50})

	_, err := Run(t.Context(), Config{
		Bin:         fakeCLIPath(t),
		Args:        []string{"ok"},
		Deadline:    10 * time.Second,
		GracePeriod: 2 * time.Second,
	}, sink, b)

	if !errors.Is(err, ErrBudgetExceeded) {
		t.Fatalf("expected budget exceeded, got %v", err)
	}
}

func TestTailBuf_TruncatesOldestBytes(t *testing.T) {
	tb := newTailBuf(8)
	_, _ = tb.Write([]byte("abcdefghij")) // 10 bytes into cap=8
	out := tb.String()
	if !strings.Contains(out, "truncated") {
		t.Fatalf("expected truncation marker, got %q", out)
	}
	if !strings.HasSuffix(out, "cdefghij") {
		t.Fatalf("tail should be last 8 bytes, got %q", out)
	}
}
