package runner

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Config describes one CLI invocation.
//
// Design notes:
//   - Prompt is piped via stdin to avoid ARG_MAX limits and shell-escaping
//     hazards. The CLI's "-p -" convention tells claude-code to read stdin.
//   - Env is merged with os.Environ at exec time by the caller; we take it
//     as-is so the caller can decide what to leak/inject.
//   - Deadline is the wall-clock cap for the run. context.WithTimeout is
//     applied internally so the caller doesn't have to.
type Config struct {
	// Bin is the absolute path or PATH-resolvable binary name.
	Bin string
	// Args is passed verbatim after Bin. Do NOT include the prompt here.
	Args []string
	// Prompt is streamed on stdin. Empty means no stdin (CLI may read from tty).
	Prompt string
	// Cwd is the working directory for the child process (typically a git worktree).
	Cwd string
	// Env is the full environment. If nil, inherits os.Environ.
	Env []string
	// Deadline caps the wall-clock runtime. Zero means no deadline.
	Deadline time.Duration
	// GracePeriod is how long we wait after SIGTERM before Go's WaitDelay
	// escalates to SIGKILL. Defaults to 5s.
	GracePeriod time.Duration
}

// Result is the summary returned by Runner.Run.
// Stderr is capped to avoid accidental log explosions; excessive output is
// truncated with a marker so operators can tell it happened.
type Result struct {
	ExitCode int
	// Stderr holds the tail of stderr (capped at stderrTailLimit). The CLI's
	// structured events go on stdout, so stderr is typically just diagnostic
	// noise — but we still want it for post-mortem.
	Stderr string
	// Usage is the final token footprint, sourced from Budget if present or
	// from the last `result` event on the stream.
	Usage Usage
	// DurationMs is total wall-clock time spent in Run.
	DurationMs int64
}

// Errors surfaced by the runner. Callers should errors.Is on these.
var (
	ErrNoBinary    = errors.New("runner: binary not configured")
	ErrCLINonZero  = errors.New("runner: cli exited non-zero")
	ErrCancelled   = errors.New("runner: cancelled")
)

// stderrTailLimit bounds how much stderr we retain in memory. Enough for a
// traceback, not enough to OOM on a chatty CLI.
const stderrTailLimit = 32 << 10

// Run executes the configured CLI exactly once.
//
// Lifecycle:
//  1. Build exec.Cmd with its own process group (Setpgid) so we can kill all
//     descendants atomically.
//  2. Install Cmd.Cancel that sends SIGTERM to the whole pgid on ctx cancel.
//  3. WaitDelay then escalates to SIGKILL if the process hasn't exited.
//  4. Stdout goes through parseStream; stderr is tee'd to a ring buffer.
//  5. On any error we still Wait() so no zombies leak.
func Run(parent context.Context, cfg Config, sink Sink, budget *Budget) (Result, error) {
	if cfg.Bin == "" {
		return Result{}, ErrNoBinary
	}
	if sink == nil {
		return Result{}, errors.New("runner: nil sink")
	}
	grace := cfg.GracePeriod
	if grace <= 0 {
		grace = 5 * time.Second
	}

	ctx, cancelCause := context.WithCancelCause(parent)
	defer cancelCause(nil)

	if cfg.Deadline > 0 {
		var cancelDeadline context.CancelFunc
		ctx, cancelDeadline = context.WithTimeout(ctx, cfg.Deadline)
		defer cancelDeadline()
	}

	start := time.Now()

	cmd := exec.CommandContext(ctx, cfg.Bin, cfg.Args...)
	cmd.Dir = cfg.Cwd
	cmd.Env = cfg.Env

	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		if cmd.Process == nil {
			return nil
		}
		return syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
	}
	cmd.WaitDelay = grace

	if cfg.Prompt != "" {
		cmd.Stdin = strings.NewReader(cfg.Prompt)
	}

	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return Result{}, fmt.Errorf("runner: stdout pipe: %w", err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return Result{}, fmt.Errorf("runner: stderr pipe: %w", err)
	}

	if err := cmd.Start(); err != nil {
		return Result{}, fmt.Errorf("runner: start: %w", err)
	}

	var (
		wg         sync.WaitGroup
		parseErr   error
		stderrTail = newTailBuf(stderrTailLimit)
	)

	// IMPORTANT: per os/exec docs, Wait closes StdoutPipe/StderrPipe, so
	// readers MUST drain before Wait is called. We spawn the reader
	// goroutines, wait for them to hit EOF, THEN call cmd.Wait().
	wg.Go(func() {
		if err := parseStream(ctx, stdout, sink, budget); err != nil {
			parseErr = err
			if errors.Is(err, ErrBudgetExceeded) {
				cancelCause(err)
			}
		}
	})
	wg.Go(func() {
		_, _ = io.Copy(stderrTail, stderr)
	})

	wg.Wait()
	waitErr := cmd.Wait()

	res := Result{
		ExitCode:   cmd.ProcessState.ExitCode(),
		Stderr:     stderrTail.String(),
		DurationMs: time.Since(start).Milliseconds(),
	}
	if budget != nil {
		res.Usage = budget.Snapshot()
	}

	if err := classifyRunError(ctx, waitErr, parseErr); err != nil {
		return res, err
	}
	return res, nil
}

// classifyRunError maps the tangle of ctx + parse + wait errors into a single
// actionable error. Priority (most specific first):
//  1. Parse-time error with an explicit cause (budget, etc).
//  2. Context cancellation with a cause.
//  3. Non-zero exit from the CLI.
func classifyRunError(ctx context.Context, waitErr, parseErr error) error {
	if parseErr != nil && !errors.Is(parseErr, context.Canceled) && !errors.Is(parseErr, context.DeadlineExceeded) {
		return parseErr
	}
	if cause := context.Cause(ctx); cause != nil && cause != context.Canceled && cause != context.DeadlineExceeded {
		return fmt.Errorf("%w: %v", ErrCancelled, cause)
	}
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return fmt.Errorf("%w: deadline exceeded", ErrCancelled)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return fmt.Errorf("%w: %w", ErrCancelled, ctx.Err())
	}
	if waitErr != nil {
		return fmt.Errorf("%w: %v", ErrCLINonZero, waitErr)
	}
	return nil
}

// tailBuf is a concurrent-safe ring-ish buffer that keeps at most `cap` bytes,
// preferring the tail (most recent). When overflow happens, the oldest bytes
// are dropped and a single "... (truncated N bytes) ..." marker is prepended.
type tailBuf struct {
	mu      sync.Mutex
	buf     bytes.Buffer
	cap     int
	dropped int
}

func newTailBuf(capBytes int) *tailBuf { return &tailBuf{cap: capBytes} }

func (t *tailBuf) Write(p []byte) (int, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	n := len(p)
	t.buf.Write(p)
	if overflow := t.buf.Len() - t.cap; overflow > 0 {
		t.dropped += overflow
		t.buf.Next(overflow)
	}
	return n, nil
}

func (t *tailBuf) String() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.dropped == 0 {
		return t.buf.String()
	}
	return fmt.Sprintf("... (truncated %d bytes) ...\n%s", t.dropped, t.buf.String())
}
