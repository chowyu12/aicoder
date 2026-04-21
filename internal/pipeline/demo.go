package pipeline

import (
	"context"
	"fmt"
	"time"

	"github.com/chowyu12/aicoder/internal/task"
)

// DemoPipeline is the zero-dependency Pipeline used by cmd/server's
// default mode. It sleeps briefly to simulate work and always succeeds,
// returning a synthetic MR URL. It's the code path that used to live
// inline in cmd/server as demoFinalizer; lifting it here lets both
// modes share the same Runner.
//
// DemoPipeline is safe for concurrent use; Delay is read without a
// lock (set it at construction and forget).
type DemoPipeline struct {
	// TestDelay / MRDelay are the simulated durations. Zero disables
	// the sleep entirely — useful for unit tests.
	TestDelay time.Duration
	MRDelay   time.Duration
	// MRURLTemplate is a fmt string with one %s (the task ID). Defaults
	// to "https://example.com/demo/mr/%s" when empty.
	MRURLTemplate string
}

// SelfTest always reports a passing test after TestDelay.
func (p *DemoPipeline) SelfTest(ctx context.Context, _ *task.Task) (TestResult, error) {
	if p.TestDelay > 0 {
		if err := sleepCtx(ctx, p.TestDelay); err != nil {
			return TestResult{}, err
		}
	}
	return TestResult{Pass: true}, nil
}

// CreateMR returns a synthetic MR URL after MRDelay.
func (p *DemoPipeline) CreateMR(ctx context.Context, t *task.Task) (MRResult, error) {
	if p.MRDelay > 0 {
		if err := sleepCtx(ctx, p.MRDelay); err != nil {
			return MRResult{}, err
		}
	}
	tmpl := p.MRURLTemplate
	if tmpl == "" {
		tmpl = "https://example.com/demo/mr/%s"
	}
	return MRResult{URL: fmt.Sprintf(tmpl, t.ID)}, nil
}

// sleepCtx is context.Sleep (since the stdlib doesn't have one) — blocks
// until d elapses or ctx is done. Returning ctx.Err() lets callers
// bubble cancellation up cleanly.
func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
