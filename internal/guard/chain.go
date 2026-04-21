package guard

import "context"

// Chain runs a sequence of Guards and aggregates their Violations.
//
// Behaviours worth being explicit about:
//   - Guards run in registration order. They are INDEPENDENT: a Blocked
//     verdict from guard N does NOT skip guard N+1. We always run the whole
//     suite so reviewers see the complete picture in one round.
//   - Guards run serially by default — most guards are fast and the output
//     ordering makes debugging straightforward. If a future guard needs to
//     run external commands slowly, wrap it in a parallelizing decorator.
//   - Panics inside a Guard are NOT recovered here; put that concern at the
//     orchestrator boundary (executor / worker) where it belongs.
type Chain struct {
	guards []Guard
}

// NewChain creates a Chain. Pass Guards in the order you want them executed
// and reported.
func NewChain(guards ...Guard) *Chain {
	cp := make([]Guard, len(guards))
	copy(cp, guards)
	return &Chain{guards: cp}
}

// Append returns a new Chain with extra guards appended. Useful for building
// phase-specific chains on top of a shared base (e.g. "common + plan", or
// "common + apply").
func (c *Chain) Append(extras ...Guard) *Chain {
	merged := make([]Guard, 0, len(c.guards)+len(extras))
	merged = append(merged, c.guards...)
	merged = append(merged, extras...)
	return &Chain{guards: merged}
}

// Guards returns the guards in order (read-only copy).
func (c *Chain) Guards() []Guard {
	cp := make([]Guard, len(c.guards))
	copy(cp, c.guards)
	return cp
}

// Run executes every Guard against Input and returns the aggregated Report.
// Callers decide what to do based on Report.Blocked().
func (c *Chain) Run(ctx context.Context, in Input) Report {
	var all []Violation
	for _, g := range c.guards {
		if err := ctx.Err(); err != nil {
			all = append(all, Violation{
				Code:     "GUARD_CANCELLED",
				Severity: SeverityError,
				Message:  "guard chain cancelled: " + err.Error(),
				Detail:   map[string]any{"guard": g.Name()},
			})
			break
		}
		if v := g.Check(ctx, in); len(v) > 0 {
			all = append(all, v...)
		}
	}
	return Report{Violations: all}
}
