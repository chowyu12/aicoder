package runner

import (
	"errors"
	"sync"
)

// Budget errors. Callers use errors.Is to distinguish failure modes when
// deciding how to transition the task state machine.
var (
	ErrBudgetExceeded = errors.New("runner: budget exceeded")
	ErrNilUsage       = errors.New("runner: nil usage")
)

// Budget caps the token footprint a single CLI invocation may consume.
// It is safe for concurrent calls (the runner only calls Add from one
// goroutine today, but exporting it needs to be safe).
type Budget struct {
	mu                 sync.Mutex
	maxInputTokens     int
	maxOutputTokens    int
	maxTotalTokens     int
	inputTokens        int
	outputTokens       int
	cacheCreateTokens  int
	cacheReadTokens    int
}

// BudgetLimits is the zero-value-safe constructor input.
// A limit of 0 means "unlimited" for that dimension.
type BudgetLimits struct {
	MaxInput  int
	MaxOutput int
	MaxTotal  int
}

// NewBudget returns a budget with the supplied caps.
// Use NewBudget(BudgetLimits{}) to get an unlimited budget (useful in tests).
func NewBudget(l BudgetLimits) *Budget {
	return &Budget{
		maxInputTokens:  l.MaxInput,
		maxOutputTokens: l.MaxOutput,
		maxTotalTokens:  l.MaxTotal,
	}
}

// Add accumulates a usage snapshot and returns ErrBudgetExceeded if any
// configured cap is now breached. The caller is expected to cancel the run
// on error; Add itself does not touch the process.
//
// Note: claude-code emits cumulative usage per message, not deltas. Callers
// that want cumulative accounting should use Set instead of Add.
func (b *Budget) Add(u *Usage) error {
	if u == nil {
		return ErrNilUsage
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inputTokens += u.InputTokens
	b.outputTokens += u.OutputTokens
	b.cacheCreateTokens += u.CacheCreationInputTokens
	b.cacheReadTokens += u.CacheReadInputTokens
	return b.checkLocked()
}

// Set replaces the usage counters (useful when the CLI emits cumulative
// snapshots and we want the latest to be authoritative).
func (b *Budget) Set(u *Usage) error {
	if u == nil {
		return ErrNilUsage
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.inputTokens = u.InputTokens
	b.outputTokens = u.OutputTokens
	b.cacheCreateTokens = u.CacheCreationInputTokens
	b.cacheReadTokens = u.CacheReadInputTokens
	return b.checkLocked()
}

func (b *Budget) checkLocked() error {
	if b.maxInputTokens > 0 && b.inputTokens > b.maxInputTokens {
		return ErrBudgetExceeded
	}
	if b.maxOutputTokens > 0 && b.outputTokens > b.maxOutputTokens {
		return ErrBudgetExceeded
	}
	if b.maxTotalTokens > 0 {
		total := b.inputTokens + b.outputTokens + b.cacheCreateTokens + b.cacheReadTokens
		if total > b.maxTotalTokens {
			return ErrBudgetExceeded
		}
	}
	return nil
}

// Snapshot returns a copy of the current counters for metrics / audit.
func (b *Budget) Snapshot() Usage {
	b.mu.Lock()
	defer b.mu.Unlock()
	return Usage{
		InputTokens:              b.inputTokens,
		OutputTokens:             b.outputTokens,
		CacheCreationInputTokens: b.cacheCreateTokens,
		CacheReadInputTokens:     b.cacheReadTokens,
	}
}
