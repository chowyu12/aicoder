package guard

import (
	"context"
	"sort"
)

// ChangedFilesGuard enforces the core "apply shall not exceed plan" invariant.
// It compares the actual file list (from `git diff --name-only` in the
// worktree) against Plan.FilesToChange and reports:
//
//   - Files that are NOT declared in the plan (SeverityError, code
//     CHANGED_UNPLANNED). This is the "out of scope" violation that must
//     map to the task state machine's EvtApplyOutOfScope.
//   - Files declared in the plan but NOT touched by apply (SeverityWarn,
//     code CHANGED_MISSING). These are reviewer hints, not blockers —
//     sometimes the AI plans defensively and skips a file at apply time.
//
// Paths are normalized to forward slashes; both inputs are assumed relative
// to the repo root. The caller is responsible for that normalization.
type ChangedFilesGuard struct{}

func (ChangedFilesGuard) Name() string { return "changed_files" }

func (ChangedFilesGuard) Check(_ context.Context, in Input) []Violation {
	// Without a plan we can't check scope — return a warn so reviewers know.
	if in.Plan == nil {
		return []Violation{{
			Code:     "GUARD_SKIPPED",
			Severity: SeverityWarn,
			Message:  "changed_files guard skipped: no plan available",
		}}
	}

	planned := make(map[string]string, len(in.Plan.FilesToChange))
	for _, f := range in.Plan.FilesToChange {
		// "delete" ops are recorded in the plan but git diff reports them
		// too, so keep them in the planned set.
		planned[f.Path] = string(f.Op)
	}

	actual := make(map[string]struct{}, len(in.ChangedFiles))
	for _, p := range in.ChangedFiles {
		actual[p] = struct{}{}
	}

	var v []Violation
	// 1) Unplanned: in actual but not in planned. These block the task.
	var unplanned []string
	for p := range actual {
		if _, ok := planned[p]; !ok {
			unplanned = append(unplanned, p)
		}
	}
	if len(unplanned) > 0 {
		sort.Strings(unplanned)
		v = append(v, Violation{
			Code:     "CHANGED_UNPLANNED",
			Severity: SeverityError,
			Message:  "apply modified files not declared in plan (out of scope)",
			Detail: map[string]any{
				"paths": unplanned,
			},
		})
	}

	// 2) Missing: in planned but not touched. Warn only.
	var missing []string
	for p := range planned {
		if _, ok := actual[p]; !ok {
			missing = append(missing, p)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		v = append(v, Violation{
			Code:     "CHANGED_MISSING",
			Severity: SeverityWarn,
			Message:  "plan declared files that apply did not touch",
			Detail: map[string]any{
				"paths": missing,
			},
		})
	}

	return v
}

// IsOutOfScope is a convenience helper: returns true iff the report contains
// a CHANGED_UNPLANNED error. The task worker uses this to choose between
// EvtApplyOutOfScope (blocking, auto-reject) and plain EvtApplyFail.
func IsOutOfScope(r Report) bool {
	for _, v := range r.Violations {
		if v.Code == "CHANGED_UNPLANNED" {
			return true
		}
	}
	return false
}
