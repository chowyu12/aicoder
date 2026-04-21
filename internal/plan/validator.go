package plan

import (
	"errors"
	"fmt"
	"path"
	"strings"
)

// ValidationIssue is one business-rule violation discovered during semantic
// validation. Unlike schema errors, these carry a stable code so downstream
// systems (UI, audit, metrics) can filter on them.
type ValidationIssue struct {
	Code    string
	Message string
}

func (v ValidationIssue) Error() string { return fmt.Sprintf("[%s] %s", v.Code, v.Message) }

// ValidationError aggregates multiple issues. It implements errors.Join
// semantics via Unwrap so errors.Is / errors.As still work on the inner
// issues if needed.
type ValidationError struct {
	Issues []ValidationIssue
}

func (e *ValidationError) Error() string {
	msgs := make([]string, 0, len(e.Issues))
	for _, i := range e.Issues {
		msgs = append(msgs, i.Error())
	}
	return strings.Join(msgs, "; ")
}

func (e *ValidationError) Unwrap() []error {
	out := make([]error, 0, len(e.Issues))
	for _, i := range e.Issues {
		out = append(out, i)
	}
	return out
}

// ValidatePlanSemantics enforces business rules that are awkward to express
// in pure JSON Schema: cross-field invariants, path safety, and internal
// consistency. Schema validation is assumed to have passed already.
func ValidatePlanSemantics(p *Plan) error {
	var issues []ValidationIssue

	seen := make(map[string]struct{}, len(p.FilesToChange))
	for i, f := range p.FilesToChange {
		if _, dup := seen[f.Path]; dup {
			issues = append(issues, ValidationIssue{
				Code:    "FILES_DUPLICATE_PATH",
				Message: fmt.Sprintf("files_to_change[%d]: duplicate path %q", i, f.Path),
			})
		}
		seen[f.Path] = struct{}{}
		if !isSafeRelativePath(f.Path) {
			issues = append(issues, ValidationIssue{
				Code:    "FILES_UNSAFE_PATH",
				Message: fmt.Sprintf("files_to_change[%d]: unsafe path %q (must be clean and relative)", i, f.Path),
			})
		}
	}

	for i, c := range p.ProtoChanges {
		if c.Compat == CompatBreaking && strings.TrimSpace(c.Detail) == "" {
			issues = append(issues, ValidationIssue{
				Code:    "PROTO_BREAKING_WITHOUT_DETAIL",
				Message: fmt.Sprintf("proto_changes[%d]: BREAKING change must include detail", i),
			})
		}
	}

	if p.TaskKind == TaskKindBaseCRUD && len(p.FilesToChange) == 0 {
		issues = append(issues, ValidationIssue{
			Code:    "BASE_CRUD_NO_FILES",
			Message: "task_kind=base_crud requires at least one file change",
		})
	}

	if p.EstimatedTokens.Apply > 0 && p.EstimatedTokens.Plan > p.EstimatedTokens.Apply*4 {
		issues = append(issues, ValidationIssue{
			Code:    "ESTIMATE_SUSPICIOUS",
			Message: "plan tokens > 4x apply tokens — estimate is likely wrong",
		})
	}

	if len(issues) == 0 {
		return nil
	}
	return &ValidationError{Issues: issues}
}

// isSafeRelativePath rejects absolute paths and path-traversal attempts.
// Agents sometimes emit absolute paths when they're confused about the cwd;
// we refuse rather than guess.
func isSafeRelativePath(p string) bool {
	if p == "" {
		return false
	}
	if path.IsAbs(p) {
		return false
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == ".." {
		return false
	}
	if strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
		return false
	}
	return true
}

// IsSchemaViolation is a convenience helper for callers who want to branch
// on error classes without importing the internal sentinels.
func IsSchemaViolation(err error) bool  { return errors.Is(err, ErrSchemaViolation) }
func IsSemanticViolation(err error) bool { return errors.Is(err, ErrSemanticInvalid) }
func IsNoJSON(err error) bool            { return errors.Is(err, ErrNoJSONBlock) }
