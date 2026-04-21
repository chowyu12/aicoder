package guard

import (
	"context"
	"path"
	"regexp"
	"strings"
)

// NamingGuard enforces two simple but high-value naming rules from the
// project standards:
//   - Go source filenames use snake_case (no camelCase, no kebab-case).
//   - Proto filenames use snake_case with a .proto suffix.
//
// Both rules target the "create" and "modify" ops. We do not police "delete"
// since the filename is historical and renames are handled separately.
type NamingGuard struct{}

// fileNameCamelRegex matches a Go source file whose base name contains an
// interior uppercase letter after a lowercase letter (classic camelCase).
// We don't use the Go `unicode` category here — ASCII is sufficient and
// generates better error messages.
var fileNameCamelRegex = regexp.MustCompile(`[a-z][A-Z]`)

// fileNameKebabRegex matches a Go source file whose base name contains a
// hyphen. The project rule is that files use snake_case; hyphens only allow
// for directory names (repo root, services).
var fileNameKebabRegex = regexp.MustCompile(`-`)

func (NamingGuard) Name() string { return "naming" }

func (NamingGuard) Check(_ context.Context, in Input) []Violation {
	if in.Plan == nil {
		return nil
	}
	var v []Violation
	for i, f := range in.Plan.FilesToChange {
		if f.Op == "delete" {
			continue
		}
		if reason := violates(f.Path); reason != "" {
			v = append(v, Violation{
				Code:     "NAMING_BAD_FILENAME",
				Severity: SeverityError,
				Message:  "filename violates snake_case rule: " + reason,
				Detail: map[string]any{
					"index": i,
					"path":  f.Path,
				},
			})
		}
	}
	return v
}

// violates returns a non-empty reason string when the path's basename fails
// the project rules, or "" if it passes. Non-Go/non-proto files are exempt
// (we don't have a universal rule for them yet).
func violates(p string) string {
	base := path.Base(p)
	ext := path.Ext(base)
	stem := strings.TrimSuffix(base, ext)

	switch ext {
	case ".go", ".proto":
		// fall through
	default:
		return ""
	}

	if stem == "" {
		return "empty filename stem"
	}
	if fileNameCamelRegex.MatchString(stem) {
		return "contains camelCase"
	}
	if fileNameKebabRegex.MatchString(stem) {
		return "contains '-'; use '_' instead"
	}
	return ""
}
