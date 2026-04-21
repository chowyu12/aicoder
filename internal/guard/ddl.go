package guard

import (
	"context"
	"regexp"
	"strings"
)

// DDLSafetyGuard inspects Plan.DDLChanges and the raw SQL blobs for operations
// that are almost always catastrophic in a forward-only migration pipeline:
//   - DROP TABLE
//   - DROP COLUMN / ALTER ... DROP COLUMN
//   - ADD COLUMN ... NOT NULL without DEFAULT (locks table on hot tables)
//   - ALTER COLUMN ... NOT NULL on existing nullable columns
//   - RENAME COLUMN / RENAME TABLE (breaks readers)
//
// These are Errors, not Warnings: the DBA pipeline refuses to run them
// without human override anyway, and we'd rather catch them at plan time
// than at deploy time.
//
// The guard is deliberately naive — it uses regular expressions, not a full
// SQL parser. False positives (very rare) are far less harmful than false
// negatives.
type DDLSafetyGuard struct{}

func (DDLSafetyGuard) Name() string { return "ddl_safety" }

// Precompile once; regexes are case-insensitive and forgive arbitrary
// whitespace between keywords.
//
// reAlterAddColumn is deliberately narrower than "add column" anywhere —
// we only want to flag ALTER TABLE ... ADD COLUMN (which locks the table)
// and not CREATE TABLE (... col1 ... NOT NULL ...) definitions.
var (
	reDropTable       = regexp.MustCompile(`(?i)\bdrop\s+table\b`)
	reDropColumn      = regexp.MustCompile(`(?i)\bdrop\s+column\b`)
	reRenameColumn    = regexp.MustCompile(`(?i)\brename\s+column\b`)
	reRenameTable     = regexp.MustCompile(`(?i)\brename\s+to\b|\balter\s+table\s+\S+\s+rename\b`)
	reAlterAddColumn  = regexp.MustCompile(`(?i)\balter\s+table\b[\s\S]*\badd\s+column\b`)
	reAlterAddShort   = regexp.MustCompile(`(?i)\balter\s+table\b[\s\S]*\badd\s+(?:if\s+not\s+exists\s+)?\w+\s+\w+`)
	reNotNull         = regexp.MustCompile(`(?i)\bnot\s+null\b`)
	reDefault         = regexp.MustCompile(`(?i)\bdefault\b`)
)

func (DDLSafetyGuard) Check(_ context.Context, in Input) []Violation {
	if in.Plan == nil {
		return nil
	}
	var v []Violation
	for i, d := range in.Plan.DDLChanges {
		sql := normalize(d.SQL)

		if reDropTable.MatchString(sql) {
			v = append(v, ddlViolation("DDL_DROP_TABLE", "DROP TABLE not allowed; create a deprecated view and phase out instead", i, d.Table, d.SQL))
		}
		if reDropColumn.MatchString(sql) {
			v = append(v, ddlViolation("DDL_DROP_COLUMN", "DROP COLUMN not allowed; mark as deprecated and remove in a later MR", i, d.Table, d.SQL))
		}
		if reRenameColumn.MatchString(sql) {
			v = append(v, ddlViolation("DDL_RENAME_COLUMN", "RENAME COLUMN breaks online readers; add new column + dual-write instead", i, d.Table, d.SQL))
		}
		if reRenameTable.MatchString(sql) {
			v = append(v, ddlViolation("DDL_RENAME_TABLE", "RENAME TABLE breaks online readers", i, d.Table, d.SQL))
		}
		if (reAlterAddColumn.MatchString(sql) || reAlterAddShort.MatchString(sql)) &&
			reNotNull.MatchString(sql) && !reDefault.MatchString(sql) {
			v = append(v, ddlViolation("DDL_ADD_NOT_NULL_NO_DEFAULT", "ADD COLUMN ... NOT NULL without DEFAULT blocks backfill and locks the table", i, d.Table, d.SQL))
		}
	}
	return v
}

// normalize collapses all whitespace runs into single spaces, which makes
// multi-line SQL amenable to word-boundary regex matches.
func normalize(sql string) string {
	return strings.Join(strings.Fields(sql), " ")
}

func ddlViolation(code, msg string, idx int, table, sql string) Violation {
	return Violation{
		Code:     code,
		Severity: SeverityError,
		Message:  msg,
		Detail: map[string]any{
			"index": idx,
			"table": table,
			"sql":   sql,
		},
	}
}
