package guard

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/chowyu12/aicoder/internal/plan"
)

// makeMinPlan returns a plan that passes validation at the guard level
// (guards don't re-validate the schema). The callers tweak FilesToChange /
// DDLChanges / ProtoChanges per test.
func makeMinPlan() *plan.Plan {
	return &plan.Plan{
		Summary:  "guard test plan",
		TaskKind: plan.TaskKindBaseCRUD,
		FilesToChange: []plan.FileChange{
			{Path: "internal/logic/create_foo_logic.go", Op: plan.FileOpCreate, Reason: "new", EstLoc: 10},
		},
	}
}

// --- Chain / Report basics ---------------------------------------------------

func TestReport_BlockedAndErrors(t *testing.T) {
	r := Report{
		Violations: []Violation{
			{Code: "W1", Severity: SeverityWarn},
			{Code: "E1", Severity: SeverityError},
			{Code: "W2", Severity: SeverityWarn},
		},
	}
	if !r.Blocked() {
		t.Fatal("expected Blocked=true")
	}
	errs := r.Errors()
	if len(errs) != 1 || errs[0].Code != "E1" {
		t.Fatalf("Errors() = %+v", errs)
	}
}

func TestReport_MarshalJSON_Empty(t *testing.T) {
	r := Report{}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Blocked    bool        `json:"blocked"`
		Violations []Violation `json:"violations"`
	}
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.Blocked {
		t.Fatal("empty report should not be blocked")
	}
	if got.Violations == nil {
		t.Fatal("violations should be [] not null")
	}
}

func TestChain_RunsGuardsInOrderAndAggregates(t *testing.T) {
	var order []string
	g1 := GuardFunc{N: "g1", F: func(_ context.Context, _ Input) []Violation {
		order = append(order, "g1")
		return []Violation{{Code: "E", Severity: SeverityError, Message: "from g1"}}
	}}
	g2 := GuardFunc{N: "g2", F: func(_ context.Context, _ Input) []Violation {
		order = append(order, "g2")
		return []Violation{{Code: "W", Severity: SeverityWarn, Message: "from g2"}}
	}}

	rep := NewChain(g1, g2).Run(context.Background(), Input{})
	if got, want := strings.Join(order, ","), "g1,g2"; got != want {
		t.Fatalf("run order = %q, want %q", got, want)
	}
	if len(rep.Violations) != 2 {
		t.Fatalf("got %d violations, want 2", len(rep.Violations))
	}
	if !rep.Blocked() {
		t.Fatal("blocked should be true")
	}
}

func TestChain_StopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var invoked int
	g := GuardFunc{N: "g", F: func(_ context.Context, _ Input) []Violation {
		invoked++
		return nil
	}}
	rep := NewChain(g, g, g).Run(ctx, Input{})
	if invoked != 0 {
		t.Fatalf("guards should not run when ctx pre-cancelled, got %d", invoked)
	}
	if !rep.Blocked() {
		t.Fatal("cancelled chain should be blocked")
	}
	if rep.Violations[0].Code != "GUARD_CANCELLED" {
		t.Fatalf("expected GUARD_CANCELLED, got %s", rep.Violations[0].Code)
	}
}

func TestChain_AppendIsImmutable(t *testing.T) {
	base := NewChain(GuardFunc{N: "a"})
	extended := base.Append(GuardFunc{N: "b"})
	if len(base.Guards()) != 1 {
		t.Fatal("Append should not mutate the receiver")
	}
	if len(extended.Guards()) != 2 {
		t.Fatal("Append should return chain with +1 guard")
	}
}

// --- NamingGuard -------------------------------------------------------------

func TestNamingGuard_AcceptsSnakeCase(t *testing.T) {
	p := makeMinPlan()
	p.FilesToChange = []plan.FileChange{
		{Path: "internal/logic/create_foo_logic.go", Op: plan.FileOpCreate},
		{Path: "app/contracts/contract_archive.proto", Op: plan.FileOpModify},
	}
	if v := (NamingGuard{}).Check(context.Background(), Input{Plan: p}); len(v) != 0 {
		t.Fatalf("expected no violations, got %+v", v)
	}
}

func TestNamingGuard_RejectsCamelAndKebab(t *testing.T) {
	p := makeMinPlan()
	p.FilesToChange = []plan.FileChange{
		{Path: "internal/logic/createFooLogic.go", Op: plan.FileOpCreate},  // camel
		{Path: "internal/logic/create-foo-logic.go", Op: plan.FileOpCreate}, // kebab
	}
	v := (NamingGuard{}).Check(context.Background(), Input{Plan: p})
	if len(v) != 2 {
		t.Fatalf("expected 2 violations, got %d: %+v", len(v), v)
	}
	for _, vv := range v {
		if vv.Severity != SeverityError || vv.Code != "NAMING_BAD_FILENAME" {
			t.Fatalf("unexpected violation: %+v", vv)
		}
	}
}

func TestNamingGuard_IgnoresNonGoNonProto(t *testing.T) {
	p := makeMinPlan()
	p.FilesToChange = []plan.FileChange{
		{Path: "deploy/DeployScript.sh", Op: plan.FileOpCreate}, // not .go/.proto
	}
	if v := (NamingGuard{}).Check(context.Background(), Input{Plan: p}); len(v) != 0 {
		t.Fatalf("non-go/proto should be ignored, got %+v", v)
	}
}

func TestNamingGuard_IgnoresDeleteOp(t *testing.T) {
	p := makeMinPlan()
	p.FilesToChange = []plan.FileChange{
		// even with camelCase this should pass because op is delete
		{Path: "internal/oldBadName.go", Op: plan.FileOpDelete},
	}
	if v := (NamingGuard{}).Check(context.Background(), Input{Plan: p}); len(v) != 0 {
		t.Fatalf("delete op should be ignored, got %+v", v)
	}
}

// --- DDLSafetyGuard ---------------------------------------------------------

func TestDDLSafetyGuard_FlagsDangerousPatterns(t *testing.T) {
	cases := []struct {
		name string
		sql  string
		code string
	}{
		{"drop_table", "DROP TABLE user_events;", "DDL_DROP_TABLE"},
		{"drop_table_lower", "drop\ttable\nuser_events;", "DDL_DROP_TABLE"},
		{"drop_column", "ALTER TABLE users DROP COLUMN nickname;", "DDL_DROP_COLUMN"},
		{"rename_column", "ALTER TABLE users RENAME COLUMN nick TO nickname;", "DDL_RENAME_COLUMN"},
		{"rename_table", "ALTER TABLE users RENAME TO people;", "DDL_RENAME_TABLE"},
		{
			"add_not_null_no_default",
			"ALTER TABLE users ADD COLUMN level INT NOT NULL;",
			"DDL_ADD_NOT_NULL_NO_DEFAULT",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			p := makeMinPlan()
			p.DDLChanges = []plan.DDLChange{{Table: "users", Kind: plan.DDLAlterColumn, SQL: c.sql}}
			v := (DDLSafetyGuard{}).Check(context.Background(), Input{Plan: p})
			if !containsCode(v, c.code) {
				t.Fatalf("expected code %s in violations, got %+v", c.code, v)
			}
			for _, vv := range v {
				if vv.Code == c.code && vv.Severity != SeverityError {
					t.Fatalf("%s should be Error severity, got %s", c.code, vv.Severity)
				}
			}
		})
	}
}

func TestDDLSafetyGuard_AllowsSafePatterns(t *testing.T) {
	cases := []string{
		"ALTER TABLE users ADD COLUMN level INT NOT NULL DEFAULT 0;",
		"ALTER TABLE users ADD COLUMN nickname VARCHAR(64) NULL;",
		"CREATE INDEX idx_users_level ON users(level);",
		"CREATE TABLE audit_log (id BIGINT PRIMARY KEY);",
	}
	for _, sql := range cases {
		t.Run(sql, func(t *testing.T) {
			p := makeMinPlan()
			p.DDLChanges = []plan.DDLChange{{Table: "users", Kind: plan.DDLAddColumn, SQL: sql}}
			if v := (DDLSafetyGuard{}).Check(context.Background(), Input{Plan: p}); len(v) != 0 {
				t.Fatalf("expected no violations for %q, got %+v", sql, v)
			}
		})
	}
}

// --- ChangedFilesGuard -------------------------------------------------------

func TestChangedFilesGuard_AllPlannedTouched(t *testing.T) {
	p := makeMinPlan()
	in := Input{
		Plan:         p,
		ChangedFiles: []string{"internal/logic/create_foo_logic.go"},
	}
	if v := (ChangedFilesGuard{}).Check(context.Background(), in); len(v) != 0 {
		t.Fatalf("expected no violations, got %+v", v)
	}
}

func TestChangedFilesGuard_UnplannedIsBlocker(t *testing.T) {
	p := makeMinPlan()
	in := Input{
		Plan: p,
		ChangedFiles: []string{
			"internal/logic/create_foo_logic.go",
			"internal/logic/unplanned_file.go", // out of scope
		},
	}
	rep := NewChain(ChangedFilesGuard{}).Run(context.Background(), in)
	if !rep.Blocked() {
		t.Fatal("out-of-scope files should block")
	}
	if !IsOutOfScope(rep) {
		t.Fatal("IsOutOfScope should be true")
	}
	var found bool
	for _, v := range rep.Violations {
		if v.Code == "CHANGED_UNPLANNED" {
			paths, _ := v.Detail["paths"].([]string)
			if len(paths) != 1 || paths[0] != "internal/logic/unplanned_file.go" {
				t.Fatalf("unexpected paths in detail: %+v", v.Detail)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("expected CHANGED_UNPLANNED violation")
	}
}

func TestChangedFilesGuard_MissingIsWarning(t *testing.T) {
	p := makeMinPlan()
	p.FilesToChange = append(p.FilesToChange, plan.FileChange{
		Path: "internal/logic/second_file.go", Op: plan.FileOpCreate,
	})
	in := Input{
		Plan:         p,
		ChangedFiles: []string{"internal/logic/create_foo_logic.go"}, // second_file missing
	}
	rep := NewChain(ChangedFilesGuard{}).Run(context.Background(), in)
	if rep.Blocked() {
		t.Fatal("missing files should warn only, not block")
	}
	if !containsCode(rep.Violations, "CHANGED_MISSING") {
		t.Fatalf("expected CHANGED_MISSING, got %+v", rep.Violations)
	}
	if IsOutOfScope(rep) {
		t.Fatal("IsOutOfScope should be false when only missing files")
	}
}

func TestChangedFilesGuard_NoPlanWarns(t *testing.T) {
	in := Input{ChangedFiles: []string{"foo.go"}}
	v := (ChangedFilesGuard{}).Check(context.Background(), in)
	if len(v) != 1 || v[0].Severity != SeverityWarn || v[0].Code != "GUARD_SKIPPED" {
		t.Fatalf("expected single GUARD_SKIPPED warn, got %+v", v)
	}
}

// --- misc --------------------------------------------------------------------

func TestViolation_Error_Message(t *testing.T) {
	v := Violation{Code: "X", Severity: SeverityError, Message: "boom"}
	if !strings.Contains(v.Error(), "X") || !strings.Contains(v.Error(), "boom") {
		t.Fatalf("Error() = %q", v.Error())
	}
	// assignable to error proves the interface implementation at runtime
	var anyErr error = v
	if anyErr.Error() == "" {
		t.Fatal("Violation.Error() should not be empty")
	}
}

func containsCode(v []Violation, code string) bool {
	for _, vv := range v {
		if vv.Code == code {
			return true
		}
	}
	return false
}
