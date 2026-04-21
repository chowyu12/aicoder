package plan

import (
	"os"
	"path/filepath"
	"testing"
)

// newCompiler is a test helper that fails fast if the in-repo schemas cannot
// compile. A compile failure here is a bug in schema.go, not in the test.
func newCompiler(t *testing.T) *SchemaCompiler {
	t.Helper()
	c, err := NewSchemaCompiler()
	if err != nil {
		t.Fatalf("NewSchemaCompiler: %v", err)
	}
	return c
}

func readTestdata(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(b)
}

func TestParsePlan_Valid(t *testing.T) {
	c := newCompiler(t)

	cases := []string{
		"plan_valid_base_crud.json",
		"plan_valid_wrapped_in_markdown.md",
	}
	for _, name := range cases {
		t.Run(name, func(t *testing.T) {
			raw := readTestdata(t, name)
			p, err := c.ParsePlan(raw)
			if err != nil {
				t.Fatalf("expected ok, got %v", err)
			}
			if p.Summary == "" {
				t.Fatalf("expected non-empty summary")
			}
		})
	}
}

func TestParsePlan_SchemaErrors(t *testing.T) {
	c := newCompiler(t)

	cases := []struct {
		name string
		file string
	}{
		{"missing_summary", "plan_invalid_missing_summary.json"},
		{"bad_task_kind", "plan_invalid_bad_task_kind.json"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := readTestdata(t, tc.file)
			_, err := c.ParsePlan(raw)
			if err == nil {
				t.Fatalf("expected schema violation, got nil")
			}
			if !IsSchemaViolation(err) {
				t.Fatalf("expected schema violation, got %v", err)
			}
		})
	}
}

func TestParsePlan_SemanticErrors(t *testing.T) {
	c := newCompiler(t)

	cases := []struct {
		name string
		file string
	}{
		{"unsafe_path", "plan_invalid_unsafe_path.json"},
		{"breaking_no_detail", "plan_invalid_breaking_no_detail.json"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := readTestdata(t, tc.file)
			_, err := c.ParsePlan(raw)
			if err == nil {
				t.Fatalf("expected semantic violation, got nil")
			}
			if !IsSemanticViolation(err) {
				t.Fatalf("expected semantic violation, got %v", err)
			}
		})
	}
}

func TestParsePlan_NoJSON(t *testing.T) {
	c := newCompiler(t)
	_, err := c.ParsePlan("我是 AI，但是我没输出 JSON。")
	if err == nil || !IsNoJSON(err) {
		t.Fatalf("expected ErrNoJSONBlock, got %v", err)
	}
}

func TestParseApplyResult_Valid(t *testing.T) {
	c := newCompiler(t)
	raw := readTestdata(t, "apply_ok.json")
	r, err := c.ParseApplyResult(raw)
	if err != nil {
		t.Fatalf("expected ok, got %v", err)
	}
	if r.Status != ApplyStatusOK {
		t.Fatalf("expected ok status, got %q", r.Status)
	}
}

func TestParseApplyResult_OutOfScope(t *testing.T) {
	c := newCompiler(t)
	raw := readTestdata(t, "apply_out_of_scope.json")
	r, err := c.ParseApplyResult(raw)
	if err != nil {
		t.Fatalf("expected ok, got %v", err)
	}
	if r.Status != ApplyStatusOutOfScope {
		t.Fatalf("expected out_of_scope, got %q", r.Status)
	}
	if r.Reason == "" {
		t.Fatalf("expected reason to be populated")
	}
}

func TestParseApplyResult_FailedRequiresReason(t *testing.T) {
	c := newCompiler(t)
	raw := readTestdata(t, "apply_invalid_failed_no_reason.json")
	_, err := c.ParseApplyResult(raw)
	if err == nil || !IsSchemaViolation(err) {
		t.Fatalf("expected schema violation (missing reason), got %v", err)
	}
}

func TestExtractLastJSONBlock_PrefersLast(t *testing.T) {
	raw := `示例：
` + "```json\n{\"summary\":\"wrong\"}\n```\n" + `真正方案：
` + "```json\n{\"summary\":\"right\",\"x\":1}\n```"
	blob, err := ExtractLastJSONBlock(raw)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	got := string(blob)
	want := `{"summary":"right","x":1}`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestExtractLastJSONBlock_BraceInsideString(t *testing.T) {
	raw := `前言
{"note": "curly { inside string", "ok": true}`
	blob, err := ExtractLastJSONBlock(raw)
	if err != nil {
		t.Fatalf("extract: %v", err)
	}
	want := `{"note": "curly { inside string", "ok": true}`
	if string(blob) != want {
		t.Fatalf("got %q, want %q", blob, want)
	}
}
