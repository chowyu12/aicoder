package plan

// PlanJSONSchema is the JSON Schema (draft 2020-12) the agent MUST satisfy
// when emitting a plan. It lives next to the Go struct definitions so the
// two never drift. Keep it strict on purpose — fewer degrees of freedom
// means fewer hallucinations and a sharper contract.
const PlanJSONSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "Plan",
  "type": "object",
  "additionalProperties": false,
  "required": [
    "summary",
    "task_kind",
    "analysis",
    "files_to_change",
    "test_strategy",
    "risks",
    "rollback",
    "acceptance",
    "questions_for_reviewer",
    "estimated_tokens"
  ],
  "properties": {
    "summary":  { "type": "string", "minLength": 1, "maxLength": 200 },
    "task_kind": {
      "type": "string",
      "enum": ["base_crud", "bff_api", "refactor", "bugfix", "other"]
    },
    "analysis": {
      "type": "object",
      "additionalProperties": false,
      "required": ["requirement", "scope_in", "scope_out", "impact"],
      "properties": {
        "requirement": { "type": "string", "minLength": 1 },
        "scope_in":    { "type": "array", "items": { "type": "string" }, "minItems": 1 },
        "scope_out":   { "type": "array", "items": { "type": "string" } },
        "impact":      { "type": "array", "items": { "type": "string" } }
      }
    },
    "files_to_change": {
      "type": "array",
      "minItems": 1,
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["path", "op", "reason", "est_loc"],
        "properties": {
          "path":   { "type": "string", "minLength": 1 },
          "op":     { "type": "string", "enum": ["create", "modify", "delete"] },
          "reason": { "type": "string", "minLength": 1 },
          "est_loc": { "type": "integer", "minimum": 0, "maximum": 5000 }
        }
      }
    },
    "proto_changes": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["file", "kind", "compat"],
        "properties": {
          "file":   { "type": "string", "minLength": 1 },
          "kind":   {
            "type": "string",
            "enum": ["add_message", "add_field", "add_rpc", "add_enum", "deprecate"]
          },
          "compat": {
            "type": "string",
            "enum": ["backward_compatible", "BREAKING"]
          },
          "detail": { "type": "string" }
        }
      }
    },
    "ddl_changes": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["table", "kind", "sql"],
        "properties": {
          "table": { "type": "string", "minLength": 1 },
          "kind":  {
            "type": "string",
            "enum": ["add_column", "add_index", "add_table", "alter_column", "drop_column"]
          },
          "sql":   { "type": "string", "minLength": 1 }
        }
      }
    },
    "test_strategy": {
      "type": "object",
      "additionalProperties": false,
      "required": ["unit", "cmd"],
      "properties": {
        "unit": { "type": "array", "items": { "type": "string" }, "minItems": 1 },
        "e2e":  { "type": "array", "items": { "type": "string" } },
        "cmd":  { "type": "string", "minLength": 1 }
      }
    },
    "risks":                  { "type": "array", "items": { "type": "string" } },
    "rollback":               { "type": "string", "minLength": 1 },
    "acceptance":             { "type": "array", "items": { "type": "string" }, "minItems": 1 },
    "questions_for_reviewer": { "type": "array", "items": { "type": "string" } },
    "estimated_tokens": {
      "type": "object",
      "additionalProperties": false,
      "required": ["plan", "apply"],
      "properties": {
        "plan":  { "type": "integer", "minimum": 0, "maximum": 2000000 },
        "apply": { "type": "integer", "minimum": 0, "maximum": 2000000 }
      }
    }
  }
}`

// ApplyResultJSONSchema validates the structured output of the apply phase.
const ApplyResultJSONSchema = `{
  "$schema": "https://json-schema.org/draft/2020-12/schema",
  "title": "ApplyResult",
  "type": "object",
  "additionalProperties": false,
  "required": ["status", "changed_files", "tests_run"],
  "properties": {
    "status": {
      "type": "string",
      "enum": ["ok", "out_of_scope", "failed"]
    },
    "changed_files": { "type": "array", "items": { "type": "string" } },
    "tests_run": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["cmd", "pass"],
        "properties": {
          "cmd":     { "type": "string", "minLength": 1 },
          "pass":    { "type": "boolean" },
          "log_ref": { "type": "string" }
        }
      }
    },
    "notes":      { "type": "string" },
    "follow_ups": { "type": "array", "items": { "type": "string" } },
    "reason":     { "type": "string" }
  },
  "allOf": [
    {
      "if":   { "properties": { "status": { "enum": ["out_of_scope", "failed"] } } },
      "then": { "required": ["reason"], "properties": { "reason": { "minLength": 1 } } }
    }
  ]
}`
