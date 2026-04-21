package plan

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v5"
)

// Errors surfaced by the parser. Kept as package-level sentinels so callers
// can distinguish programmatic failure modes with errors.Is.
var (
	// ErrNoJSONBlock means we could not locate a JSON object inside the
	// agent's final message.
	ErrNoJSONBlock = errors.New("plan: no JSON block found in agent output")
	// ErrSchemaViolation means the JSON parsed but did not match the schema.
	ErrSchemaViolation = errors.New("plan: schema violation")
	// ErrSemanticInvalid means schema passed but business rules failed.
	ErrSemanticInvalid = errors.New("plan: semantic validation failed")
)

// SchemaCompiler compiles schemas lazily and keeps them reusable. Compilation
// isn't cheap, so we cache one compiler per schema text.
type SchemaCompiler struct {
	planSchema  *jsonschema.Schema
	applySchema *jsonschema.Schema
}

// NewSchemaCompiler returns a compiler with both contracts preloaded.
// Errors from here should never be hit in production — they indicate the
// in-repo schemas are malformed and are worth surfacing loudly during boot.
func NewSchemaCompiler() (*SchemaCompiler, error) {
	planSchema, err := compileSchema("plan.schema.json", PlanJSONSchema)
	if err != nil {
		return nil, fmt.Errorf("compile plan schema: %w", err)
	}
	applySchema, err := compileSchema("apply.schema.json", ApplyResultJSONSchema)
	if err != nil {
		return nil, fmt.Errorf("compile apply schema: %w", err)
	}
	return &SchemaCompiler{planSchema: planSchema, applySchema: applySchema}, nil
}

func compileSchema(id, src string) (*jsonschema.Schema, error) {
	c := jsonschema.NewCompiler()
	if err := c.AddResource(id, strings.NewReader(src)); err != nil {
		return nil, err
	}
	return c.Compile(id)
}

// ParsePlan extracts the last JSON object from the agent's final message and
// validates it against the plan schema and business rules.
func (c *SchemaCompiler) ParsePlan(raw string) (*Plan, error) {
	blob, err := ExtractLastJSONBlock(raw)
	if err != nil {
		return nil, err
	}
	var any interface{}
	if err := json.Unmarshal(blob, &any); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSchemaViolation, err)
	}
	if err := c.planSchema.Validate(any); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSchemaViolation, err)
	}
	var p Plan
	if err := json.Unmarshal(blob, &p); err != nil {
		return nil, fmt.Errorf("%w: unmarshal plan: %v", ErrSchemaViolation, err)
	}
	if err := ValidatePlanSemantics(&p); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSemanticInvalid, err)
	}
	return &p, nil
}

// ParseApplyResult mirrors ParsePlan for the apply phase.
func (c *SchemaCompiler) ParseApplyResult(raw string) (*ApplyResult, error) {
	blob, err := ExtractLastJSONBlock(raw)
	if err != nil {
		return nil, err
	}
	var any interface{}
	if err := json.Unmarshal(blob, &any); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSchemaViolation, err)
	}
	if err := c.applySchema.Validate(any); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSchemaViolation, err)
	}
	var r ApplyResult
	if err := json.Unmarshal(blob, &r); err != nil {
		return nil, fmt.Errorf("%w: unmarshal apply: %v", ErrSchemaViolation, err)
	}
	return &r, nil
}

// fenceRegex captures ```json ... ``` fenced blocks. We match lazily so the
// regex still terminates on the *closest* closing fence.
var fenceRegex = regexp.MustCompile("(?s)```(?:json)?\\s*(\\{.*?\\})\\s*```")

// ExtractLastJSONBlock returns the last JSON object in the text. It tolerates
// three layouts the agent might pick:
//  1. whole message is a single JSON object (strict mode);
//  2. ```json ... ``` fenced block (common markdown);
//  3. prose followed by a bare JSON object at the end (fallback).
//
// The function deliberately searches for the *last* JSON object — agents
// sometimes include example JSON earlier in the response, and the contract
// says the authoritative payload is always the final one.
func ExtractLastJSONBlock(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, ErrNoJSONBlock
	}

	if strings.HasPrefix(trimmed, "{") && strings.HasSuffix(trimmed, "}") {
		if json.Valid([]byte(trimmed)) {
			return []byte(trimmed), nil
		}
	}

	if matches := fenceRegex.FindAllStringSubmatch(trimmed, -1); len(matches) > 0 {
		last := matches[len(matches)-1][1]
		if json.Valid([]byte(last)) {
			return []byte(last), nil
		}
	}

	if blob := scanLastBalancedObject(trimmed); len(blob) > 0 {
		if json.Valid(blob) {
			return blob, nil
		}
	}

	return nil, ErrNoJSONBlock
}

// scanLastBalancedObject walks the string left-to-right and returns the LAST
// top-level balanced { ... } span. It is string-literal aware so it survives
// JSON values that contain { or }.
//
// Left-to-right scanning handles escape sequences (\\ and \") correctly —
// right-to-left scans cannot, because the escape character precedes its target.
func scanLastBalancedObject(s string) []byte {
	var last []byte
	depth := 0
	start := -1
	inStr := false
	escaped := false
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inStr {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inStr = false
			}
			continue
		}
		switch c {
		case '"':
			inStr = true
		case '{':
			if depth == 0 {
				start = i
			}
			depth++
		case '}':
			if depth == 0 {
				continue
			}
			depth--
			if depth == 0 && start >= 0 {
				last = []byte(s[start : i+1])
				start = -1
			}
		}
	}
	return last
}
