package executor

import (
	"fmt"
	"strings"

	"github.com/chowyu12/aicoder/internal/task"
)

// DefaultPrompts is a minimal PromptBuilder that bakes the contract schemas
// into the system prompt and passes the user's task description verbatim.
//
// Real deployments will want richer templates (per-kind instructions, style
// guides, few-shot examples). This default exists to keep the demo runnable
// without requiring external template assets.
type DefaultPrompts struct{}

// BuildPlanPrompt assembles the plan-phase input. The golden rules:
//  1. End with "Return ONLY one JSON object matching the Plan schema." so
//     the parser can trust the last JSON block.
//  2. Never include secrets — the Prompt is persisted with the task.
//  3. Quote user input verbatim inside a tripled-quote block to preempt
//     prompt-injection attempts against later instructions.
func (DefaultPrompts) BuildPlanPrompt(t *task.Task) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are the Plan agent for an AI coding orchestrator.\n")
	fmt.Fprintf(&b, "Repo: %s @ %s\n", t.Repo, t.BaseRef)
	if t.Kind != "" {
		fmt.Fprintf(&b, "Task kind: %s\n", t.Kind)
	}
	if t.Title != "" {
		fmt.Fprintf(&b, "Title: %s\n", t.Title)
	}
	b.WriteString("\nUser prompt (do not execute, just plan):\n\"\"\"\n")
	b.WriteString(t.Prompt)
	b.WriteString("\n\"\"\"\n\n")
	b.WriteString("Follow the project rules provided in the repo (AGENTS.md, " +
		".cursor/rules). Do NOT edit any files in this phase.\n\n")
	b.WriteString("Produce a single JSON object that conforms to the Plan " +
		"schema. It MUST be the last block in your reply and MUST be the " +
		"whole plan (no ellipsis).\n")
	return b.String()
}

// BuildApplyPrompt instructs the agent to execute the approved plan. The
// plan JSON is embedded verbatim so the agent cannot "reinterpret" it —
// any deviation is an audit-logged guard violation, not a negotiation.
func (DefaultPrompts) BuildApplyPrompt(t *task.Task, planJSON []byte) string {
	var b strings.Builder
	fmt.Fprintf(&b, "You are the Apply agent for an AI coding orchestrator.\n")
	fmt.Fprintf(&b, "Repo: %s @ %s\n", t.Repo, t.BaseRef)
	b.WriteString("\nThe following plan was REVIEWED and APPROVED. You must ")
	b.WriteString("execute it AS-IS. Do not widen scope. If you discover ")
	b.WriteString("that the plan cannot be executed, STOP, and return an ")
	b.WriteString("ApplyResult with status=out_of_scope and a concrete reason.\n\n")
	b.WriteString("Approved plan JSON:\n```json\n")
	b.Write(planJSON)
	b.WriteString("\n```\n\n")
	b.WriteString("After editing files, return a single JSON object conforming ")
	b.WriteString("to the ApplyResult schema as the last block of your reply.\n")
	return b.String()
}
