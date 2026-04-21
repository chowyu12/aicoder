// Package kb abstracts "where do candidate repos come from?" for the
// Scope phase. Implementations:
//
//   - StaticKB — YAML registry + lightweight keyword/topic matching
//   - MCPKB   — GitLab (or compatible) project listing per group
//   - ChainKB — ordered union with merge rules (Hybrid: Static + MCP)
//
// Callers (ScopeExecutor) combine ListRepos with an LLM; this package
// never shells out and never talks to Claude directly.
package kb

import (
	"context"
	"errors"
)

// ErrPartial means at least one backing KnowledgeBase failed while others
// succeeded. Errors.Is(err, ErrPartial) lets callers decide whether to
// proceed with a degraded candidate set.
var ErrPartial = errors.New("kb: partial failure from one or more backends")

// KnowledgeBase is the contract for repo discovery + prompt context.
// Implementations MUST be safe for concurrent use after construction.
type KnowledgeBase interface {
	// ListRepos returns candidate repositories for a requirement. The
	// prompt may be empty — StaticKB then returns all non-excluded repos;
	// MCPKB ignores the prompt and returns all projects from configured
	// groups (subject to topic filters).
	ListRepos(ctx context.Context, prompt string) ([]RepoInfo, error)
	// ContextFor returns markdown/plain text to inject into a plan/scope
	// prompt for a specific repo. The first version does not read the
	// filesystem; it echoes registry metadata and path hints only.
	ContextFor(ctx context.Context, repoName, prompt string) (string, error)
}

// RepoInfo is the merged view of a repository across Static + MCP.
// Fields may be empty when a backend does not supply them.
type RepoInfo struct {
	Name        string
	Group       string
	URL         string
	DefaultRef string
	Description string
	Topics      []string
	// Keywords come from StaticKB only (human-curated); MCP never sets them.
	Keywords []string
	// Paths are literal path prefixes / files from StaticKB (no glob in v1).
	Paths []string
	// DependsOn / DependedBy are optional DAG hints from StaticKB.
	DependsOn   []string
	DependedBy  []string
	ExcludeFromScope bool
	// LastActivity is set by MCP when available (zero means unknown).
	LastActivityUnix int64
}
