package kb

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// Name overlap policies when the same short project name appears under
// different groups.
const (
	NameOverlapFirstWins = "first_wins"
	NameOverlapError     = "error"
	NameOverlapNamespace = "namespace"
)

// GroupSpec configures one GitLab group (or path) to enumerate. Multiple
// GroupSpec entries model "MCP has many groups" without flattening config
// into one mega-query.
type GroupSpec struct {
	Path          string   `yaml:"path"`
	Recursive     bool     `yaml:"recursive"`
	IncludeTopics []string `yaml:"include_topics"`
	ExcludeTopics []string `yaml:"exclude_topics"`
	Tier          string   `yaml:"tier"`
}

// Project is the minimal project metadata MCP (or a fake) returns.
type Project struct {
	Name             string
	FullPath         string
	URL              string
	DefaultRef       string
	Topics           []string
	Description      string
	LastActivityUnix int64
}

// ProjectLister abstracts GitLab MCP list/search calls.
type ProjectLister interface {
	ListProjects(ctx context.Context, spec GroupSpec) ([]Project, error)
}

// MCPConfig configures MCPKB.
type MCPConfig struct {
	Groups []GroupSpec
	Client ProjectLister
	// NameOverlapPolicy is one of NameOverlap* constants. Empty defaults to
	// NameOverlapFirstWins.
	NameOverlapPolicy string
	// CacheTTL caps how long ListProjects results are reused. Zero disables
	// caching (each ListRepos hits the client).
	CacheTTL time.Duration
}

// MCPKB lists projects from many groups via ProjectLister.
type MCPKB struct {
	cfg MCPConfig

	mu       sync.Mutex
	cachedAt time.Time
	cached   []RepoInfo
	cacheErr error
}

// NewMCPKB validates cfg and returns a ready MCPKB.
func NewMCPKB(cfg MCPConfig) (*MCPKB, error) {
	if cfg.Client == nil {
		return nil, errors.New("kb mcp: Client is nil")
	}
	if len(cfg.Groups) == 0 {
		return nil, errors.New("kb mcp: at least one GroupSpec required")
	}
	policy := cfg.NameOverlapPolicy
	if policy == "" {
		policy = NameOverlapFirstWins
	}
	switch policy {
	case NameOverlapFirstWins, NameOverlapError, NameOverlapNamespace:
	default:
		return nil, fmt.Errorf("kb mcp: unknown NameOverlapPolicy %q", cfg.NameOverlapPolicy)
	}
	cfg.NameOverlapPolicy = policy
	return &MCPKB{cfg: cfg}, nil
}

// ListRepos implements KnowledgeBase. The prompt is ignored; filtering is
// entirely driven by GroupSpec topic rules.
func (m *MCPKB) ListRepos(ctx context.Context, prompt string) (_ []RepoInfo, err error) {
	_ = prompt

	if m.cfg.CacheTTL > 0 {
		m.mu.Lock()
		if len(m.cached) > 0 || m.cacheErr != nil {
			if time.Since(m.cachedAt) < m.cfg.CacheTTL {
				out := append([]RepoInfo(nil), m.cached...)
				err := m.cacheErr
				m.mu.Unlock()
				return out, err
			}
		}
		m.mu.Unlock()
	}

	list, err := m.refresh(ctx)
	if m.cfg.CacheTTL > 0 {
		m.mu.Lock()
		m.cached = append([]RepoInfo(nil), list...)
		m.cacheErr = err
		m.cachedAt = time.Now()
		m.mu.Unlock()
	}
	return list, err
}

func (m *MCPKB) refresh(ctx context.Context) ([]RepoInfo, error) {
	policy := m.cfg.NameOverlapPolicy
	byKey := make(map[string]RepoInfo)
	var order []string

	for _, g := range m.cfg.Groups {
		projects, err := m.cfg.Client.ListProjects(ctx, g)
		if err != nil {
			return nil, fmt.Errorf("kb mcp: list %q: %w", g.Path, err)
		}
		for _, p := range projects {
			if !projectPassesTopicFilters(p, g) {
				continue
			}
			key := overlapKey(policy, p)
			if existing, dup := byKey[key]; dup {
				switch policy {
				case NameOverlapFirstWins:
					_ = existing
					continue
				case NameOverlapError:
					return nil, fmt.Errorf("kb mcp: duplicate project key %q (%q vs %q)",
						key, existing.Group, p.FullPath)
				case NameOverlapNamespace:
					// key already unique per FullPath
					continue
				}
			}
			byKey[key] = projectToRepoInfo(p, policy)
			order = append(order, key)
		}
	}

	out := make([]RepoInfo, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out, nil
}

func overlapKey(policy string, p Project) string {
	switch policy {
	case NameOverlapNamespace:
		if strings.TrimSpace(p.FullPath) != "" {
			return p.FullPath
		}
		return p.Name
	default:
		return p.Name
	}
}

func projectToRepoInfo(p Project, policy string) RepoInfo {
	group := ""
	fp := strings.TrimSpace(p.FullPath)
	if fp != "" {
		if i := strings.LastIndex(fp, "/"); i > 0 {
			group = fp[:i]
		}
	}
	name := strings.TrimSpace(p.Name)
	if policy == NameOverlapNamespace && fp != "" {
		name = fp
	}
	return RepoInfo{
		Name:             name,
		Group:            group,
		URL:              strings.TrimSpace(p.URL),
		DefaultRef:       strings.TrimSpace(p.DefaultRef),
		Description:      strings.TrimSpace(p.Description),
		Topics:           append([]string(nil), p.Topics...),
		LastActivityUnix: p.LastActivityUnix,
	}
}

func projectPassesTopicFilters(p Project, g GroupSpec) bool {
	topicsLower := make([]string, 0, len(p.Topics))
	for _, t := range p.Topics {
		topicsLower = append(topicsLower, strings.ToLower(strings.TrimSpace(t)))
	}
	for _, ex := range g.ExcludeTopics {
		ex = strings.ToLower(strings.TrimSpace(ex))
		if ex == "" {
			continue
		}
		for _, t := range topicsLower {
			if t == ex || strings.Contains(t, ex) {
				return false
			}
		}
	}
	if len(g.IncludeTopics) == 0 {
		return true
	}
	for _, inc := range g.IncludeTopics {
		inc = strings.ToLower(strings.TrimSpace(inc))
		if inc == "" {
			continue
		}
		for _, t := range topicsLower {
			if t == inc || strings.Contains(t, inc) {
				return true
			}
		}
	}
	return false
}

// ContextFor implements KnowledgeBase. MCP-only installs have no curated
// paths; we still emit project metadata so prompts stay grounded.
func (m *MCPKB) ContextFor(ctx context.Context, repoName, prompt string) (string, error) {
	list, err := m.ListRepos(ctx, "")
	if err != nil {
		return "", err
	}
	name := strings.TrimSpace(repoName)
	for _, ri := range list {
		if ri.Name == name || ri.Group+"/"+ri.Name == name {
			var b strings.Builder
			b.WriteString("# Repository context (MCP)\n\n")
			b.WriteString("**name:** " + ri.Name + "\n")
			if ri.Group != "" {
				b.WriteString("**group:** " + ri.Group + "\n")
			}
			if ri.DefaultRef != "" {
				b.WriteString("**default_ref:** " + ri.DefaultRef + "\n")
			}
			if ri.URL != "" {
				b.WriteString("**url:** " + ri.URL + "\n")
			}
			b.WriteString("\n**description:**\n" + ri.Description + "\n")
			if len(ri.Topics) > 0 {
				b.WriteString("\n**topics:** " + strings.Join(ri.Topics, ", ") + "\n")
			}
			if strings.TrimSpace(prompt) != "" {
				b.WriteString("\n**user prompt:**\n" + strings.TrimSpace(prompt) + "\n")
			}
			return b.String(), nil
		}
	}
	return "", fmt.Errorf("kb mcp: unknown repo %q", repoName)
}
