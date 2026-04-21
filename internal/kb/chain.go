package kb

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

// ChainKB runs several KnowledgeBase implementations in order and merges
// ListRepos results by RepoInfo.Name. Later entries win on URL /
// DefaultRef / Description / Topics (MCP over Static); Static-only fields
// (keywords, paths, exclude_from_scope, depends_on) are preserved from
// the first occurrence and only augmented (union) when the overlay adds
// non-empty slices.
type ChainKB struct {
	KBs []KnowledgeBase
}

// NewChainKB returns a ChainKB or an error if the slice is empty.
func NewChainKB(kbs ...KnowledgeBase) (*ChainKB, error) {
	if len(kbs) == 0 {
		return nil, errors.New("kb chain: at least one KnowledgeBase required")
	}
	return &ChainKB{KBs: append([]KnowledgeBase(nil), kbs...)}, nil
}

// ListRepos implements KnowledgeBase.
func (c *ChainKB) ListRepos(ctx context.Context, prompt string) ([]RepoInfo, error) {
	index := make(map[string]int)
	merged := make([]RepoInfo, 0, 32)
	var errs []error

	for _, kb := range c.KBs {
		list, err := kb.ListRepos(ctx, prompt)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		for _, ri := range list {
			name := strings.TrimSpace(ri.Name)
			if name == "" {
				continue
			}
			ri.Name = name
			if i, ok := index[name]; ok {
				merged[i] = mergeRepoInfo(merged[i], ri)
			} else {
				index[name] = len(merged)
				merged = append(merged, ri)
			}
		}
	}

	if len(merged) == 0 && len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	if len(errs) > 0 {
		return append([]RepoInfo(nil), merged...), errors.Join(append([]error{ErrPartial}, errs...)...)
	}
	return append([]RepoInfo(nil), merged...), nil
}

// ContextFor tries each backend in order; the first successful response wins.
func (c *ChainKB) ContextFor(ctx context.Context, repoName, prompt string) (string, error) {
	var last error
	for _, kb := range c.KBs {
		s, err := kb.ContextFor(ctx, repoName, prompt)
		if err == nil {
			return s, nil
		}
		last = err
	}
	if last == nil {
		return "", fmt.Errorf("kb chain: no backends")
	}
	return "", last
}

func mergeRepoInfo(base, overlay RepoInfo) RepoInfo {
	out := base
	if strings.TrimSpace(overlay.URL) != "" {
		out.URL = strings.TrimSpace(overlay.URL)
	}
	if strings.TrimSpace(overlay.DefaultRef) != "" {
		out.DefaultRef = strings.TrimSpace(overlay.DefaultRef)
	}
	if strings.TrimSpace(overlay.Description) != "" {
		out.Description = strings.TrimSpace(overlay.Description)
	}
	if strings.TrimSpace(overlay.Group) != "" {
		out.Group = strings.TrimSpace(overlay.Group)
	}
	out.Topics = unionStrings(base.Topics, overlay.Topics)
	out.Keywords = unionStrings(base.Keywords, overlay.Keywords)
	out.Paths = unionStrings(base.Paths, overlay.Paths)
	out.DependsOn = unionStrings(base.DependsOn, overlay.DependsOn)
	out.DependedBy = unionStrings(base.DependedBy, overlay.DependedBy)
	out.ExcludeFromScope = base.ExcludeFromScope || overlay.ExcludeFromScope
	if overlay.LastActivityUnix != 0 {
		out.LastActivityUnix = overlay.LastActivityUnix
	}
	return out
}

func unionStrings(a, b []string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, s := range a {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	for _, s := range b {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		if _, ok := seen[s]; ok {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
