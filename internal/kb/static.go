package kb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"

	"gopkg.in/yaml.v3"
)

// StaticKB loads a curated registry from YAML. All keys in the file use
// snake_case per project convention.
type StaticKB struct {
	defaultRef   string
	urlTemplate  string
	aliases      map[string]string
	repos        map[string]staticRepo // keyed by name
	repoOrder    []string              // preserve YAML order for ListRepos
}

type staticFile struct {
	Version  int               `yaml:"version"`
	Defaults staticDefaults    `yaml:"defaults"`
	Aliases  map[string]string `yaml:"aliases"`
	Repos    []staticRepo      `yaml:"repos"`
}

type staticDefaults struct {
	DefaultRef  string `yaml:"default_ref"`
	URLTemplate string `yaml:"url_template"`
}

type staticRepo struct {
	Name               string   `yaml:"name"`
	Group              string   `yaml:"group"`
	Description        string   `yaml:"description"`
	DefaultRef         string   `yaml:"default_ref"`
	Topics             []string `yaml:"topics"`
	Keywords           []string `yaml:"keywords"`
	Paths              []string `yaml:"paths"`
	DependsOn          []string `yaml:"depends_on"`
	DependedBy         []string `yaml:"depended_by"`
	ExcludeFromScope   bool     `yaml:"exclude_from_scope"`
}

// LoadStaticKB parses YAML from path and returns a ready StaticKB.
func LoadStaticKB(path string) (*StaticKB, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("kb static: read %s: %w", path, err)
	}
	return ParseStaticKB(b)
}

// ParseStaticKB parses YAML bytes.
func ParseStaticKB(data []byte) (*StaticKB, error) {
	var f staticFile
	if err := yaml.Unmarshal(data, &f); err != nil {
		return nil, fmt.Errorf("kb static: yaml: %w", err)
	}
	if f.Version != 1 && f.Version != 0 {
		return nil, fmt.Errorf("kb static: unsupported version %d", f.Version)
	}
	if f.Aliases == nil {
		f.Aliases = map[string]string{}
	}
	k := &StaticKB{
		defaultRef:  strings.TrimSpace(f.Defaults.DefaultRef),
		urlTemplate: strings.TrimSpace(f.Defaults.URLTemplate),
		aliases:     f.Aliases,
		repos:       make(map[string]staticRepo),
	}
	if k.defaultRef == "" {
		k.defaultRef = "master"
	}
	seen := map[string]struct{}{}
	for _, r := range f.Repos {
		name := strings.TrimSpace(r.Name)
		if name == "" {
			return nil, errors.New("kb static: repo with empty name")
		}
		if _, dup := seen[name]; dup {
			return nil, fmt.Errorf("kb static: duplicate repo name %q", name)
		}
		seen[name] = struct{}{}
		if strings.TrimSpace(r.Description) == "" {
			return nil, fmt.Errorf("kb static: repo %q missing description", name)
		}
		k.repos[name] = r
		k.repoOrder = append(k.repoOrder, name)
	}
	return k, nil
}

// ListRepos implements KnowledgeBase.
func (k *StaticKB) ListRepos(_ context.Context, prompt string) ([]RepoInfo, error) {
	prompt = strings.TrimSpace(prompt)
	type scored struct {
		name string
		r    staticRepo
		rel  float64
	}
	var out []scored
	maxRel := 0.0
	for _, name := range k.repoOrder {
		r := k.repos[name]
		rel := staticRelevance(prompt, k.aliases, name, r)
		out = append(out, scored{name: name, r: r, rel: rel})
		if rel > maxRel {
			maxRel = rel
		}
	}
	var result []RepoInfo
	for _, s := range out {
		include := false
		switch {
		case maxRel > 0:
			if s.rel > 0 {
				include = true
			}
			if s.r.ExcludeFromScope && s.rel == 0 {
				include = false
			}
		default:
			// No signal from prompt: expose everything except excluded-by-default.
			include = !s.r.ExcludeFromScope
		}
		if !include {
			continue
		}
		result = append(result, k.toRepoInfo(s.name, s.r))
	}
	return result, nil
}

func staticRelevance(prompt string, aliases map[string]string, repoName string, r staticRepo) float64 {
	if prompt == "" {
		return 0
	}
	p := strings.ToLower(prompt)
	var score float64
	for _, kw := range r.Keywords {
		if kw == "" {
			continue
		}
		if strings.Contains(p, strings.ToLower(strings.TrimSpace(kw))) {
			score += 2.0
		}
	}
	for _, t := range r.Topics {
		if t == "" {
			continue
		}
		if strings.Contains(p, strings.ToLower(strings.TrimSpace(t))) {
			score += 1.0
		}
	}
	desc := strings.ToLower(strings.TrimSpace(r.Description))
	if desc != "" && strings.Contains(p, desc) {
		score += 0.5
	}
	for alias, target := range aliases {
		if target != repoName {
			continue
		}
		a := strings.TrimSpace(alias)
		if a == "" {
			continue
		}
		if strings.Contains(p, strings.ToLower(a)) || strings.Contains(prompt, a) {
			score += 0.5
		}
	}
	return score
}

func (k *StaticKB) toRepoInfo(name string, r staticRepo) RepoInfo {
	ref := strings.TrimSpace(r.DefaultRef)
	if ref == "" {
		ref = k.defaultRef
	}
	url := renderURLTemplate(k.urlTemplate, strings.TrimSpace(r.Group), name)
	return RepoInfo{
		Name:             name,
		Group:            strings.TrimSpace(r.Group),
		URL:              url,
		DefaultRef:       ref,
		Description:      strings.TrimSpace(r.Description),
		Topics:           append([]string(nil), r.Topics...),
		Keywords:         append([]string(nil), r.Keywords...),
		Paths:            append([]string(nil), r.Paths...),
		DependsOn:        append([]string(nil), r.DependsOn...),
		DependedBy:       append([]string(nil), r.DependedBy...),
		ExcludeFromScope: r.ExcludeFromScope,
	}
}

func renderURLTemplate(tpl, group, name string) string {
	if tpl == "" {
		return ""
	}
	s := tpl
	s = strings.ReplaceAll(s, "{group}", group)
	s = strings.ReplaceAll(s, "{name}", name)
	return s
}

// ContextFor implements KnowledgeBase.
func (k *StaticKB) ContextFor(_ context.Context, repoName, prompt string) (string, error) {
	r, ok := k.repos[strings.TrimSpace(repoName)]
	if !ok {
		return "", fmt.Errorf("kb static: unknown repo %q", repoName)
	}
	info := k.toRepoInfo(strings.TrimSpace(repoName), r)
	var b strings.Builder
	b.WriteString("# Repository context (StaticKB)\n\n")
	b.WriteString("**name:** " + info.Name + "\n")
	if info.Group != "" {
		b.WriteString("**group:** " + info.Group + "\n")
	}
	if info.DefaultRef != "" {
		b.WriteString("**default_ref:** " + info.DefaultRef + "\n")
	}
	if info.URL != "" {
		b.WriteString("**url:** " + info.URL + "\n")
	}
	b.WriteString("\n**description:**\n" + info.Description + "\n")
	if len(info.Topics) > 0 {
		b.WriteString("\n**topics:** " + strings.Join(info.Topics, ", ") + "\n")
	}
	if len(info.Keywords) > 0 {
		b.WriteString("\n**keywords:** " + strings.Join(info.Keywords, ", ") + "\n")
	}
	if len(info.Paths) > 0 {
		b.WriteString("\n**paths (literal hints, no glob):**\n")
		for _, p := range info.Paths {
			b.WriteString("- `" + p + "`\n")
		}
	}
	if len(info.DependsOn) > 0 {
		b.WriteString("\n**depends_on (hints):** " + strings.Join(info.DependsOn, ", ") + "\n")
	}
	if len(info.DependedBy) > 0 {
		b.WriteString("\n**depended_by (hints):** " + strings.Join(info.DependedBy, ", ") + "\n")
	}
	if strings.TrimSpace(prompt) != "" {
		b.WriteString("\n**user prompt (for grounding):**\n" + strings.TrimSpace(prompt) + "\n")
	}
	return b.String(), nil
}
