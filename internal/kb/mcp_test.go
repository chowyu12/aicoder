package kb

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
)

type fakeLister struct {
	byGroup map[string][]Project
	err     map[string]error
}

func (f *fakeLister) ListProjects(ctx context.Context, spec GroupSpec) ([]Project, error) {
	if f.err != nil {
		if e := f.err[spec.Path]; e != nil {
			return nil, e
		}
	}
	return append([]Project(nil), f.byGroup[spec.Path]...), nil
}

func TestMCPKB_TopicIncludeExclude(t *testing.T) {
	f := &fakeLister{byGroup: map[string][]Project{
		"g1": {
			{Name: "a", FullPath: "g1/a", Topics: []string{"service", "order"}},
			{Name: "b", FullPath: "g1/b", Topics: []string{"legacy"}},
		},
	}}
	m, err := NewMCPKB(MCPConfig{
		Groups: []GroupSpec{{
			Path:          "g1",
			IncludeTopics: []string{"service"},
			ExcludeTopics: []string{"legacy"},
		}},
		Client: f,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.ListRepos(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Name != "a" {
		t.Fatalf("got %+v", got)
	}
}

func TestMCPKB_NameOverlapError(t *testing.T) {
	f := &fakeLister{byGroup: map[string][]Project{
		"g1": {{Name: "dup", FullPath: "g1/dup"}},
		"g2": {{Name: "dup", FullPath: "g2/dup"}},
	}}
	m, err := NewMCPKB(MCPConfig{
		Groups:            []GroupSpec{{Path: "g1"}, {Path: "g2"}},
		Client:            f,
		NameOverlapPolicy: NameOverlapError,
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = m.ListRepos(t.Context(), "")
	if err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("want duplicate error, got %v", err)
	}
}

func TestMCPKB_NameOverlapNamespace(t *testing.T) {
	f := &fakeLister{byGroup: map[string][]Project{
		"g1": {{Name: "svc", FullPath: "g1/svc", Description: "one"}},
		"g2": {{Name: "svc", FullPath: "g2/svc", Description: "two"}},
	}}
	m, err := NewMCPKB(MCPConfig{
		Groups:            []GroupSpec{{Path: "g1"}, {Path: "g2"}},
		Client:            f,
		NameOverlapPolicy: NameOverlapNamespace,
	})
	if err != nil {
		t.Fatal(err)
	}
	got, err := m.ListRepos(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("want 2 distinct full paths, got %d: %+v", len(got), got)
	}
	names := map[string]struct{}{}
	for _, r := range got {
		names[r.Name] = struct{}{}
	}
	if _, ok := names["g1/svc"]; !ok {
		t.Fatalf("missing g1/svc: %+v", names)
	}
	if _, ok := names["g2/svc"]; !ok {
		t.Fatalf("missing g2/svc: %+v", names)
	}
}

func TestMCPKB_Cache(t *testing.T) {
	calls := 0
	f := &fakeLister{byGroup: map[string][]Project{
		"g1": {{Name: "x", FullPath: "g1/x"}},
	}}
	// Wrap to count calls
	wrapped := &countingLister{f: f, calls: &calls}
	m, err := NewMCPKB(MCPConfig{
		Groups:   []GroupSpec{{Path: "g1"}},
		Client:   wrapped,
		CacheTTL: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := m.ListRepos(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := m.ListRepos(t.Context(), ""); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("cache ineffective: list calls = %d want 1", calls)
	}
}

type countingLister struct {
	f     *fakeLister
	calls *int
}

func (c *countingLister) ListProjects(ctx context.Context, spec GroupSpec) ([]Project, error) {
	*c.calls++
	return c.f.ListProjects(ctx, spec)
}

func TestMCPKB_ContextFor(t *testing.T) {
	f := &fakeLister{byGroup: map[string][]Project{
		"g1": {{
			Name:        "api",
			FullPath:    "g1/api",
			URL:         "https://x/api",
			DefaultRef:  "dev",
			Description: "API service",
			Topics:      []string{"bff"},
		}},
	}}
	m, _ := NewMCPKB(MCPConfig{Groups: []GroupSpec{{Path: "g1"}}, Client: f})
	s, err := m.ContextFor(t.Context(), "api", "hello")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s, "API service") || !strings.Contains(s, "hello") {
		t.Fatalf("context: %s", s)
	}
}

func TestMCPKB_ListProjectsErrorPropagates(t *testing.T) {
	f := &fakeLister{
		byGroup: map[string][]Project{},
		err:     map[string]error{"bad": errors.New("unavailable")},
	}
	m, _ := NewMCPKB(MCPConfig{Groups: []GroupSpec{{Path: "bad"}}, Client: f})
	_, err := m.ListRepos(t.Context(), "")
	if err == nil || !strings.Contains(err.Error(), "unavailable") {
		t.Fatalf("got %v", err)
	}
}
