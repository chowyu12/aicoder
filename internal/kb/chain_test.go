package kb

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func TestChainKB_MergesStaticAndMCP(t *testing.T) {
	static := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	mcp := &fakeLister{
		byGroup: map[string][]Project{
			"platform/service": {{
				Name:        "base-order",
				FullPath:    "platform/service/base-order",
				URL:         "https://gitlab.example.com/platform/service/base-order",
				DefaultRef:  "main",
				Topics:      []string{"service", "grpc"},
				Description: "from MCP (longer)",
			}},
		},
	}
	m, err := NewMCPKB(MCPConfig{
		Groups: []GroupSpec{{Path: "platform/service"}},
		Client: mcp,
	})
	if err != nil {
		t.Fatal(err)
	}

	c, err := NewChainKB(static, m)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.ListRepos(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	var base *RepoInfo
	for i := range got {
		if got[i].Name == "base-order" {
			base = &got[i]
			break
		}
	}
	if base == nil {
		t.Fatal("base-order missing")
	}
	// MCP overwrites URL / default_ref / description
	if base.URL == "" || base.DefaultRef != "main" {
		t.Fatalf("MCP fields: %+v", base)
	}
	if !strings.Contains(base.Description, "MCP") {
		t.Fatalf("description not merged from MCP: %q", base.Description)
	}
	// Static keywords preserved
	if len(base.Keywords) == 0 {
		t.Fatal("keywords from static lost")
	}
	gotTopics := append([]string(nil), base.Topics...)
	slices.Sort(gotTopics)
	wantTopics := []string{"base", "grpc", "order", "service"}
	if !slices.Equal(gotTopics, wantTopics) {
		t.Fatalf("topics union: got %v want %v", base.Topics, wantTopics)
	}
}

func TestChainKB_PartialError(t *testing.T) {
	static := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	boom := errKB{}
	c, err := NewChainKB(static, boom)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.ListRepos(t.Context(), "")
	if err == nil {
		t.Fatal("want partial error")
	}
	if !errors.Is(err, ErrPartial) {
		t.Fatalf("want ErrPartial, got %v", err)
	}
	if len(got) == 0 {
		t.Fatal("want static results despite second KB failure")
	}
}

func TestChainKB_ContextFor_FirstBackendWins(t *testing.T) {
	static := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	boom := errKB{}
	c, _ := NewChainKB(static, boom)
	s, err := c.ContextFor(t.Context(), "base-order", "x")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s, "StaticKB") {
		t.Fatalf("want static context: %s", s)
	}
}

type errKB struct{}

func (errKB) ListRepos(context.Context, string) ([]RepoInfo, error) {
	return nil, errors.New("boom")
}

func (errKB) ContextFor(context.Context, string, string) (string, error) {
	return "", errors.New("boom")
}
