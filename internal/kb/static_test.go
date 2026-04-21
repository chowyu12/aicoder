package kb

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadStaticKB_Sample(t *testing.T) {
	k, err := LoadStaticKB(filepath.Join("testdata", "sample.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(k.repos) != 4 {
		t.Fatalf("repos = %d", len(k.repos))
	}
}

func TestStaticKB_ListRepos_EmptyPrompt_IncludesNonExcluded(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	got, err := k.ListRepos(t.Context(), "")
	if err != nil {
		t.Fatal(err)
	}
	names := repoNames(got)
	if !containsAll(names, "base-order", "bff-order", "ios-sdk") {
		t.Fatalf("missing expected: %v", names)
	}
	if contains(names, "web-admin") {
		t.Fatalf("web-admin should be excluded by default: %v", names)
	}
}

func TestStaticKB_ListRepos_KeywordHit(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	got, err := k.ListRepos(t.Context(), "给订单加 tenant 隔离")
	if err != nil {
		t.Fatal(err)
	}
	// "订单" hits base-order, bff-order; ios-sdk has no keyword hit → excluded when maxRel>0
	names := repoNames(got)
	if !containsAll(names, "base-order", "bff-order") {
		t.Fatalf("want base-order + bff-order, got %v", names)
	}
	if contains(names, "ios-sdk") {
		t.Fatalf("ios-sdk should be excluded when stronger matches exist: %v", names)
	}
}

func TestStaticKB_ListRepos_AliasHit(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	got, err := k.ListRepos(t.Context(), "改一下订单BFF的接口")
	if err != nil {
		t.Fatal(err)
	}
	names := repoNames(got)
	if !contains(names, "bff-order") {
		t.Fatalf("alias should pull bff-order: %v", names)
	}
}

func TestStaticKB_ListRepos_ExcludeButExplicitHit(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	got, err := k.ListRepos(t.Context(), "后台 admin 页面要改订单列表")
	if err != nil {
		t.Fatal(err)
	}
	names := repoNames(got)
	if !contains(names, "web-admin") {
		t.Fatalf("exclude_from_scope=false when prompt explicitly hits admin keywords: %v", names)
	}
}

func TestStaticKB_ContextFor(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	s, err := k.ContextFor(t.Context(), "base-order", "add tenant")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s, "base-order") || !strings.Contains(s, "proto/order.proto") {
		t.Fatalf("unexpected context:\n%s", s)
	}
}

func TestStaticKB_ContextFor_Unknown(t *testing.T) {
	k := mustParse(t, filepath.Join("testdata", "sample.yaml"))
	_, err := k.ContextFor(t.Context(), "nope", "")
	if err == nil {
		t.Fatal("want error")
	}
}

func mustParse(t *testing.T, path string) *StaticKB {
	t.Helper()
	k, err := LoadStaticKB(path)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func repoNames(rs []RepoInfo) []string {
	out := make([]string, len(rs))
	for i := range rs {
		out[i] = rs[i].Name
	}
	return out
}

func containsAll(hay []string, needles ...string) bool {
	for _, n := range needles {
		if !contains(hay, n) {
			return false
		}
	}
	return true
}

func contains(hay []string, n string) bool {
	for _, h := range hay {
		if h == n {
			return true
		}
	}
	return false
}
