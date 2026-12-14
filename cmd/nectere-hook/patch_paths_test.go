package main

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
)

func TestAdditionalPatchPaths(t *testing.T) {
	cwd := t.TempDir()
	first := filepath.Join(cwd, "first.go")
	second := filepath.Join(cwd, "second.go")
	third := filepath.Join(cwd, "dir", "third.go")
	candidates := []string{"second.go", "./first.go", "", second, "dir/third.go", "dir/../second.go"}
	if got := additionalPatchPaths(candidates, first, cwd); !slices.Equal(got, []string{second, third}) {
		t.Fatalf("additional paths = %q, want %q and %q", got, second, third)
	}
	if got := additionalPatchPaths(candidates, first, ""); !slices.Equal(got, []string{second}) {
		t.Fatalf("without cwd = %q, want only %q", got, second)
	}
	for i := range 100 {
		candidates = append(candidates, fmt.Sprintf("%d.go", i))
	}
	if got := additionalPatchPaths(candidates, first, cwd); len(got) != 19 || got[18] != filepath.Join(cwd, "16.go") {
		t.Fatalf("expected 19 additional paths in patch order, got %q", got)
	}
}
