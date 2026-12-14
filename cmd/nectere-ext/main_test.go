package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/internal/extension"
)

func TestCheckCurrentPackage(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	ms, err := extension.Load(root, extension.Trust())
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	t.Chdir(dir)
	for _, m := range ms {
		if !m.Has(extension.Agent) {
			continue
		}
		if err := extension.Materialize(root, dir, m); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(extension.ManifestName, extension.Format(m), 0644); err != nil {
			t.Fatal(err)
		}
		if code := run([]string{"check", "--json"}); code != 0 {
			t.Fatalf("check returned %d", code)
		}
		if err := os.WriteFile(m.Entry, []byte("modified"), 0644); err != nil {
			t.Fatal(err)
		}
		if code := run([]string{"check"}); code != 1 {
			t.Fatalf("modified package returned %d", code)
		}
		return
	}
	t.Fatal("no pinned agent")
}

func TestUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"invalid"}, {"check", "--plugin", ".", "."}, {"stage"}, {"verify"}, {"publish"}} {
		if code := run(args); code != 2 {
			t.Errorf("%v returned %d", args, code)
		}
	}
	for _, opt := range []string{"--help", "--version"} {
		if code := run([]string{opt}); code != 0 {
			t.Errorf("%s returned %d", opt, code)
		}
	}
}
