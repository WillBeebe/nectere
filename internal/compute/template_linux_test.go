//go:build linux

package compute

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
)

func TestScopedPrivateWorkspaceContents(t *testing.T) {
	s := testSpec(t, []string{"/bin/true"})
	dst := filepath.Join(testWorkspace(t), "copy")
	source := func(name string) string { return filepath.Join(s.Workspace, name) }
	for _, dir := range []string{"src", "out"} {
		if err := os.Mkdir(source(dir), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, path := range []string{"private", "src/input", "src/private", "out/result"} {
		if err := os.WriteFile(source(path), []byte(path), 0600); err != nil {
			t.Fatal(err)
		}
	}
	s.WorkspaceScopes = &[]leaseworker.WorkspaceScope{
		{Kind: "file", Path: source("src/input"), Access: "read"},
		{Kind: "directory", Path: source("out"), Access: "read_write"},
	}
	if err := seedJobWorkspace(s, dst); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"src/input", "out/result"} {
		data, err := os.ReadFile(filepath.Join(dst, path))
		if err != nil || string(data) != path {
			t.Fatalf("reading %q: %q, %v", path, data, err)
		}
	}
	for _, path := range []string{"private", "src/private"} {
		if _, err := os.Stat(filepath.Join(dst, path)); !os.IsNotExist(err) {
			t.Fatalf("unexpected path %q: %v", path, err)
		}
	}
	if err := os.Link(source("private"), source("out/alias")); err != nil {
		t.Fatal(err)
	}
	if err := seedJobWorkspace(s, dst); err == nil {
		t.Fatal("copied multiply linked file")
	}
	if _, err := os.Stat(dst); !os.IsNotExist(err) {
		t.Fatal("left partial copy")
	}
	*s.WorkspaceScopes = nil
	if err := seedJobWorkspace(s, dst); err != nil {
		t.Fatal(err)
	}
	if names, err := os.ReadDir(dst); err != nil || len(names) != 0 {
		t.Fatal("expected empty workspace", names, err)
	}
}
