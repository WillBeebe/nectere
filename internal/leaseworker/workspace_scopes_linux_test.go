//go:build linux

package leaseworker

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func lockedProfileRoot(t *testing.T, spec Spec) *os.File {
	t.Helper()
	locked, err := lockWorkspace(spec.Workspace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeFiles(locked) })
	return locked[len(locked)-1]
}

func TestScopedWorkspaceBindings(t *testing.T) {
	spec := testProfile(t)
	root := lockedProfileRoot(t, spec)
	host := spec.Workspace
	for _, name := range []string{"src", "out", "checkout/.git"} {
		if err := os.MkdirAll(filepath.Join(host, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"src/input", "src/private", "out/result"} {
		if err := os.WriteFile(filepath.Join(host, name), nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantArgs []string, wantFiles ...string) {
		t.Helper()
		args, files, err := workspaceBindings(t.Context(), spec, root)
		if err != nil {
			t.Fatal(err)
		}
		defer closeFiles(files)
		if !slices.Equal(args, wantArgs) || len(files) != len(wantFiles) {
			t.Fatalf("mounts=%q, fds=%d", args, len(files))
		}
		for i, file := range files {
			info, err := file.Stat()
			if err != nil {
				t.Fatal(err)
			}
			expected, err := os.Stat(filepath.Join(host, wantFiles[i]))
			if err != nil || !os.SameFile(info, expected) {
				t.Fatalf("unexpected fd %d for %s: %v", i, wantFiles[i], err)
			}
		}
	}
	spec.WriteDirs = []string{"out"}
	check([]string{"--ro-bind-fd", "3", "/workspace", "--bind-fd", "4", "/workspace/out"}, ".", "out")
	spec.WriteDirs = nil
	spec.WorkspaceScopes = &[]WorkspaceScope{{"directory", host, "read"}}
	check([]string{"--ro-bind-fd", "3", "/workspace"}, ".")
	spec.WorkspaceScopes = &[]WorkspaceScope{}
	check([]string{"--tmpfs", "/workspace", "--remount-ro", "/workspace"})
	// Omitted siblings need no inspection. Passing their parent as a
	// descriptor would violate the selected file's grant.
	if err := os.Symlink("private", filepath.Join(host, "src/alias")); err != nil {
		t.Fatal(err)
	}
	spec.WorkspaceScopes = &[]WorkspaceScope{
		{"file", host + "/src/input", "read"}, {"file", host + "/out/result", "read_write"},
		{"repo", host + "/checkout", "read"},
	}
	check([]string{"--tmpfs", "/workspace",
		"--ro-bind-fd", "3", "/workspace/src/input", "--bind-fd", "4", "/workspace/out/result",
		"--ro-bind-fd", "5", "/workspace/checkout", "--remount-ro", "/workspace"},
		"src/input", "out/result", "checkout")
}

func TestScopedWorkspaceRequiresUnambiguousEntries(t *testing.T) {
	spec := testProfile(t)
	root := lockedProfileRoot(t, spec)
	host := spec.Workspace
	for _, name := range []string{"src", "linked", "tree"} {
		if err := os.Mkdir(filepath.Join(host, name), 0700); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(host+"/src/input", nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(host+"/tree/.git", []byte("gitdir: ../other"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(host+"/src/input", host+"/linked/alias"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("src", host+"/alias"); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../src", host+"/tree/alias"); err != nil {
		t.Fatal(err)
	}
	for _, scope := range []WorkspaceScope{
		{"file", host + "/missing", "read"}, {"file", host + "/src", "read"}, {"directory", host + "/src/input", "read"},
		{"file", host + "/linked/alias", "read"}, {"file", host + "/src/input", "read_write"},
		{"directory", host + "/linked", "read"}, {"directory", host + "/src", "read_write"},
		{"directory", host + "/alias", "read"}, {"file", host + "/alias/input", "read"},
		{"directory", host + "/tree", "read"}, {"repo", host + "/tree", "read"}, {"repo", host + "/src", "read"},
	} {
		spec.WorkspaceScopes = &[]WorkspaceScope{scope}
		if _, files, err := workspaceBindings(t.Context(), spec, root); err == nil {
			closeFiles(files)
			t.Errorf("accepted invalid grant: %+v", scope)
		}
	}
}

// Guarded by the same Linux integration opt-in as the legacy mounts test.
func TestLinuxWorkerScopedWorkspace(t *testing.T) {
	spec := integrationSpec(t)
	host := spec.Workspace
	if err := os.Mkdir(host+"/src", 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"src/input", "src/private", "out/result", "out/other"} {
		if err := os.WriteFile(filepath.Join(host, name), []byte("data"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	spec, err := spec.WithWorkspaceScopes([]WorkspaceScope{
		{"file", host + "/src/input", "read"}, {"file", host + "/out/result", "read_write"},
	})
	if err != nil {
		t.Fatal(err)
	}
	spec.Command = []string{"/bin/sh", "-ec", `
		test "$(cat src/input)" = data
		test ! -e src/private
		test ! -e out/other
		if (echo no > src/input) 2>/dev/null; then exit 1; fi
		if (echo no > out/new) 2>/dev/null; then exit 1; fi
		echo yes > out/result
	`}
	if err := Probe(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(t.Context(), spec, host, time.Now().Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if data, err := os.ReadFile(host + "/out/result"); err != nil || string(data) != "yes\n" {
		t.Fatalf("granted write: %q %v", data, err)
	}
}
