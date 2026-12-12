package leaseworker

import (
	"encoding/json"
	"net/url"
	"os"
	"path/filepath"
	"testing"
)

func testProfile(t *testing.T) Spec {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return Spec{
		Workspace: root, Command: []string{"/bin/echo", "ok"},
		MemoryBytes: 128 << 20, CPUPercent: 100, TimeoutSeconds: 10,
	}
}

func TestResolveProfileBindsLocalWorkspace(t *testing.T) {
	spec := testProfile(t)
	file := filepath.Join(t.TempDir(), "workers.json")
	b, err := json.Marshal(map[string]Spec{"build": spec})
	if err != nil {
		t.Fatal(err)
	}
	writeProfile := func(path string, data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
		t.Setenv(ProfilesEnv, path)
	}
	writeProfile(file, b)
	u := &url.URL{Scheme: "file", Path: spec.Workspace}
	got, root, err := Resolve("build", []string{u.String()})
	if err != nil || root != spec.Workspace || got.Digest(root) != spec.Digest(root) {
		t.Fatalf("resolve: root %q, err %v", root, err)
	}
	for _, roots := range [][]string{nil, {root, root}, {t.TempDir()}, {"file://remote" + root}, {u.String() + "?ignored"}} {
		if _, _, err := Resolve("build", roots); err == nil {
			t.Errorf("unexpectedly accepted workspaces %v", roots)
		}
	}
	if _, _, err := Resolve("unknown", []string{root}); err == nil {
		t.Error("unknown profile accepted")
	}
	writeProfile(filepath.Join(root, "workers.json"), b)
	if _, _, err := Resolve("build", []string{root}); err == nil {
		t.Error("profile inside workspace accepted")
	}
	for _, invalid := range [][]byte{append(b, []byte(" {}")...), []byte(`{"build":{"unrecognized":1}}`)} {
		writeProfile(file, invalid)
		if _, _, err := Resolve("build", []string{root}); err == nil {
			t.Error("invalid profile file accepted")
		}
	}
}

func TestProfileRejectsAmbiguousGrants(t *testing.T) {
	spec := testProfile(t)
	for _, dirs := range [][]string{{"."}, {"a/../b"}, {"../b"}, {"/b"}, {"a", "a/b"}, {"a/b", "a"}, {"a", "a"}} {
		spec.WriteDirs = dirs
		if err := spec.Validate(); err == nil {
			t.Errorf("accepted write_dirs %v", dirs)
		}
	}
	spec.WriteDirs = []string{"src", "src2", "build/out"}
	if err := spec.Validate(); err != nil {
		t.Fatal(err)
	}
}

func TestGrantDigestBindsEveryResource(t *testing.T) {
	spec := testProfile(t)
	for _, mutate := range []func(*Spec){
		func(s *Spec) { s.Workspace += "/elsewhere" },
		func(s *Spec) { s.Command = []string{"/bin/echo", "other"} },
		func(s *Spec) { s.WriteDirs = []string{"out"} },
		func(s *Spec) { s.MemoryBytes++ },
		func(s *Spec) { s.CPUPercent++ },
		func(s *Spec) { s.TimeoutSeconds++ },
	} {
		other := spec
		mutate(&other)
		if other.Digest(other.Workspace) == spec.Digest(spec.Workspace) {
			t.Fatal("changed grant has identical digest")
		}
	}
}
