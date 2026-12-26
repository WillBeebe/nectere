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
		func(s *Spec) { s.Env = map[string]string{"GOWORK": "off"} },
		func(s *Spec) { s.GoModCacheDir = "/srv/gomodcache" },
		func(s *Spec) { s.GoBuildCacheDir = "/srv/gobuildcache" },
		func(s *Spec) { s.FariWireDir = "/srv/fari/wire" },
	} {
		other := spec
		mutate(&other)
		if other.Digest(other.Workspace) == spec.Digest(spec.Workspace) {
			t.Fatal("changed grant has identical digest")
		}
	}
}

func TestSpecSandboxEnvAndCacheDirValidation(t *testing.T) {
	spec := testProfile(t)
	spec.Env = map[string]string{
		"GOWORK":      "off",
		"GOPROXY":     "off",
		"GOENV":       "off",
		"GOTOOLCHAIN": "local",
		"GOMAXPROCS":  "2",
	}
	spec.GoModCacheDir = "/srv/gomodcache"
	spec.GoBuildCacheDir = "/srv/gobuildcache"
	spec.FariWireDir = "/srv/fari/wire"
	if err := spec.Validate(); err != nil {
		t.Fatalf("valid env/cache/wire spec rejected: %v", err)
	}

	wsEnvSpec := testProfile(t)
	wsEnvSpec.Env = map[string]string{"FARI_WIRE": "/workspace/wire"}
	if err := wsEnvSpec.Validate(); err != nil {
		t.Fatalf("valid /workspace FARI_WIRE env spec rejected: %v", err)
	}
	wsRootEnvSpec := testProfile(t)
	wsRootEnvSpec.Env = map[string]string{"FARI_WIRE": "/workspace"}
	if err := wsRootEnvSpec.Validate(); err != nil {
		t.Fatalf("valid /workspace root FARI_WIRE env spec rejected: %v", err)
	}

	for _, badEnv := range []map[string]string{
		{"PATH": "/tmp"},
		{"HOME": "/tmp"},
		{"CUDA_VISIBLE_DEVICES": "0"},
		{"LD_PRELOAD": "/tmp/evil.so"},
		{"GOPROXY": "https://attacker.invalid"},
		{"GOENV": "/tmp/evil"},
		{"GOTOOLCHAIN": "go1.99.0"},
		{"GOCACHE": "/tmp/evil"},
		{"GOMODCACHE": "/tmp/evil"},
		{"FARI_WIRE": "/etc"},
		{"FARI_WIRE": "/fari-wire"},
		{"FARI_WIRE": "/workspace/../etc"},
		{"FARI_WIRE": "relative/wire"},
		{"FARI_WIRE": "/workspace/wire\x07"},
		{"BAD=KEY": "1"},
	} {
		s := testProfile(t)
		s.Env = badEnv
		if err := s.Validate(); err == nil {
			t.Errorf("accepted forbidden spec env %v", badEnv)
		}
	}

	comboSpec := spec.Clone()
	comboSpec.Env = map[string]string{"FARI_WIRE": "/workspace/wire"}
	if err := comboSpec.Validate(); err == nil {
		t.Fatal("accepted fari_wire_dir combined with FARI_WIRE env")
	}

	// Overlapping workspace or runtime paths or mutually overlapping cache/wire dirs fail closed.
	for _, tc := range []struct {
		name     string
		modCache string
		bldCache string
		fariWire string
	}{
		{"mod_overlaps_ws", spec.Workspace + "/mod", "", ""},
		{"build_overlaps_ws", "", spec.Workspace + "/cache", ""},
		{"wire_overlaps_ws", "", "", spec.Workspace + "/wire"},
		{"mod_overlaps_usr_share", "/usr/share/mod", "", ""},
		{"build_overlaps_usr_include", "", "/usr/include/cache", ""},
		{"wire_overlaps_usr_share", "", "", "/usr/share/fari"},
		{"mod_and_build_overlap", "/srv/cache", "/srv/cache/sub", ""},
		{"wire_and_build_overlap", "", "/srv/cache", "/srv/cache/wire"},
		{"wire_and_mod_overlap", "/srv/mod", "", "/srv/mod/wire"},
		{"relative_mod", "relative/mod", "", ""},
		{"relative_wire", "", "", "relative/wire"},
		{"control_char_wire", "", "", "/srv/fari/wire\n"},
	} {
		s := spec.Clone()
		s.GoModCacheDir = tc.modCache
		s.GoBuildCacheDir = tc.bldCache
		s.FariWireDir = tc.fariWire
		if err := s.Validate(); err == nil {
			t.Errorf("accepted invalid cache/wire dir case %s", tc.name)
		}
	}

	// In-workspace FARI_WIRE env must not overlap WriteDirs (equal, ancestor, descendant, including /workspace) or read_write WorkspaceScopes.
	for _, tc := range []struct {
		name      string
		writeDirs []string
		fariWire  string
		envKey    string
		wantOK    bool
	}{
		{"equal_write_dir", []string{"out"}, "/workspace/out", "FARI_WIRE", false},
		{"descendant_of_write_dir", []string{"out"}, "/workspace/out/wire", "FARI_WIRE", false},
		{"ancestor_workspace_root", []string{"out"}, "/workspace", "FARI_WIRE", false},
		{"ancestor_nested_write_dir", []string{"a/b"}, "/workspace/a", "FARI_WIRE", false},
		{"equal_nested_write_dir", []string{"a/b"}, "/workspace/a/b", "FARI_WIRE", false},
		{"descendant_nested_write_dir", []string{"a/b"}, "/workspace/a/b/c", "FARI_WIRE", false},
		{"lowercase_key_overlap", []string{"out"}, "/workspace/out/wire", "fari_wire", false},
		{"second_write_dir_overlap", []string{"tmp", "out"}, "/workspace/out/wire", "FARI_WIRE", false},
		{"disjoint_sibling_dir", []string{"out"}, "/workspace/wire", "FARI_WIRE", true},
		{"disjoint_shared_prefix_dir", []string{"out"}, "/workspace/out2", "FARI_WIRE", true},
		{"disjoint_nested_sibling", []string{"a/b"}, "/workspace/a/c", "FARI_WIRE", true},
		{"workspace_root_without_write_dirs", nil, "/workspace", "FARI_WIRE", true},
	} {
		t.Run("write_dir_"+tc.name, func(t *testing.T) {
			s := testProfile(t)
			s.WriteDirs = tc.writeDirs
			s.Env = map[string]string{tc.envKey: tc.fariWire}
			err := s.Validate()
			if tc.wantOK && err != nil {
				t.Fatalf("expected valid disjoint spec, got %v", err)
			}
			if !tc.wantOK && err == nil {
				t.Fatalf("expected overlap rejection for writeDirs=%v %s=%q", tc.writeDirs, tc.envKey, tc.fariWire)
			}
		})
	}

	// Read-write WorkspaceScopes also reject equal/ancestor/descendant FARI_WIRE env, while read scopes allow disjoint/matching.
	for _, tc := range []struct {
		name     string
		fariWire string
		wantOK   bool
	}{
		{"rw_equal", "/workspace/out", false},
		{"rw_descendant", "/workspace/out/wire", false},
		{"rw_ancestor_root", "/workspace", false},
		{"ro_disjoint", "/workspace/wire", true},
	} {
		t.Run("scope_"+tc.name, func(t *testing.T) {
			s := testProfile(t)
			s.WriteDirs = nil
			rwScopes := []WorkspaceScope{
				{Kind: "directory", Path: s.Workspace + "/out", Access: "read_write"},
				{Kind: "directory", Path: s.Workspace + "/wire", Access: "read"},
			}
			s.WorkspaceScopes = &rwScopes
			s.Env = map[string]string{"FARI_WIRE": tc.fariWire}
			err := s.Validate()
			if tc.wantOK && err != nil {
				t.Fatalf("expected valid scoped spec, got %v", err)
			}
			if !tc.wantOK && err == nil {
				t.Fatalf("expected scoped overlap rejection for FARI_WIRE=%q", tc.fariWire)
			}
		})
	}
}
