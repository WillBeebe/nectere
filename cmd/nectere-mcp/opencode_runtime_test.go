package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// Discovery must work before the OpenCode daemon starts, even if a different
// host is already running. Use fake runtime files only, without contacting a daemon.
func TestOpenCodeRuntimeIsolation(t *testing.T) {
	home := t.TempDir()
	for _, key := range []string{
		"NECTERE_RUNTIME_FILE", "NECTERE_DATA_DIR", "ANTIGRAVITY_DAG_RUNTIME_FILE",
		"ANTIGRAVITY_EXECUTABLE_DATA_DIR", "PLUGIN_DATA", "OPENCODE_CONFIG_DIR",
		"CODEX_HOME", "CURSOR_CONFIG_DIR", "CLAUDE_PLUGIN_DATA", "CLAUDE_CONFIG_DIR",
		"NECTERE_ALLOW_CROSS_HOST_RUNTIME",
	} {
		t.Setenv(key, "")
	}
	t.Setenv("HOME", home)
	t.Setenv("USERPROFILE", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	t.Setenv(envNectereHost, "opencode")
	write := func(t *testing.T, path, host string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		body := fmt.Sprintf(`{"host":%q,"pid":%d,"port":12345,"token":"test"}`, host, os.Getpid())
		if err := os.WriteFile(path, []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	foreign := filepath.Join(home, ".gemini", "antigravity", "sidecar_data", "nectere", "dag_runner", "data", "runtime.json")
	local := filepath.Join(home, "data", "opencode", "plugin_data", "opencode-nectere", "runtime.json")
	write(t, foreign, "antigravity")
	check := func(t *testing.T, want string) {
		t.Helper()
		rt, path, err := newMCPBridge().discover()
		if want == "" {
			if err == nil || rt != nil {
				t.Fatalf("unexpected runtime at %q", path)
			}
			return
		}
		if err != nil || rt == nil || filepath.Clean(path) != want {
			t.Fatalf("got path %q, error %v, want %q", path, err, want)
		}
	}
	t.Run("cold", func(t *testing.T) { check(t, "") })
	t.Run("explicit cross-host opt-in", func(t *testing.T) {
		t.Setenv("NECTERE_ALLOW_CROSS_HOST_RUNTIME", "1")
		check(t, foreign)
	})
	write(t, local, "opencode")
	t.Run("both active", func(t *testing.T) { check(t, local) })
	t.Run("alias", func(t *testing.T) {
		t.Setenv(envNectereHost, "opencode-cli")
		check(t, local)
	})
	t.Run("explicit file", func(t *testing.T) {
		t.Setenv("NECTERE_RUNTIME_FILE", local)
		check(t, local)
	})
	t.Run("wrong host in explicit file", func(t *testing.T) {
		t.Setenv("NECTERE_RUNTIME_FILE", foreign)
		check(t, "")
	})
	t.Run("custom config", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "plugin_data", "opencode-nectere", "runtime.json")
		write(t, p, "opencode")
		t.Setenv("OPENCODE_CONFIG_DIR", dir)
		check(t, p)
	})
	t.Run("custom data", func(t *testing.T) {
		dir := t.TempDir()
		p := filepath.Join(dir, "runtime.json")
		write(t, p, "opencode")
		t.Setenv("NECTERE_DATA_DIR", dir)
		check(t, p)
	})
}
