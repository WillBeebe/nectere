package activeconv

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestLoadOrCreateHMACKeyExistingContents(t *testing.T) {
	for _, tc := range []struct {
		name string
		raw  string
		want string
	}{
		{"hex", strings.Repeat("A1", 32) + "\n", strings.Repeat("A1", 32)},
		{"legacy", " \t" + strings.Repeat("z", 32) + "\n", strings.Repeat("z", 32)},
		{"empty", " \n", ""},
		{"truncated", strings.Repeat("a", 31) + "\n", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "hmac.key")
			if err := os.WriteFile(path, []byte(tc.raw), 0o600); err != nil {
				t.Fatal(err)
			}
			key, err := LoadOrCreateHMACKey(dir)
			if tc.want == "" {
				if key != "" || err == nil || !strings.Contains(err.Error(), "invalid hmac key") {
					t.Fatalf("expected validation error, got %v", err)
				}
			} else if err != nil || key != tc.want {
				t.Fatalf("existing key did not load unchanged: %v", err)
			}
			if raw, err := os.ReadFile(path); err != nil || string(raw) != tc.raw {
				t.Fatalf("existing key file changed: %v", err)
			}
			assertOnlyHMACKey(t, dir)
		})
	}
}

func TestLoadOrCreateHMACKeyUnreadable(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hmac.key")
	if err := os.WriteFile(path, []byte(strings.Repeat("a", 64)+"\n"), 0); err != nil {
		t.Fatal(err)
	}
	if _, err := os.ReadFile(path); !errors.Is(err, os.ErrPermission) {
		if err == nil {
			t.Skip("test process can read mode 000 files")
		}
		t.Fatalf("prepare unreadable fixture: %v", err)
	}
	if key, err := LoadOrCreateHMACKey(dir); key != "" || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected permission error, got %v", err)
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0 {
		t.Fatalf("unreadable key was replaced: %v", err)
	}
	assertOnlyHMACKey(t, dir)
}

func TestLoadOrCreateHMACKeyDanglingSymlink(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "hmac.key")
	if err := os.Symlink("missing", path); err != nil {
		t.Fatal(err)
	}
	if key, err := LoadOrCreateHMACKey(dir); key != "" || err == nil {
		t.Fatalf("expected a read error for the dangling key entry, got %v", err)
	}
	if target, err := os.Readlink(path); err != nil || target != "missing" {
		t.Fatalf("dangling symlink was replaced: %v", err)
	}
	assertOnlyHMACKey(t, dir)
}

func TestLoadOrCreateHMACKeyConcurrentProcesses(t *testing.T) {
	const childArg = "hmac-key-test-worker"
	if slices.Equal(flag.Args(), []string{childArg}) {
		fmt.Fprintln(os.Stdout, "ready")
		if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
			t.Fatal(err)
		}
		key, err := LoadOrCreateHMACKey("data")
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(os.Stdout, "%x\n", sha256.Sum256([]byte(key)))
		return
	}

	root := t.TempDir()
	dir := filepath.Join(root, "data")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	gate, release, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer gate.Close()
	defer release.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	type worker struct {
		cmd *exec.Cmd
		out *bufio.Reader
	}
	workers := make([]worker, 12)
	for i := range workers {
		cmd := exec.CommandContext(ctx, exe, "-test.run=^TestLoadOrCreateHMACKeyConcurrentProcesses$", "--", childArg)
		cmd.Dir = root
		cmd.Stdin = gate
		cmd.Stderr = os.Stderr
		stdout, err := cmd.StdoutPipe()
		if err != nil {
			t.Fatal(err)
		}
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if cmd.ProcessState == nil {
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
			}
		})
		workers[i] = worker{cmd: cmd, out: bufio.NewReader(stdout)}
	}
	for i, w := range workers {
		if line, err := w.out.ReadString('\n'); err != nil || line != "ready\n" {
			t.Fatalf("worker %d failed to reach start gate: %q, %v", i, line, err)
		}
	}
	if err := release.Close(); err != nil {
		t.Fatal(err)
	}

	path := filepath.Join(dir, "hmac.key")
	var fingerprint string
	for i, w := range workers {
		out, err := io.ReadAll(w.out)
		if err != nil {
			t.Fatal(err)
		}
		if err := w.cmd.Wait(); err != nil {
			t.Fatalf("worker %d: %v\n%s", i, err, out)
		}
		got, _, _ := strings.Cut(string(out), "\n")
		if i == 0 {
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			key, hasNewline := strings.CutSuffix(string(raw), "\n")
			if decoded, err := hex.DecodeString(key); !hasNewline || err != nil || len(decoded) != 32 {
				t.Fatal("expected a complete 32-byte hex key and trailing newline")
			}
			fingerprint = fmt.Sprintf("%x", sha256.Sum256([]byte(key)))
		}
		if got != fingerprint {
			t.Fatalf("worker %d returned a different key from the persisted one", i)
		}
	}
	if info, err := os.Stat(path); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("persisted key mode is not 0600: %v", err)
	}
	assertOnlyHMACKey(t, dir)
}

func assertOnlyHMACKey(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 1 || entries[0].Name() != "hmac.key" {
		t.Fatalf("expected only hmac.key, got %v: %v", entries, err)
	}
}

func TestHMACKeyLookupSplitSidecarLayout(t *testing.T) {
	clearEnv := func(t *testing.T, home string) {
		t.Helper()
		t.Setenv("HOME", home)
		for _, k := range []string{
			"NECTERE_DATA_DIR", "PLUGIN_DATA", "ANTIGRAVITY_EXECUTABLE_DATA_DIR",
			"NECTERE_RUNTIME_FILE", "ANTIGRAVITY_DAG_RUNTIME_FILE",
			"CODEX_HOME", "CURSOR_CONFIG_DIR", "CLAUDE_PLUGIN_DATA",
			"CLAUDE_CONFIG_DIR", "OPENCODE_CONFIG_DIR",
		} {
			t.Setenv(k, "")
		}
	}

	root := t.TempDir()
	fakeHome := filepath.Join(root, "home")
	pluginDir := filepath.Join(root, "surface", "plugin_data", "overlay-nectere")
	sidecarDir := filepath.Join(root, "surface", "sidecar_data", "overlay-nectere", "dag_runner", "data")
	decoyDir := filepath.Join(fakeHome, ".gemini", "antigravity", "sidecar_data", "nectere", "dag_runner", "data")
	for _, d := range []string{pluginDir, sidecarDir, decoyDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := LoadOrCreateHMACKey(decoyDir); err != nil {
		t.Fatal(err)
	}

	t.Run("isolated_plugin_data_does_not_leak_home_fallback", func(t *testing.T) {
		clearEnv(t, fakeHome)
		t.Setenv("PLUGIN_DATA", pluginDir)
		if got := LoadHMACKeyFromSearchPaths(); got != "" {
			t.Fatalf("expected empty key when only HOME decoy exists, got %q", got)
		}
		if got := LoadPersistedHMACKeyForRuntime(filepath.Join(pluginDir, "runtime.json")); got != "" {
			t.Fatalf("expected empty runtime key when only HOME decoy exists, got %q", got)
		}
	})

	sidecarKey, err := LoadOrCreateHMACKey(sidecarDir)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("plugin_data_resolves_sibling_sidecar_key", func(t *testing.T) {
		clearEnv(t, fakeHome)
		t.Setenv("PLUGIN_DATA", pluginDir)
		if got := LoadHMACKeyFromSearchPaths(); got != sidecarKey {
			t.Fatalf("LoadHMACKeyFromSearchPaths() = %q, want sidecar key", got)
		}
		if got := LoadPersistedHMACKeyForRuntime(filepath.Join(pluginDir, "runtime.json")); got != sidecarKey {
			t.Fatalf("LoadPersistedHMACKeyForRuntime() = %q, want sidecar key", got)
		}
	})

	t.Run("sidecar_key_beats_stale_plugin_data_key", func(t *testing.T) {
		clearEnv(t, fakeHome)
		if _, err := LoadOrCreateHMACKey(pluginDir); err != nil {
			t.Fatal(err)
		}
		t.Setenv("NECTERE_RUNTIME_FILE", filepath.Join(pluginDir, "runtime.json"))
		if got := LoadHMACKeyFromSearchPaths(); got != sidecarKey {
			t.Fatalf("expected private sidecar key to beat plugin_data key")
		}
		if got := LoadPersistedHMACKeyForRuntime(filepath.Join(pluginDir, "runtime.json")); got != sidecarKey {
			t.Fatalf("expected private sidecar key to beat plugin_data key for runtime")
		}
	})

	t.Run("explicit_nectere_data_dir_override_wins", func(t *testing.T) {
		clearEnv(t, fakeHome)
		overrideDir := filepath.Join(root, "override")
		if err := os.MkdirAll(overrideDir, 0o700); err != nil {
			t.Fatal(err)
		}
		overrideKey, err := LoadOrCreateHMACKey(overrideDir)
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("PLUGIN_DATA", pluginDir)
		t.Setenv("NECTERE_DATA_DIR", overrideDir)
		if got := LoadPersistedHMACKeyForRuntime(filepath.Join(pluginDir, "runtime.json")); got != overrideKey {
			t.Fatalf("expected explicit NECTERE_DATA_DIR override to win")
		}
		if got := LoadHMACKeyFromSearchPaths(); got != overrideKey {
			t.Fatalf("expected explicit NECTERE_DATA_DIR override to win in search paths")
		}
	})

	t.Run("empty_env_falls_back_to_home_search_paths", func(t *testing.T) {
		clearEnv(t, fakeHome)
		if !slices.Contains(HMACKeyDataDirs(), decoyDir) {
			t.Fatalf("expected %q in fallback HMACKeyDataDirs(): %v", decoyDir, HMACKeyDataDirs())
		}
	})
}
