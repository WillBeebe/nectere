package activeconv

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func acReq(t *testing.T, ok bool, msg string, args ...any) {
	t.Helper()
	if !ok {
		t.Fatalf(msg, args...)
	}
}

func writeJSONFile(t *testing.T, path string, v any) {
	t.Helper()
	raw, err := json.Marshal(v)
	acReq(t, err == nil, "marshal %s: %v", path, err)
	acReq(t, os.WriteFile(path, raw, 0o600) == nil, "write %s", path)
}

func TestSanitizedSubprocessEnv(t *testing.T) {
	base := []string{
		"PATH=/usr/bin:/bin", "HTTPS_PROXY=http://127.0.0.1:8888", "NO_PROXY=127.0.0.1,localhost",
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=super-secret-ui", "antigravity_csrf_token=super-secret-csrf",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:5387", "NECTERE_RUNTIME_FILE=/tmp/rt.json",
		"ANTIGRAVITY_DAG_RUNTIME_FILE=/tmp/dag.json", "GIT_TERMINAL_PROMPT=1",
	}
	got := SanitizedSubprocessEnv(base, []string{"GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"})
	for _, forbidden := range []string{
		"ANTIGRAVITY_SIDECAR_UI_TOKEN=super-secret-ui", "antigravity_csrf_token=super-secret-csrf",
		"ANTIGRAVITY_LS_ADDRESS=127.0.0.1:5387", "NECTERE_RUNTIME_FILE=/tmp/rt.json",
		"ANTIGRAVITY_DAG_RUNTIME_FILE=/tmp/dag.json", "GIT_TERMINAL_PROMPT=1",
	} {
		acReq(t, !slices.Contains(got, forbidden), "expected %q stripped, got %v", forbidden, got)
	}
	for _, want := range []string{"PATH=/usr/bin:/bin", "HTTPS_PROXY=http://127.0.0.1:8888", "NO_PROXY=127.0.0.1,localhost", "GIT_TERMINAL_PROMPT=0", "GIT_OPTIONAL_LOCKS=0"} {
		acReq(t, slices.Contains(got, want), "expected %q preserved, got %v", want, got)
	}
}

func TestIsLoopbackURL(t *testing.T) {
	for raw, want := range map[string]bool{
		"http://127.0.0.1:5387": true, "http://127.0.1.1:8080/api": true,
		"http://[::1]:5387": true, "http://localhost:5387": true, "http://LOCALHOST:5387": true,
		"https://api.example.com/mcp": false, "http://10.0.0.1:5387": false, "": false, "://bad": false,
	} {
		acReq(t, IsLoopbackURL(raw) == want, "IsLoopbackURL(%q) = %v, want %v", raw, !want, want)
	}
}

func TestDiscoverRuntimePrefersNewerNamespacedPID(t *testing.T) {
	t.Setenv("NECTERE_RUNTIME_FILE", "")
	t.Setenv("ANTIGRAVITY_DAG_RUNTIME_FILE", "")
	oldDir, newDir := t.TempDir(), t.TempDir()
	t.Setenv("ANTIGRAVITY_EXECUTABLE_DATA_DIR", oldDir)
	t.Setenv("PLUGIN_DATA", newDir)

	now := time.Now().UTC()
	writeJSONFile(t, filepath.Join(oldDir, "runtime.json"), RuntimeInfo{Port: 41001, Token: "old", PID: os.Getpid(), StartedAt: now.Add(-time.Minute)})
	writeJSONFile(t, filepath.Join(newDir, "runtime.json"), RuntimeInfo{Port: 41002, Token: "new", PID: 1, PIDNamespaced: true, StartedAt: now})

	got, _, err := DiscoverRuntime()
	acReq(t, err == nil && got.Port == 41002 && got.Token == "new", "DiscoverRuntime=%+v err=%v", got, err)
}

func TestDetectHostFromEnv_ActiveBeforeAmbient(t *testing.T) {
	mkLookup := func(m map[string]string) func(string) (string, bool) {
		return func(k string) (string, bool) {
			v, ok := m[k]
			return v, ok
		}
	}
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"empty", map[string]string{}, ""},
		{"codex_home_plus_claudecode", map[string]string{"CODEX_HOME": "/tmp/codex", "CLAUDECODE": "1"}, "claude"},
		{"cursor_api_key_plus_claudecode", map[string]string{"CURSOR_API_KEY": "sk-cur", "CLAUDECODE": "1"}, "claude"},
		{"cursor_cfg_plus_claude_plugin_root", map[string]string{"CURSOR_CONFIG_DIR": "/tmp/cur", "CLAUDE_PLUGIN_ROOT": "/tmp/plg"}, "claude"},
		{"term_program_cursor_plus_claudecode", map[string]string{"TERM_PROGRAM": "cursor", "CLAUDECODE": "1"}, "claude"},
		{"nectere_runtime_file_plus_claudecode", map[string]string{"NECTERE_RUNTIME_FILE": "/tmp/rt.json", "CLAUDECODE": "1"}, "claude"},
		{"claude_cfg_plus_codex_thread", map[string]string{"CLAUDE_CONFIG_DIR": "/tmp/cl", "CODEX_THREAD_ID": "thr-1"}, "codex"},
		{"codex_home_plus_cursor_agent", map[string]string{"CODEX_HOME": "/tmp/codex", "CURSOR_AGENT": "1"}, "cursor"},
		{"codex_home_plus_opencode", map[string]string{"CODEX_HOME": "/tmp/codex", "OPENCODE": "1"}, "opencode"},
		{"ambient_codex_home_alone", map[string]string{"CODEX_HOME": "/tmp/codex"}, "codex"},
		{"ambient_cursor_api_key_alone", map[string]string{"CURSOR_API_KEY": "sk-cur"}, "cursor"},
		{"ambient_claude_config_dir_alone", map[string]string{"CLAUDE_CONFIG_DIR": "/tmp/cl"}, "claude"},
		{"ambient_term_program_cursor", map[string]string{"TERM_PROGRAM": "Cursor"}, "cursor"},
		{"active_precedence_antigravity_over_codex", map[string]string{"ANTIGRAVITY_LS_ADDRESS": "127.0.0.1:1234", "CODEX_THREAD_ID": "t1", "CLAUDECODE": "1"}, AntigravityHostID},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := DetectHostFromEnv(mkLookup(tc.env)); got != tc.want {
				t.Fatalf("DetectHostFromEnv(%v) = %q, want %q", tc.env, got, tc.want)
			}
		})
	}
}

func TestPluginRootEnvKeys(t *testing.T) {
	acReq(t, slices.Equal(PluginRootEnvKeys("claude"), []string{"PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT"}), "claude keys=%v", PluginRootEnvKeys("claude"))
	acReq(t, slices.Equal(PluginRootEnvKeys("cursor"), []string{"PLUGIN_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT"}), "cursor keys=%v", PluginRootEnvKeys("cursor"))
	acReq(t, slices.Equal(PluginRootEnvKeys("opencode"), []string{"PLUGIN_ROOT", "OPENCODE_NECTERE_ROOT", "CURSOR_PLUGIN_ROOT", "CLAUDE_PLUGIN_ROOT"}), "opencode keys=%v", PluginRootEnvKeys("opencode"))
}
