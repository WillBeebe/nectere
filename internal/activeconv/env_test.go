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
